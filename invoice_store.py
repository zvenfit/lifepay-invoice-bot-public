"""Short serializable YDB transactions and a one-time migration fence."""
from contextlib import suppress
import json
import re
import time

from cloud_state import StateUnavailable, state_time_remaining, READ, SCHEMA
from telegram_timing import measure

TABLES = ("control", "access", "approvals", "orders", "attempts", "refs", "schedule",
          "reports", "events", "buttons", "forms")
EPHEMERAL = ("buttons", "events", "forms")


def key(table, part, item=""):
    if table not in TABLES:
        raise ValueError("Unknown table")
    return table, str(part), str(item)


class UnitOfWork:
    """Read through a transaction, stage changes and send a single write batch at commit."""

    def __init__(self, read, scan):
        self.read = read
        self.range = scan
        self.cache = {}
        self.changes = {}
        self.legacy = None

    def prefetch(self, *keys):
        missing = [k for k in keys if k not in self.cache and k not in self.changes]
        if missing:
            found = self.read(missing)
            self.cache.update({k: found.get(k) for k in missing})

    def get(self, table, part, item=""):
        k = key(table, part, item)
        self.prefetch(k)
        data = self.changes.get(k, self.cache.get(k))
        return json.loads(data) if data is not None else None

    def put(self, table, part, item, value):
        self.changes[key(table, part, item)] = json.dumps(value, ensure_ascii=False, separators=(",", ":"))

    def delete(self, table, part, item):
        self.changes[key(table, part, item)] = None

    def scan(self, table, part, low="", high="\U0010ffff", limit=None):
        prefix = key(table, part)[:2]
        changed = {k: v for k, v in self.changes.items() if k[:2] == prefix and low <= k[2] < high}
        count = None if limit is None else limit + len(changed)
        rows = dict(self.range(*prefix, low, high, count))
        rows.update(changed)
        return [(k[2], json.loads(v)) for k, v in sorted(rows.items()) if v is not None][:limit]


class Rows:
    def __init__(self, state, prefix="invoice_"):
        if not re.fullmatch(r"[a-z0-9_]+", prefix):
            raise ValueError("Invalid table prefix")
        self.state, self.prefix = state, prefix
        self.legacy = "zvenfit_invoice_state" if prefix == "invoice_" else prefix + "legacy"

    def retryable(self, error):
        return self.state.retryable(error)

    def create_schema(self, deadline):
        def create(session):
            ddl = SCHEMA.replace("zvenfit_invoice_state", self.legacy)
            with session.execute(ddl, settings=self.state.request_settings(deadline)) as result:
                list(result)
            for table in TABLES:
                ttl = ' WITH (TTL = Interval("PT1H") ON expires AS SECONDS)' if table in EPHEMERAL else ''
                query = f"""CREATE TABLE IF NOT EXISTS `{self.prefix}{table}` (
                    bucket Utf8 NOT NULL, item Utf8 NOT NULL, payload Utf8 NOT NULL, expires Uint64,
                    PRIMARY KEY (bucket, item)){ttl};"""
                with session.execute(query, settings=self.state.request_settings(deadline)) as result:
                    list(result)
        self.state.pool.retry_operation_sync(create, retry_settings=self.state.retries(deadline=deadline))

    def transact(self, fn, deadline):
        # Only replay definite aborts. A lost commit response must never authorize a second POST.
        def operation(session):
            with session.transaction(self.state.sdk.QuerySerializableReadWrite()) as tx:
                try:
                    return self._run(tx, fn, deadline)
                except Exception:
                    # Explicitly close read transactions on denied actions and chat contention.
                    # Never replace the original commit error with an error from cleanup.
                    with suppress(self.state.sdk.issues.Error):
                        tx.rollback(settings=self.state.sdk.BaseRequestSettings().with_timeout(0.5))
                    raise
        with measure("ydb_transaction"):
            for attempt in range(6):
                try:
                    return self.state.pool.retry_operation_sync(
                        operation, retry_settings=self.state.retries(deadline=deadline))
                except self.state.sdk.issues.Aborted:
                    if attempt == 5:
                        raise
                    time.sleep(min(0.01 * 2**attempt, state_time_remaining(deadline)))

    def _run(self, tx, fn, deadline):
        def execute(query, params, commit=False):
            with tx.execute(query, params, commit_tx=commit, settings=self.state.request_settings(deadline)) as result:
                for batch in result:
                    if getattr(batch, "truncated", False):
                        raise StateUnavailable("YDB returned an incomplete result")
                    yield from batch.rows

        def read(keys):
            # One round trip even for a keyboard with several buttons.
            params, declarations, selects = {}, [], []
            for n, (table, part, item) in enumerate(keys):
                declarations.append(f"DECLARE $b{n} AS Utf8; DECLARE $i{n} AS Utf8;")
                params.update({f"$b{n}": part, f"$i{n}": item})
                selects.append(f"SELECT {n} AS idx, payload FROM `{self.prefix}{table}` "
                               f"WHERE bucket=$b{n} AND item=$i{n}")
            query = "\n".join(declarations) + "\n" + " UNION ALL ".join(selects) + ";"
            return {keys[row.idx]: row.payload for row in execute(query, params)}

        def scan(table, part, low, high, limit):
            while limit is None or limit > 0:
                n = min(200, limit) if limit else 200
                query = f"""DECLARE $b AS Utf8; DECLARE $lo AS Utf8; DECLARE $hi AS Utf8;
                    SELECT item,payload FROM `{self.prefix}{table}`
                    WHERE bucket=$b AND item >= $lo AND item < $hi ORDER BY item LIMIT {n};"""
                rows = list(execute(query, {"$b": part, "$lo": low, "$hi": high}))
                for row in rows:
                    yield (table, part, row.item), row.payload
                if len(rows) < n:
                    break
                low = rows[-1].item + "\x00"
                if limit is not None:
                    limit -= n

        unit = UnitOfWork(read, scan)
        def empty():
            for table in TABLES:
                if list(execute(f"SELECT item FROM `{self.prefix}{table}` LIMIT 1;", {})):
                    return False
            return True

        unit.empty = empty
        unit.read_legacy = lambda: next(execute(READ.replace("zvenfit_invoice_state", self.legacy), {}), None)
        result = fn(unit)
        if not unit.changes and not unit.legacy:
            tx.commit(settings=self.state.request_settings(deadline))
            return result
        declarations, statements, parameters = [], [], {}
        for table in TABLES:
            puts, removes = [], []
            for (name, part, item), data in unit.changes.items():
                if name != table:
                    continue
                if data is None:
                    removes.append({"b": part, "i": item})
                else:
                    expires = json.loads(data).get("expires_at") if table in EPHEMERAL else None
                    puts.append({"b": part, "i": item, "v": data, "e": int(expires) if expires else None})
            if puts:
                var = "$put_" + table
                declarations.append(f"DECLARE {var} AS List<Struct<b:Utf8,i:Utf8,v:Utf8,e:Uint64?>>;")
                statements.append(f"UPSERT INTO `{self.prefix}{table}` (bucket,item,payload,expires) "
                                  f"SELECT b,i,v,e FROM AS_TABLE({var});")
                sdk = self.state.sdk
                utf = sdk.PrimitiveType.Utf8
                fields = (sdk.StructType().add_member("b", utf).add_member("i", utf)
                          .add_member("v", utf).add_member("e", sdk.OptionalType(sdk.PrimitiveType.Uint64)))
                parameters[var] = sdk.TypedValue(puts, sdk.ListType(fields))
            if removes:
                var = "$del_" + table
                declarations.append(f"DECLARE {var} AS List<Struct<b:Utf8,i:Utf8>>;")
                statements.append(f"DELETE FROM `{self.prefix}{table}` ON "
                                  f"SELECT b AS bucket,i AS item FROM AS_TABLE({var});")
                sdk = self.state.sdk
                utf = sdk.PrimitiveType.Utf8
                fields = sdk.StructType().add_member("b", utf).add_member("i", utf)
                parameters[var] = sdk.TypedValue(removes, sdk.ListType(fields))
        if unit.legacy:
            declarations.extend(["DECLARE $archive AS String;", "DECLARE $owner AS Utf8;", "DECLARE $until AS Int64;"])
            statements.append(f"UPSERT INTO {self.legacy} (id,holder,leased_until,snapshot) "
                              "VALUES (1u,$owner,$until,$archive);")
            parameters.update(unit.legacy)
        list(execute("\n".join(declarations + statements), parameters, True))
        return result
