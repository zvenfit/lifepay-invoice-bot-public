"""Durable, fenced checkpoints for the two SQLite databases in Cloud Functions."""
from contextlib import closing, contextmanager
from functools import lru_cache
from io import BytesIO
from pathlib import Path
import os
import sqlite3
from tempfile import TemporaryDirectory
import time
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from ops import DATABASES

# The hosted version times out after 60 seconds. Leave time for clock skew
# and a terminated invocation before a lease can change hands.
LEASE_SECONDS = 120
BUSY_RETRY_DELAY = 1
MAX_ARCHIVE = 2 * 1024 * 1024
MAX_SQLITE = 32 * 1024 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS zvenfit_invoice_state (
    id Uint64 NOT NULL,
    holder Utf8 NOT NULL,
    leased_until Int64 NOT NULL,
    snapshot String NOT NULL,
    PRIMARY KEY (id)
);
"""
READ = "SELECT holder, leased_until, snapshot FROM zvenfit_invoice_state WHERE id = 1;"
READ_LEASE = "SELECT holder, leased_until FROM zvenfit_invoice_state WHERE id = 1;"
SET_LEASE = """
DECLARE $holder AS Utf8;
DECLARE $until AS Int64;
INSERT INTO zvenfit_invoice_state (id, holder, leased_until, snapshot)
    VALUES (1, $holder, $until, "");
"""
CHANGE_LEASE = """
DECLARE $holder AS Utf8;
DECLARE $until AS Int64;
UPDATE zvenfit_invoice_state SET holder = $holder, leased_until = $until WHERE id = 1;
"""
SAVE = """
DECLARE $snapshot AS String;
UPDATE zvenfit_invoice_state SET snapshot = $snapshot WHERE id = 1;
"""
RELEASE = """
DECLARE $holder AS Utf8;
UPDATE zvenfit_invoice_state SET holder = $holder, leased_until = 0 WHERE id = 1;
"""


class StateUnavailable(RuntimeError):
    pass


class StateBusy(StateUnavailable):
    pass


class YdbState:
    def __init__(self, pool, sdk, clock=time.time):
        self.pool, self.sdk, self.clock = pool, sdk, clock
        self.settings = sdk.BaseRequestSettings().with_timeout(5).with_operation_timeout(4)

    def create_schema(self):
        self.pool.execute_with_retries(SCHEMA, settings=self.settings, retry_settings=self.retries())

    def retries(self):
        return self.sdk.RetrySettings(max_retries=2, idempotent=True)

    def request_settings(self, deadline):
        if deadline is None:
            return self.settings
        timeout = min(self.settings.timeout, deadline - time.monotonic())
        if timeout <= 0:
            raise StateUnavailable("Истекло время записи состояния")
        return (self.sdk.BaseRequestSettings().with_timeout(timeout)
                .with_operation_timeout(min(self.settings.operation_timeout, timeout)))

    def change(self, callback, query=READ_LEASE, *, deadline=None):
        def operation(session):
            with session.transaction(self.sdk.QuerySerializableReadWrite()) as tx:
                with tx.execute(query, settings=self.request_settings(deadline)) as result:
                    rows = next(iter(result)).rows
                try:
                    return callback(tx, rows[0] if rows else None)
                except StateUnavailable:
                    settings = self.settings if deadline is None else self.sdk.BaseRequestSettings().with_timeout(0.1)
                    tx.rollback(settings=settings)
                    raise

        if deadline is None:
            retries = self.retries()
        else:
            # The caller divides the time between attempts. Avoid the SDK's additional backoff.
            timeout = self.request_settings(deadline).timeout
            retries = self.sdk.RetrySettings(max_retries=0, max_session_acquire_timeout=timeout)
        return self.pool.retry_operation_sync(operation, retry_settings=retries)

    def commit(self, tx, query, parameters=None, *, deadline=None):
        with tx.execute(query, parameters, commit_tx=True, settings=self.request_settings(deadline)) as result:
            list(result)

    def acquire(self, holder, *, initialize=False):
        def acquire_row(tx, row):
            now = int(self.clock())
            if row is not None and row.holder == holder and row.leased_until > now:
                tx.rollback(settings=self.settings)
                return row.snapshot  # The response to a committed acquisition was lost.
            if row is not None and row.leased_until > now:
                raise StateBusy("Состояние занято другой функцией")
            if not initialize and (row is None or not row.snapshot):
                raise StateUnavailable("Рабочее состояние YDB не инициализировано")
            parameters = {"$holder": holder, "$until": now + LEASE_SECONDS}
            self.commit(tx, SET_LEASE if row is None else CHANGE_LEASE, parameters)
            return row.snapshot if row is not None else b""
        return self.change(acquire_row, READ)

    def save(self, holder, snapshot, *, deadline=None):
        def save_row(tx, row):
            if row is None or row.holder != holder or row.leased_until <= self.clock():
                raise StateUnavailable("Функция больше не владеет состоянием")
            self.commit(tx, SAVE, {"$snapshot": snapshot}, deadline=deadline)
        self.change(save_row, deadline=deadline)

    def release(self, holder):
        def release_row(tx, row):
            if row is not None and row.holder == holder:
                self.commit(tx, RELEASE, {"$holder": ""})
            else:
                tx.rollback(settings=self.settings)
        self.change(release_row)

    @contextmanager
    def lease(self, *, initialize=False, retry_busy=False):
        holder = uuid4().hex
        try:
            snapshot = self.acquire(holder, initialize=initialize)
        except StateBusy:
            if not retry_busy:
                raise
            # No Telegram event or external effect has been processed yet.
            time.sleep(BUSY_RETRY_DELAY)
            snapshot = self.acquire(holder, initialize=initialize)
        try:
            yield holder, snapshot
        finally:
            self.release(holder)


@lru_cache(maxsize=1)
def ydb_state():
    import ydb
    import ydb.iam

    driver = ydb.Driver(endpoint=os.environ["ZVENFIT_YDB_ENDPOINT"],
                        database=os.environ["ZVENFIT_YDB_DATABASE"],
                        credentials=ydb.iam.MetadataUrlCredentials())
    try:
        driver.wait(timeout=5, fail_fast=True)
    except Exception:
        driver.stop()
        raise
    return YdbState(ydb.QuerySessionPool(driver, size=2), ydb)


def snapshot_pair(directory):
    output = BytesIO()
    with TemporaryDirectory(prefix="invoice-snapshot-") as temporary, ZipFile(output, "w") as archive:
        for name in DATABASES:
            path = Path(temporary) / name
            uri = (directory / name).resolve().as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True)) as source, closing(sqlite3.connect(path)) as copy:
                # A separate reader sees committed WAL frames even while the
                # Telegram dispatch holds its own uncommitted transaction.
                source.backup(copy)
                if copy.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                    raise StateUnavailable("Не удалось закрыть журнал SQLite")
            if path.stat().st_size > MAX_SQLITE:
                raise StateUnavailable("База превысила допустимый размер снимка")
            archive.writestr(ZipInfo(name), path.read_bytes(), compress_type=ZIP_DEFLATED)
    data = output.getvalue()
    if len(data) > MAX_ARCHIVE:
        raise StateUnavailable("Снимок превысил допустимый размер для YDB")
    return data


def restore_pair(directory, data):
    if len(data) > MAX_ARCHIVE:
        raise StateUnavailable("Снимок превысил допустимый размер для YDB")
    with ZipFile(BytesIO(data)) as archive:
        members = archive.infolist()
        if sorted(member.filename for member in members) != sorted(DATABASES):
            raise StateUnavailable("Снимок должен содержать обе базы")
        for member in members:
            if member.file_size > MAX_SQLITE:
                raise StateUnavailable("База превысила допустимый размер снимка")
            (directory / member.filename).write_bytes(archive.read(member))
