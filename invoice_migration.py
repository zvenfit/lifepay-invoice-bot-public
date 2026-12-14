"""One-off, paused conversion of a verified archive. Never imported for Telegram or timers."""
from base64 import b64decode
from pathlib import Path
from tempfile import TemporaryDirectory

from cloud_state import MAX_ARCHIVE, StateBusy, StateUnavailable, restore_pair
from database import DATABASES, connection, initialize, readonly
from invoice_billing import RowBilling
from invoice_store import UnitOfWork
from ops import verify_databases
from pilot import verify_existing_pair
from telegram_bot import UPDATE_RETENTION

# The previous handler checks leased_until on every acquisition, including initialize.
FENCE = 2**62


def fence(data):
    return {"$owner": "rows-v1", "$until": FENCE, "$archive": data}


def decode(encoded):
    if not isinstance(encoded, str) or len(encoded) > 4 * ((MAX_ARCHIVE + 2) // 3):
        raise ValueError("Некорректный размер снимка для импорта")
    return b64decode(encoded, validate=True)


def converted(runtime, data):
    # Stage into an empty namespace. No YDB round trips per imported entity.
    target = UnitOfWork(lambda keys: {}, lambda *args: ())
    billing = RowBilling(target, runtime.config, runtime.clock)
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        restore_pair(root, data)
        verify_databases(root, "pilot")
        bills, telegram = (root / name for name in DATABASES)
        verify_existing_pair(bills, telegram, "pilot", billing.staff.trainer, runtime.login, runtime.api.bot_id)
        # Upgrade earlier supported layouts only on the private, verified temporary copy.
        initialize(bills, billing.staff.trainer, mode="pilot", description=billing.description)
        with connection(bills) as source, readonly(telegram) as updates:
            for row in source.execute("SELECT user_id,enabled,revision FROM issuers"):
                target.put("access", "issuers", row["user_id"],
                           {"enabled": bool(row["enabled"]), "revision": row["revision"]})
            if billing.issuer_status(billing.staff.trainer) is None:
                raise StateUnavailable("Утрачена запись прав")
            for ref, actor, amount, deadline in source.execute(
                    "SELECT reference,issuer_id,amount,deadline FROM issue_approvals"):
                target.put("approvals", "ref", ref, {"terms": [actor, amount, deadline], "order_id": None})
            orders = {r["id"]: dict(r) for r in source.execute("SELECT * FROM orders")}
            for oid, order in orders.items():
                billing.save_order(order)
                ref = order["approval_ref"]
                if ref:
                    # A legacy order with unknown terms still consumes its reference.
                    bound = target.get("approvals", "ref", ref) or {"terms": None}
                    target.put("approvals", "ref", ref, dict(bound, order_id=oid))
                    target.put("refs", "approval", ref, oid)
                if order["request_key"]:
                    target.put("refs", f"draft:{order['trainer']}", order["request_key"], oid)
            last = 0
            for row in source.execute("SELECT * FROM attempts ORDER BY id"):
                last = row["id"]
                billing.save_attempt(orders[row["order_id"]], dict(row))
            target.put("control", "counter", "order", max(orders, default=0))
            target.put("control", "counter", "attempt", last)
            # Old buttons, forms and pending sends cannot be trusted in another release.
            for uid, callback, received, reply in updates.execute(
                    "SELECT update_id,callback_id,received_at,reply FROM telegram_updates"):
                if reply is not None:
                    raise StateUnavailable("Остались недоставленные ответы Telegram")
                expires = received + UPDATE_RETENTION
                target.put("events", "update", uid, {"pending": False, "expires_at": expires})
                if callback:
                    target.put("events", "callback", callback, {"uid": uid, "expires_at": expires})
    return target.changes


def migrate(runtime, db, operation, event, control_key):
    current = db.get(*control_key)
    old = db.read_legacy()
    if operation == "rollback":
        control = runtime.check(db)
        if (not control.get("rollback") or event.get("generation") != control["generation"]
                or not old or old.holder != "rows-v1" or old.leased_until != FENCE):
            raise StateUnavailable("Откат к снимку недоступен")
        # No native write has occurred. Remove exactly the keys produced by the import.
        for k in converted(runtime, old.snapshot):
            db.delete(*k)
        db.delete(*control_key)
        db.legacy = {"$archive": old.snapshot, "$until": 0, "$owner": ""}
        return
    if current or not db.empty():
        raise StateUnavailable("Рабочая база уже содержит записи")
    if operation == "initialize":
        if old is not None:
            raise StateUnavailable("Для импорта нужна пустая база")
        data = decode(event["snapshot"])
    else:
        if not old or not old.snapshot:
            raise StateUnavailable("Нет исходных данных")
        if old.leased_until > runtime.clock():
            raise StateBusy("Дождитесь освобождения исходных данных")
        data = old.snapshot
    records = converted(runtime, data)
    if operation == "prepare":
        return
    db.changes.update(records)
    db.put(*control_key, dict(runtime.initial_control(), rollback=operation == "migrate"))
    db.legacy = fence(data)
