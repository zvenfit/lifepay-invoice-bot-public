"""SQLite storage and migrations shared by the offline demo and pilot."""
import re
import sqlite3
from contextlib import closing, contextmanager


DATABASES = ("billing.sqlite3", "telegram.sqlite3")


@contextmanager
def connection(path, *, write=False):
    db = sqlite3.connect(str(path), timeout=10, isolation_level=None)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA foreign_keys=ON")
    try:
        if write:
            db.execute("BEGIN IMMEDIATE")
        yield db
        if write:
            db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def runtime_identity(db):
    # The legacy schema has the same layout with a different name for the last column.
    row = db.execute("SELECT * FROM club_runtime WHERE id=1").fetchone()
    if row is None:
        return None
    _, mode, initial_issuer = row
    return mode, initial_issuer


def readonly(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Отсутствует обычный файл {path.name}")
    return closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True))


def table_names(db):
    return {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def require_billing_history(db):
    if not {"orders", "attempts"} <= table_names(db):
        raise ValueError("В базе отсутствуют таблицы заказов или попыток выставления")
    try:
        # These columns are present in both supported layouts before migrations.
        db.execute("SELECT id,trainer,amount,note FROM orders LIMIT 0")
        db.execute("""SELECT id,order_id,active,number,url,state,code,paid_at,
                   next_poll,delay,expires,receipt,delivery FROM attempts LIMIT 0""")
    except sqlite3.OperationalError:
        raise ValueError("В базе отсутствуют столбцы истории счетов") from None


def require_issuance_state(db, initial_issuer):
    tables = table_names(db)
    if "issuers" not in tables:
        raise ValueError("В базе отсутствует таблица прав")
    try:
        issuer = db.execute("SELECT enabled FROM issuers WHERE user_id=?", (initial_issuer,)).fetchone()
        if issuer is None or issuer[0] not in (0, 1):
            raise ValueError("В базе отсутствует сохранённое право тренера")
        # Snapshots from before one-time approvals do not have these columns.
        has_approval_refs = any(column[1] == "approval_ref" for table in ("orders", "attempts")
                                for column in db.execute(f"PRAGMA table_info({table})"))
        if has_approval_refs and "issue_approvals" not in tables:
            raise ValueError("В базе отсутствует журнал согласований")
        if "issue_approvals" in tables:
            db.execute("SELECT reference,issuer_id,amount,deadline FROM issue_approvals LIMIT 0")
    except sqlite3.OperationalError:
        raise ValueError("В базе отсутствуют данные о правах или согласованиях") from None


def verify_runtime_pair(bills, updates, mode, *, initial_issuer=None, bot_id=None, fingerprint=None):
    require_billing_history(bills)
    if bills.execute("""SELECT 1 FROM attempts LEFT JOIN orders ON orders.id=attempts.order_id
                        WHERE orders.id IS NULL LIMIT 1""").fetchone():
        raise ValueError("В базе есть попытки выставления без заказов")
    if not {"club_runtime", "pilot_account"} <= table_names(bills):
        raise ValueError("В базе отсутствуют таблицы привязки")
    runtime = runtime_identity(bills)
    if not runtime or runtime[0] != mode or (initial_issuer is not None and runtime[1] != initial_issuer):
        raise ValueError("База принадлежит другому режиму или тренеру")
    require_issuance_state(bills, runtime[1])
    required = {"pilot_state_binding", "telegram_identity", "telegram_updates", "telegram_buttons", "telegram_forms"}
    if not required <= table_names(updates):
        raise ValueError("В базе отсутствуют таблицы состояния Telegram")
    try:
        account = bills.execute("SELECT fingerprint,instance FROM pilot_account WHERE singleton=1").fetchone()
        binding = updates.execute("SELECT instance FROM pilot_state_binding WHERE id=1").fetchone()
        identity = updates.execute("SELECT bot_id FROM telegram_identity WHERE singleton=1").fetchone()
        updates.execute("SELECT update_id,callback_id,received_at,reply FROM telegram_updates LIMIT 0")
        updates.execute("SELECT token,actor,spec,expires_at,used FROM telegram_buttons LIMIT 0")
        updates.execute("SELECT actor,form,expires_at FROM telegram_forms LIMIT 0")
    except sqlite3.OperationalError:
        raise ValueError("В базе отсутствуют данные привязки или состояние Telegram") from None
    if (not account or not isinstance(account[0], str) or not re.fullmatch(r"[a-f0-9]{64}", account[0])
            or not account[1] or not binding or account[1] != binding[0] or not identity or not identity[0]
            or (bot_id is not None and identity[0] != bot_id)
            or (fingerprint is not None and account[0] != fingerprint)):
        raise ValueError("Базы должны относиться к одному экземпляру, боту и кабинету")


def initialize(path, initial_issuer, *, mode="demo", description=""):
    if mode not in ("demo", "pilot", "rehearsal"):
        raise ValueError("Неизвестный режим базы")
    with connection(path, write=True) as db:
        tables = {name for name in table_names(db) if not name.startswith("sqlite_")}
        existing_runtime = "club_runtime" in tables
        if existing_runtime:
            if runtime_identity(db) != (mode, initial_issuer):
                raise ValueError("База принадлежит другому режиму или тренеру. Проверьте путь к базе и его Telegram ID.")
            require_billing_history(db)
            require_issuance_state(db, initial_issuer)
        else:
            legacy_demo = mode == "demo" and {"orders","attempts","sim_settings","sim_bills"} <= tables
            if tables and not legacy_demo:
                raise ValueError("Выберите отдельную базу для этого режима")
            db.execute("""CREATE TABLE club_runtime (
                id INTEGER PRIMARY KEY CHECK(id=1), mode TEXT NOT NULL, initial_issuer INTEGER NOT NULL)""")
            db.execute("INSERT INTO club_runtime VALUES(1,?,?)", (mode, initial_issuer))
        db.execute("""CREATE TABLE IF NOT EXISTS issuers (
            user_id INTEGER PRIMARY KEY, enabled INTEGER NOT NULL CHECK(enabled IN (0,1)))""")
        db.execute("""CREATE TABLE IF NOT EXISTS issue_approvals (
            reference TEXT PRIMARY KEY, issuer_id INTEGER NOT NULL, amount INTEGER NOT NULL,
            deadline INTEGER)""")
        db.execute("""CREATE TABLE IF NOT EXISTS orders (
            id INTEGER PRIMARY KEY, trainer INTEGER NOT NULL, amount INTEGER,
            note TEXT NOT NULL DEFAULT '', request_key TEXT, drafted_at INTEGER,
            description TEXT NOT NULL DEFAULT '')""")
        db.execute("""CREATE TABLE IF NOT EXISTS attempts (
            id INTEGER PRIMARY KEY, order_id INTEGER NOT NULL REFERENCES orders(id),
            active INTEGER NOT NULL DEFAULT 1, number TEXT UNIQUE, url TEXT,
            state TEXT NOT NULL DEFAULT 'review', code INTEGER, paid_at INTEGER,
            created_at INTEGER, issued_at INTEGER, confirmed_at INTEGER, notice_paid_at INTEGER,
            next_poll REAL NOT NULL DEFAULT 0, delay REAL NOT NULL DEFAULT 0,
            expires REAL NOT NULL, receipt TEXT NOT NULL DEFAULT 'pending',
            delivery TEXT NOT NULL DEFAULT 'manual')""")
        order_columns = {r["name"] for r in db.execute("PRAGMA table_info(orders)")}
        if "description" not in order_columns:
            db.execute("ALTER TABLE orders ADD COLUMN description TEXT NOT NULL DEFAULT ''")
            db.execute("UPDATE orders SET description=?", (description,))
        if "drafted_at" not in order_columns:
            db.execute("ALTER TABLE orders ADD COLUMN drafted_at INTEGER")
        if "request_key" not in order_columns:
            db.execute("ALTER TABLE orders ADD COLUMN request_key TEXT")
        if "approval_ref" not in order_columns:
            db.execute("ALTER TABLE orders ADD COLUMN approval_ref TEXT")
        attempt_columns = {r["name"] for r in db.execute("PRAGMA table_info(attempts)")}
        for column in ("created_at", "confirmed_at", "issued_at", "notice_paid_at", "history_day", "history_offset"):
            if column not in attempt_columns:
                db.execute(f"ALTER TABLE attempts ADD COLUMN {column} INTEGER")
        for column in ("contract_conflict", "status_conflicts"):
            if column not in attempt_columns:
                db.execute(f"ALTER TABLE attempts ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0")
        for column in ("receipt_document", "receipt_signature", "approval_ref"):
            if column not in attempt_columns:
                db.execute(f"ALTER TABLE attempts ADD COLUMN {column} TEXT")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS receipt_document ON attempts(receipt_document)")
        if not any(r["name"] == "revision" for r in db.execute("PRAGMA table_info(issuers)")):
            db.execute("ALTER TABLE issuers ADD COLUMN revision INTEGER NOT NULL DEFAULT 0")
        db.execute("CREATE INDEX IF NOT EXISTS attempts_order ON attempts(order_id)")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS active_attempt ON attempts(order_id) WHERE active=1")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS order_request ON orders(trainer,request_key)")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS order_approval ON orders(approval_ref) WHERE approval_ref IS NOT NULL")
        db.execute("""CREATE UNIQUE INDEX IF NOT EXISTS approved_attempt
            ON attempts(order_id) WHERE approval_ref IS NOT NULL""")
        # An older release cannot treat an approved draft as a regular order after rollback.
        db.execute("""CREATE TRIGGER IF NOT EXISTS check_attempt_approval BEFORE INSERT ON attempts
            WHEN NEW.approval_ref IS NOT (SELECT approval_ref FROM orders WHERE id=NEW.order_id)
            BEGIN
                SELECT RAISE(ABORT, 'Attempt approval does not match the order');
            END""")
        if not existing_runtime:
            db.execute("INSERT OR IGNORE INTO issuers(user_id, enabled) VALUES(?, 1)", (initial_issuer,))
        if mode in ("demo", "rehearsal"):
            db.execute("""CREATE TABLE IF NOT EXISTS sim_settings (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), fault TEXT NOT NULL DEFAULT 'normal')""")
            db.execute("INSERT OR IGNORE INTO sim_settings(singleton) VALUES(1)")
            db.execute("""CREATE TABLE IF NOT EXISTS sim_requests(
                id INTEGER PRIMARY KEY, attempt_id INTEGER NOT NULL, body TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS sim_bills(
                number TEXT PRIMARY KEY, request_id INTEGER UNIQUE REFERENCES sim_requests(id),
                status INTEGER NOT NULL DEFAULT 0, paid_at INTEGER,
                unreachable INTEGER NOT NULL DEFAULT 0)""")
    with connection(path) as db:
        db.execute("PRAGMA journal_mode=WAL")
