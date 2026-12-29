"""Orders, durable invoice attempts, settlement reconciliation and monthly totals."""
import calendar
import fcntl
import logging
import re
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from typing import Optional

from database import connection, initialize
from simulator import LocalLifePay, MOSCOW, link
from staff import DEMO_STAFF

AMOUNTS = (340, 875, 1475, 2640, 3790, 5285, 6870, 8245, 11730, 16465)
DESCRIPTION = "Учебный счёт за занятие"
MAX_DESCRIPTION_LENGTH = 3800
TRAINER, SECOND, ADMIN, OWNER, MANAGER, SIM = 101, 102, 201, 301, 302, 901
ORDER_PAGE_SIZE = 8
REPORT_PAGE_SIZE = 10
ORDER_COLUMNS = """SELECT o.*,a.state,a.code,a.expires,a.number,a.issued_at,a.created_at,a.paid_at """
MONTHS = ("Январь", "Февраль", "Март", "Апрель", "Май", "Июнь",
          "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь")
STATE = {"draft": "К подтверждению", "review": "Нужна сверка",
         "waiting": "Ожидает оплаты", "paid": "Оплачено",
         "canceled": "Отменён", "failed": "Платёж неуспешен", "unknown": "Неизвестный статус"}

REPORT_MARKS = {"paid": ("✅", STATE["paid"]), "waiting": ("🕒", STATE["waiting"]),
                "processing": ("🔄", "В обработке"), "failed": ("❌", STATE["failed"]),
                "canceled": ("🚫", STATE["canceled"]), "expired": ("🛑", "Срок ссылки истёк"),
                "review": ("⚠️", STATE["review"]), "unknown": ("❔", STATE["unknown"])}

ORDER_MARKS = {**REPORT_MARKS, "draft": ("📝", "Черновик")}


class Denied(Exception):
    pass


def valid_rubles(amount):
    return type(amount) is int and 0 < amount <= (2**63 - 1) // 100


def valid_invoice_description(description):
    return (isinstance(description, str) and bool(description.strip())
            and len(description.encode("utf-16-le")) <= MAX_DESCRIPTION_LENGTH * 2)


@dataclass(frozen=True)
class InvoiceSettings:
    prices_rubles: tuple
    description: str

    def __post_init__(self):
        if (not isinstance(self.prices_rubles, tuple) or not self.prices_rubles
                or not all(valid_rubles(amount) for amount in self.prices_rubles)
                or len(set(self.prices_rubles)) != len(self.prices_rubles)):
            raise ValueError("Прайс должен содержать уникальные положительные суммы в целых рублях")
        if not valid_invoice_description(self.description):
            raise ValueError(f"Задайте назначение платежа до {MAX_DESCRIPTION_LENGTH} символов")


@dataclass(frozen=True)
class ApprovedIssue:
    reference: str
    issuer_id: int
    amount_rubles: int
    expires_at: Optional[str] = None
    deadline: Optional[int] = field(init=False, repr=False, compare=False)

    def __post_init__(self):
        if not isinstance(self.reference, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", self.reference):
            raise ValueError("Укажите идентификатор согласования из букв, цифр, дефисов или подчёркиваний")
        if type(self.issuer_id) is not int or not 0 < self.issuer_id < 2**52:
            raise ValueError("Укажите числовой Telegram ID согласованного сотрудника")
        if not valid_rubles(self.amount_rubles):
            raise ValueError("Укажите положительную сумму согласованного счёта в целых рублях")
        deadline = None
        if self.expires_at is not None:
            if isinstance(self.expires_at, str) and re.fullmatch(
                    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:Z|[+-][0-9]{2}:[0-5][0-9])",
                    self.expires_at):
                deadline = zoned_timestamp(self.expires_at)
            if deadline is None:
                raise ValueError("Укажите expires_at с секундами и часовым поясом, например 2026-12-01T18:00:00+03:00")
        object.__setattr__(self, "deadline", deadline)

    @property
    def amount(self):
        return self.amount_rubles * 100

    def is_expired(self, now):
        return self.deadline is not None and now >= self.deadline


def rubles(kopecks):
    whole, fraction = divmod(kopecks, 100)
    decimal = "," + str(fraction).zfill(2) if fraction else ""
    return f"{whole:,}".replace(",", " ") + decimal + " ₽"


def api_amount(kopecks):
    return f"{kopecks // 100}.{kopecks % 100:02d}"


def matches_amount(value, kopecks):
    if not isinstance(value, (str, int, Decimal)) or isinstance(value, bool):
        return False
    try:
        amount = Decimal(str(value))
        return amount.is_finite() and amount == Decimal(api_amount(kopecks))
    except InvalidOperation:
        return False


def valid_timestamp(value):
    if type(value) is not int or value <= 0:
        return False
    try:
        datetime.fromtimestamp(value, MOSCOW)
    except (ValueError, OverflowError, OSError):
        return False
    return True


def zoned_timestamp(value):
    if not isinstance(value, str):
        return None
    try:
        date = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if date.tzinfo is not None:
            timestamp = int(date.timestamp())
            if valid_timestamp(timestamp):
                return timestamp
    except (ValueError, OverflowError, OSError):
        pass
    return None


def order_number(order_id):
    return f"Счёт №{order_id}"


def require_issuer(db, actor):
    if not db.execute("SELECT 1 FROM issuers WHERE user_id=? AND enabled=1", (actor,)).fetchone():
        raise Denied("Выставление ссылок отключено")


def authorized_order(db, actor, order_id, *, admin, own_only=False):
    row = db.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
    if not row or actor is None or ((own_only or actor != admin) and actor != row["trainer"]):
        raise Denied("Доступ к этому заказу закрыт")
    return row


class Billing:
    def __init__(self, path, ttl=60, clock=time.time, *, provider=None, staff=None, transaction_history=False,
                 rehearsal=False, issuance_paused=False, approved_issue=None, before_create=None, invoice=None):
        if type(ttl) is not int or not 5 <= ttl <= 4320:
            raise ValueError("TTL должен быть от 5 до 4320 минут")
        self.path, self.ttl, self.clock = path, ttl, clock
        self.staff = staff or DEMO_STAFF
        self.provider = LocalLifePay(path, clock=clock) if provider is None else provider
        self.is_demo = isinstance(self.provider, LocalLifePay)
        if rehearsal and not self.is_demo:
            raise ValueError("Для репетиции нужен локальный имитатор")
        self.rehearsal = rehearsal
        self.browser_demo = self.is_demo and not rehearsal
        self.transaction_history = self.is_demo or transaction_history
        self.issuance_paused = issuance_paused
        self.description = DESCRIPTION if invoice is None else invoice.description
        prices = AMOUNTS if invoice is None else invoice.prices_rubles
        self.prices = {f"rubles-{amount}": amount * 100 for amount in prices}
        if approved_issue is not None:
            if not issuance_paused:
                raise ValueError("Согласованный счёт требует общей паузы выдачи")
            if approved_issue.amount not in self.prices.values():
                raise ValueError("Выберите для согласованного счёта одну из сумм бота")
        mode = "demo" if self.browser_demo else "pilot"
        initialize(path, self.staff.trainer, mode="rehearsal" if rehearsal else mode, description=self.description)
        self.approved_issue = None
        self.approval_added = False
        if approved_issue is not None:
            self.approved_issue, self.approval_added = self._bind_approval(approved_issue)
        self.before_create = before_create

    def _bind_approval(self, approval):
        terms = (approval.issuer_id, approval.amount, approval.deadline)
        with connection(self.path, write=True) as db:
            # An order created by the previous candidate has no recorded deadline.
            insertion = db.execute("""INSERT INTO issue_approvals(reference,issuer_id,amount,deadline)
                SELECT ?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM orders WHERE approval_ref=?)
                ON CONFLICT(reference) DO NOTHING""", (approval.reference, *terms, approval.reference))
            inserted = insertion.rowcount == 1
            saved = db.execute("SELECT issuer_id,amount,deadline FROM issue_approvals WHERE reference=?",
                               (approval.reference,)).fetchone()
        if saved is not None and tuple(saved) == terms:
            return approval, inserted
        logging.warning("Одноразовая выдача приостановлена. Для изменённых или несохранённых условий нужен новый идентификатор согласования.")
        return None, False

    @contextmanager
    def creation_lock(self):
        # Serializes the local provider boundary and manual reconciliation, even
        # across processes. OS releases it on crash. SQLite stores the claim.
        with open(str(self.path) + ".create.lock", "ab") as handle:
            fcntl.flock(handle, fcntl.LOCK_EX)
            yield

    def draft(self, trainer, request_key=None):
        self.require_issuance()
        if request_key is not None and (not isinstance(request_key, str) or not 0 < len(request_key) <= 200):
            raise ValueError("Некорректный идентификатор запроса")
        with connection(self.path, write=True) as db:
            require_issuer(db, trainer)
            if request_key is not None:
                existing = db.execute("SELECT id FROM orders WHERE trainer=? AND request_key=?",
                                      (trainer, request_key)).fetchone()
                if existing:
                    return existing["id"]
            return db.execute("INSERT INTO orders(trainer,request_key,description,drafted_at) VALUES(?,?,?,?)",
                              (trainer, request_key, self.description, int(self.clock()))).lastrowid

    def approved_order(self, trainer, reference):
        approval = self.approved_issue
        if approval is None or (trainer, reference) != (approval.issuer_id, approval.reference):
            raise Denied("Согласованная выдача недоступна")
        with connection(self.path, write=True) as db:
            require_issuer(db, trainer)
            order = db.execute("SELECT * FROM orders WHERE approval_ref=?", (reference,)).fetchone()
            if order:
                if not self.can_issue_order(trainer, order):
                    raise Denied("Для других условий нужен новый идентификатор согласования")
                return order["id"]
            now = self.clock()
            if approval.is_expired(now):
                raise Denied("Срок согласованной выдачи истёк")
            return db.execute("""INSERT INTO orders(trainer,amount,description,drafted_at,approval_ref)
                VALUES(?,?,?,?,?)""", (trainer, approval.amount, self.description, int(now), reference)).lastrowid

    def issuer_status(self, user_id):
        with connection(self.path) as db:
            row = db.execute("SELECT enabled FROM issuers WHERE user_id=?", (user_id,)).fetchone()
        return bool(row["enabled"]) if row else None

    def issuers(self):
        return self.issuer_snapshot()[0]

    def issuer_snapshot(self):
        with connection(self.path) as db:
            rows = db.execute("SELECT user_id, enabled, revision FROM issuers ORDER BY user_id").fetchall()
        return {row["user_id"]: bool(row["enabled"]) for row in rows}, sum(row["revision"] for row in rows)

    def set_issuer(self, actor, user_id, enabled, expected_revision=None):
        if actor != self.staff.owner:
            raise Denied("Доступом управляет владелец")
        if type(user_id) is not int or not 0 < user_id < 2**52 or (self.browser_demo and user_id == SIM):
            raise ValueError("Введите числовой Telegram ID сотрудника")
        if type(enabled) is not bool:
            raise ValueError("Выберите действие с доступом")
        with self.creation_lock(), connection(self.path, write=True) as db:
            revision = db.execute("SELECT COALESCE(SUM(revision),0) FROM issuers").fetchone()[0]
            if expected_revision is not None and (type(expected_revision) is not int or expected_revision != revision):
                raise ValueError("Права изменились. Откройте список сотрудников снова")
            db.execute("""INSERT INTO issuers(user_id,enabled,revision) VALUES(?,?,1)
                ON CONFLICT(user_id) DO UPDATE SET enabled=excluded.enabled,revision=issuers.revision+1
                WHERE issuers.enabled!=excluded.enabled""", (user_id, enabled))

    def require_issuance(self):
        if self.issuance_paused:
            raise Denied("Выставление счетов приостановлено до сверки")

    def can_issue_order(self, trainer, order):
        if order["trainer"] != trainer:
            return False
        if order["approval_ref"] is None:
            return not self.issuance_paused
        approval = self.approved_issue
        return approval is not None and (trainer, order["approval_ref"], order["amount"]) == (
            approval.issuer_id, approval.reference, approval.amount)

    def choose(self, trainer, order_id, variant, note):
        self.require_issuance()
        if type(variant) is not str or variant not in self.prices:
            raise ValueError("Выберите сумму кнопкой")
        amount = self.prices[variant]
        if not isinstance(note, str) or len(note) > 80:
            raise ValueError("Пометка должна быть короче 81 символа")
        with connection(self.path, write=True) as db:
            require_issuer(db, trainer)
            order = authorized_order(db, trainer, order_id, admin=self.staff.admin, own_only=True)
            if order["approval_ref"] is not None:
                raise Denied("Сумма согласованного счёта задана при согласовании")
            if order["amount"] is None:
                db.execute("UPDATE orders SET amount=?,note=? WHERE id=?",
                           (amount, note.strip(), order_id))
            elif order["amount"] != amount:
                raise ValueError("В этом заказе уже сохранена другая сумма")

    def details(self, actor, order_id):
        with connection(self.path) as db:
            order = dict(authorized_order(db, actor, order_id, admin=self.staff.admin))
            attempts = [dict(r) for r in db.execute(
                "SELECT * FROM attempts WHERE order_id=? ORDER BY id DESC", (order_id,))]
        return order, attempts

    def order_source(self, actor):
        source = """FROM orders o LEFT JOIN attempts a ON a.id=(
            SELECT t.id FROM attempts t WHERE t.order_id=o.id AND (t.state='paid' OR t.active=1)
            ORDER BY (t.state='paid') DESC,t.id DESC LIMIT 1) WHERE o.amount IS NOT NULL"""
        if actor != self.staff.admin:
            source += " AND o.trainer=:actor"
        return source

    def orders(self, actor, *, limit=-1):
        with connection(self.path) as db:
            return db.execute(ORDER_COLUMNS + self.order_source(actor) + " ORDER BY o.id DESC LIMIT :limit",
                              {"actor": actor, "limit": limit}).fetchall()

    def order_page(self, actor, month=None, page=0):
        if type(page) is not int or page < 0:
            raise ValueError("Некорректная страница списка")
        params = {"actor": actor}
        source = self.order_source(actor)
        if month is not None:
            params["start"], params["end"] = month_bounds(month)
            date = "COALESCE(a.issued_at,a.created_at,o.drafted_at)"
            source += f" AND {date} >= :start AND {date} < :end"
        with connection(self.path) as db:
            db.execute("BEGIN")
            count = db.execute("SELECT COUNT(*) " + source, params).fetchone()[0]
            pages = max(1, (count + ORDER_PAGE_SIZE - 1) // ORDER_PAGE_SIZE)
            page = min(page, pages - 1)
            rows = db.execute(ORDER_COLUMNS + source + " ORDER BY o.id DESC LIMIT :limit OFFSET :offset",
                {**params, "limit": ORDER_PAGE_SIZE, "offset": page * ORDER_PAGE_SIZE}).fetchall()
        return {"rows": rows, "count": count, "page": page, "pages": pages}

    def confirm(self, trainer, order_id, generation=0):
        with self.creation_lock():
            with connection(self.path, write=True) as db:
                require_issuer(db, trainer)
                order = authorized_order(db, trainer, order_id, admin=self.staff.admin, own_only=True)
                if not self.can_issue_order(trainer, order):
                    raise Denied("Выставление этого счёта приостановлено")
                if order["amount"] is None:
                    raise ValueError("Сначала выберите сумму")
                if db.execute("SELECT 1 FROM attempts WHERE order_id=? AND state='paid'", (order_id,)).fetchone():
                    return
                last = db.execute("SELECT id,active FROM attempts WHERE order_id=? ORDER BY id DESC LIMIT 1",
                                  (order_id,)).fetchone()
                if (last and (order["approval_ref"] is not None or last["active"] or last["id"] != generation)
                        or not last and generation != 0):
                    return
                if not valid_invoice_description(order["description"]):
                    raise ValueError("Назначение не помещается в подтверждение. Создайте новый счёт")
                created = int(self.clock())
                if order["approval_ref"] is not None and self.approved_issue.is_expired(created):
                    raise Denied("Срок согласованной выдачи истёк")
                attempt = db.execute("INSERT INTO attempts(order_id,created_at,expires,approval_ref) VALUES(?,?,?,?)",
                                     (order_id, created, created + self.ttl * 60, order["approval_ref"])).lastrowid
            payload = {"method": "sbp", "amount": api_amount(order["amount"]),
                       "description": order["description"], "ttl": self.ttl, "send_sms": False}
            if self.before_create is not None:
                self.before_create()
                if order["approval_ref"] is not None and self.approved_issue.is_expired(self.clock()):
                    return
            try:
                response = self.provider.create(payload, attempt)
            except (OSError, ValueError):
                return  # The precommitted attempt already requires reconciliation.
            result = issued_bill(response, order["amount"], created, self.clock())
            if not result:
                return
            number, url, issued, delay, conflict = result
            with connection(self.path, write=True) as db:
                # A number already owned by another attempt cannot be assigned here.
                db.execute("""UPDATE attempts SET number=?,url=?,state=?,issued_at=?,delay=?,next_poll=?,contract_conflict=? WHERE id=?
                    AND NOT EXISTS (SELECT 1 FROM attempts WHERE number=?)""",
                    (number, url, "waiting" if url else "review", issued, delay,
                     self.clock() + delay, conflict, attempt, number))

    def simulate_payment(self, actor, order_id, number):
        if not self.rehearsal or actor != self.staff.admin:
            raise Denied("Учебная оплата недоступна")
        with self.creation_lock():
            _, attempts = self.details(actor, order_id)
            attempt = next((a for a in attempts if a["active"]), None)
            if not number or not attempt or attempt["number"] != number:
                raise ValueError("Откройте текущий счёт")
            if attempt["state"] == "paid":
                return
            now = int(self.clock())
            if attempt["state"] != "waiting" or not attempt["url"] or now >= attempt["expires"]:
                raise ValueError("Эта ссылка уже недоступна")
            self.provider.set_status(number, 10, now)
            self.record_sim_notification(self.provider.notification(number))
            # Make the usual status read available immediately after the local event.
            with connection(self.path, write=True) as db:
                db.execute("UPDATE attempts SET next_poll=0 WHERE id=? AND state!='paid'", (attempt["id"],))
            self.poll(number)

    def poll(self, number=None, *, stop_requested=None):
        """Return whether a usable status was read, or None if no status was requested."""
        cutoff = self.clock()
        provider_answered = None
        with connection(self.path) as db:
            rows = db.execute("""SELECT a.*,o.amount FROM attempts a JOIN orders o ON o.id=a.order_id
                WHERE a.number IS NOT NULL AND a.contract_conflict=0 AND a.state!='paid' AND a.next_poll<=?
                AND (? IS NULL OR a.number=?) ORDER BY a.next_poll,a.id LIMIT 100""",
                (cutoff, number, number)).fetchall()
        for item in rows:
            if stop_requested is not None and stop_requested():
                break
            # Lease just before calling the provider. A slow batch must not let
            # the leases for all its still-unstarted requests lapse together.
            lease = self.clock() + 30
            with connection(self.path, write=True) as db:
                claimed = db.execute("""UPDATE attempts SET next_poll=?
                    WHERE id=? AND state!='paid' AND next_poll<=?""",
                    (lease, item["id"], cutoff)).rowcount
            if not claimed:
                continue
            if provider_answered is None:
                provider_answered = False
            state, code, conflicts, delay, finished, answered = self.observe(item)
            provider_answered = provider_answered or answered
            with connection(self.path, write=True) as db:
                # An obsolete poll cannot undo a newer observation. Authenticated
                # payment confirmation remains authoritative even if a lease lapsed.
                db.execute("""UPDATE attempts SET state=?,code=?,
                    paid_at=CASE WHEN ?='paid' THEN notice_paid_at END, confirmed_at=?,delay=?,next_poll=?,
                    receipt=CASE WHEN ?='paid' AND receipt_document IS NOT NULL THEN 'printed' ELSE receipt END,
                    status_conflicts=?
                    WHERE id=? AND state!='paid' AND (next_poll=? OR (?='paid' AND status_conflicts=0))""",
                    (state, code, state, int(finished) if state == "paid" else None,
                     delay, finished if state == "paid" and self.transaction_history else finished + delay,
                     state, conflicts, item["id"], lease, state))
        return provider_answered

    def observe(self, item):
        answered = False
        code = None
        conflicts = item["status_conflicts"]
        try:
            result = self.provider.status(item["number"])
            if not isinstance(result, dict):
                raise ValueError("Некорректный ответ о статусе счёта")
            code = result.get("status")
            if type(code) is not int or not 0 <= code <= 2**31-1:
                raise ValueError("Некорректный статус счёта")
            # A later omitted field cannot clear earlier contradictory evidence.
            if result.get("number") != item["number"]:
                conflicts |= 1
                raise ValueError("Ответ относится к другому счёту")
            if result.get("number_explicit", True):
                conflicts &= ~1
            if conflicts & 1:
                raise ValueError("Номер в ответе требует сверки")
            checks = (
                (2, "type" in result, result.get("type") == "payment"),
                (4, "amount" in result, matches_amount(result.get("amount"), item["amount"])),
            )
            for bit, explicit, matches in checks:
                if explicit:
                    conflicts = conflicts & ~bit if matches else conflicts | bit
            if conflicts:
                raise ValueError("Ответ не соответствует счёту")
            answered = True
            state = {0:"waiting", 15:"waiting", 10:"paid", 20:"failed", 30:"canceled"}.get(code,"unknown")
            interval = result.get("interval")
            delay = interval if type(interval) is int and 0 < interval <= 86400 else max(item["delay"], 5)
            if state == "waiting" and (not item["url"] or self.clock() >= item["expires"]):
                state = "review"
        except (ValueError, OSError):
            delay = max(item["delay"], min(300, max(4, item["delay"] * 2)))
            state, code = "review", None
            if not self.is_demo:
                logging.warning("Не удалось проверить статус счёта в LIFE PAY")
        historical = code in (20, 30) or self.clock() >= item["expires"]
        if not item["active"] or (not self.is_demo and historical):
            # Keep checking for late confirmations after restarts, without
            # spending active-checkout capacity on historical attempts.
            delay = max(delay, min(3600, max(300, item["delay"] * 2)))
        finished = self.clock()
        return state, code, conflicts, delay, finished, answered

    def sync(self, *, stop_requested=None):
        provider_answered = self.poll(stop_requested=stop_requested)
        if self.transaction_history and not (stop_requested and stop_requested()):
            self.recover_payment_date()
        return provider_answered

    def recover_payment_date(self):
        """Read one page per background cycle and resume from it after a restart."""
        now = self.clock()
        with connection(self.path, write=True) as db:
            bill = db.execute("""SELECT a.*,o.amount FROM attempts a JOIN orders o ON o.id=a.order_id
                WHERE a.state='paid' AND a.code=10 AND a.paid_at IS NULL AND a.number IS NOT NULL
                AND a.next_poll<=? ORDER BY a.next_poll,a.id LIMIT 1""", (now,)).fetchone()
            if bill is None:
                return
            lease = now + 60
            db.execute("UPDATE attempts SET next_poll=? WHERE id=?", (lease, bill["id"]))
        page = self.history_page(bill)
        if page is None:
            return
        paid, day, offset, retry = page
        with connection(self.path, write=True) as db:
            db.execute("""UPDATE attempts SET paid_at=?,history_day=?,history_offset=?,next_poll=?
                WHERE id=? AND state='paid' AND paid_at IS NULL AND next_poll=?""",
                (paid, day, offset, retry, bill["id"], lease))

    def history_page(self, bill):
        lower = bill["issued_at"] or bill["created_at"]
        upper = bill["confirmed_at"] or int(self.clock())
        if lower and lower > upper:
            return
        # LIFE PAY's day filter is UTC. With no lower bound, page the unfiltered journal.
        day = bill["history_day"]
        if day is None and lower:
            day = upper // 86400
        day_filter = datetime.fromtimestamp(day * 86400, timezone.utc).date().isoformat() if day is not None else None
        offset = bill["history_offset"] or 0
        page_size = 10
        try:
            rows = self.provider.transactions(day_filter, offset, page_size)
        except (ValueError, OSError):
            if not self.is_demo:
                logging.warning("Не удалось прочитать журнал LIFE PAY")
            return  # Lease expiry retries the same page.
        paid = None
        for row in rows:
            if not isinstance(row, dict) or row.get("type") != "payment" or row.get("status") != "success":
                continue
            if str(row.get("number")) != bill["number"] or not matches_amount(row.get("amount"), bill["amount"]):
                continue
            stamp = zoned_timestamp(row.get("created"))
            if stamp is not None and (lower is None or lower <= stamp) and stamp <= upper:
                paid = stamp
                break
        retry = self.clock() + 1
        if len(rows) == page_size:
            offset += len(rows)
        elif lower and day is not None and day > lower // 86400:
            day, offset = day - 1, 0
        else:
            # The transaction can appear after the bill status changes.
            day, offset, retry = None, 0, self.clock() + 60
        return paid, day, offset, retry

    def record_sim_notification(self, event):
        # Only the local provider emits trusted events here. The pilot has no inbound receiver.
        if not self.is_demo:
            raise Denied("Уведомление имитатора доступно только в демо")
        if not isinstance(event, dict) or event.get("type") != "payment" or event.get("status") != "success":
            return
        number = event.get("number")
        timestamp = zoned_timestamp(event.get("created"))
        if not isinstance(number, str) or not number or timestamp is None:
            return
        with connection(self.path, write=True) as db:
            row = db.execute("""SELECT a.*,o.amount FROM attempts a JOIN orders o ON o.id=a.order_id
                WHERE a.number=?""", (number,)).fetchone()
            if not row or not matches_amount(event.get("amount"), row["amount"]):
                return
            issued = row["issued_at"] or row["created_at"]
            latest = row["confirmed_at"] if row["confirmed_at"] is not None else self.clock()
            if (issued is not None and timestamp < issued) or timestamp > latest:
                return
            # Persist before polling: a lease, outage or restart can delay status 10.
            db.execute("""UPDATE attempts SET notice_paid_at=?,
                paid_at=CASE WHEN state='paid' AND code=10 THEN ? ELSE paid_at END
                WHERE id=? AND paid_at IS NULL AND (notice_paid_at IS NULL OR notice_paid_at=?)""",
                (timestamp, timestamp, row["id"], timestamp))

    def payment_webhook(self, number, operation, amount=None):
        if operation != "payment" or not isinstance(number, str) or not number:
            return
        if amount is not None:
            with connection(self.path) as db:
                row = db.execute("""SELECT o.amount FROM orders o JOIN attempts a
                    ON a.order_id=o.id WHERE a.number=?""", (number,)).fetchone()
            if not row or not matches_amount(amount, row["amount"]):
                return
        self.poll(number)

    def reconcile(self, order_id, operation, number="", *, expected_attempt_id=None):
        if not self.is_demo:
            raise Denied("Сверка по журналу имитатора доступна только в демо")
        # Only the demo can attest synthetic trace correspondence/absence here.
        with self.creation_lock(), connection(self.path, write=True) as db:
            attempt = db.execute("SELECT * FROM attempts WHERE order_id=? AND active=1",
                                 (order_id,)).fetchone()
            if not attempt or attempt["state"] == "paid":
                raise ValueError("Нет спорной попытки")
            if expected_attempt_id is None:
                # Legacy browser controls predate attempt IDs. They are only
                # unambiguous before the order has ever been reissued.
                same_attempt = not db.execute("SELECT 1 FROM attempts WHERE order_id=? AND id!=?",
                                              (order_id, attempt["id"])).fetchone()
            else:
                same_attempt = type(expected_attempt_id) is int and expected_attempt_id == attempt["id"]
            if not same_attempt:
                raise ValueError("Попытка изменилась. Снова откройте заказ для сверки")
            existing = db.execute("""SELECT b.* FROM sim_bills b JOIN sim_requests r
                ON r.id=b.request_id WHERE r.attempt_id=?""", (attempt["id"],)).fetchone()
            if operation == "attach":
                if (not existing or number != existing["number"]
                        or (attempt["number"] and attempt["number"] != number)):
                    raise ValueError("Номер не соответствует этой попытке")
                # Expose the link only after confirming that it remains payable.
                state = ("waiting" if not existing["unreachable"] and existing["status"] in (0, 15)
                         and existing["paid_at"] is None and self.clock() < attempt["expires"] else "review")
                db.execute("""UPDATE attempts SET number=?,url=?,state=?,next_poll=0
                    WHERE id=?""", (number, link(number), state, attempt["id"]))
                return
            if operation != "release":
                raise ValueError("Неизвестное действие сверки")
            if existing and (existing["unreachable"] or existing["paid_at"] is not None
                             or existing["status"] not in (20, 30)):
                raise ValueError("Нельзя подтвердить отсутствие оплаченного или доступного к оплате счёта")
            db.execute("UPDATE attempts SET active=0,number=COALESCE(number,?) WHERE id=?",
                       (existing["number"] if existing else None, attempt["id"]))

    def receipt_event(self, number, params):
        if not self.is_demo:
            raise Denied("События чеков имитатора доступны только в демо")
        transaction = params.get("lifepay_transaction")
        if (params.get("verified") is not True or params.get("type") != "payment"
                or params.get("command") not in ("fiscalPrint", "fiscalPrintFfd1_2")
                or not isinstance(transaction, dict) or transaction.get("number") != number):
            return
        status = params.get("status")
        fiscal = params.get("fiscal_data")
        if status == "printed":
            if not isinstance(fiscal, dict) or not all(
                    isinstance(fiscal.get(key), str) and re.fullmatch("[0-9]{1,32}", fiscal[key])
                    for key in ("fnSn", "fdNum", "fdValue")):
                return
            identity = f"{int(fiscal['fnSn'])}:{int(fiscal['fdNum'])}"
            document = sha256(identity.encode()).hexdigest()
            signature = sha256(f"{identity}:{int(fiscal['fdValue'])}".encode()).hexdigest()
        elif status != "fail":
            return
        with connection(self.path, write=True) as db:
            row = db.execute("""SELECT a.id,a.receipt_document,o.amount FROM attempts a JOIN orders o ON o.id=a.order_id
                WHERE a.number=?""", (number,)).fetchone()
            if not row or not matches_amount(params.get("purchase_amount"), row["amount"]):
                return
            if status == "printed":
                db.execute("""UPDATE attempts SET receipt_document=?,receipt_signature=?,
                    receipt=CASE WHEN state='paid' AND code=10 THEN 'printed' ELSE receipt END
                    WHERE id=? AND (receipt_document IS NULL OR receipt_signature=?)
                    AND NOT EXISTS (SELECT 1 FROM attempts WHERE receipt_document=? AND id!=?)""",
                    (document, signature, row["id"], signature, document, row["id"]))
            elif not row["receipt_document"]:
                db.execute("UPDATE attempts SET receipt='problem' WHERE id=? AND receipt='pending'", (row["id"],))

    def reconcile_payment(self, actor, number, amount, paid_at):
        """Record the actual payment time from an independently verified statement."""
        if self.staff.admin is None or actor != self.staff.admin:
            raise Denied("Дату операции сверяет администратор")
        if not isinstance(number, str) or not number or not isinstance(paid_at, str):
            raise ValueError("Укажите точный номер и дату платежа с часовым поясом")
        timestamp = zoned_timestamp(paid_at)
        if timestamp is None:
            raise ValueError("Укажите дату платежа с часовым поясом")
        with connection(self.path, write=True) as db:
            row = db.execute("""SELECT a.*,o.amount FROM attempts a JOIN orders o ON o.id=a.order_id
                WHERE a.number=? AND a.state='paid' AND a.code=10""", (number,)).fetchone()
            if not row or not matches_amount(amount, row["amount"]):
                raise ValueError("Проверьте номер, статус и сумму по операции LIFE PAY")
            if row["paid_at"] is not None:
                if row["paid_at"] != timestamp:
                    raise ValueError("У этой операции уже сохранена другая дата")
                return
            lower, upper = row["issued_at"] or row["created_at"], row["confirmed_at"]
            if lower is not None and upper is not None and lower > upper:
                lower = row["created_at"]
            if ((lower is not None and timestamp < lower)
                    or timestamp > (upper if upper is not None else self.clock())):
                raise ValueError("Дата выходит за период между созданием счёта и подтверждением оплаты")
            db.execute("UPDATE attempts SET paid_at=? WHERE id=?", (timestamp, row["id"]))

    def report(self, month):
        return self.monthly_report(month)["summary"]

    def monthly_report(self, month, page=0):
        start, end = month_bounds(month)
        if type(page) is not int or page < 0:
            raise ValueError("Некорректная страница отчёта")
        year, m = map(int, month.split("-"))
        params = {"start":start, "end":end, "now":self.clock(), "trainer":self.staff.trainer}
        # Both the statement and its pages use exactly the same payment-month rules.
        classified = """WITH bills AS (
            SELECT a.*, o.amount, COALESCE(a.issued_at, a.created_at) AS issue_date
            FROM attempts a JOIN orders o ON o.id=a.order_id
            WHERE o.trainer=:trainer AND (a.number IS NOT NULL OR a.active=1 OR a.state='paid')
        ), classified AS (
            SELECT bills.*,
                (state='paid' AND ((paid_at>=:start AND paid_at<:end)
                    OR (paid_at IS NULL AND issue_date>=:start
                        AND confirmed_at>=issue_date AND confirmed_at<:end))) AS counted,
                (state='paid' AND paid_at IS NULL AND (
                    (issue_date IS NOT NULL AND confirmed_at<issue_date)
                    OR ((confirmed_at IS NULL OR confirmed_at>=:start)
                        AND (issue_date IS NULL OR issue_date<:end)
                        AND (issue_date IS NULL OR confirmed_at IS NULL
                             OR issue_date<:start OR confirmed_at>=:end)))) AS undated,
                (active=1 AND state IN ('review','unknown') AND (code IS NULL OR code NOT IN (0,15))
                    AND :now>=:start AND (issue_date IS NULL OR issue_date<:end)) AS disputed
            FROM bills
        ), listed AS (
            SELECT * FROM classified WHERE counted OR undated OR disputed
                OR (issue_date>=:start AND issue_date<:end)
                OR (issue_date IS NULL AND paid_at IS NULL AND confirmed_at IS NULL AND :now>=:start)
        ) """
        with connection(self.path) as db:
            db.execute("BEGIN")  # Keep header and rows consistent if a payment arrives during a read.
            summary = db.execute(classified + """SELECT COUNT(*) AS n,
                COUNT(CASE WHEN undated THEN 1 END) AS undated,
                COUNT(CASE WHEN disputed THEN 1 END) AS disputed FROM listed""", params).fetchone()
            # Individual amounts fit SQLite INTEGER. Their sum can be larger.
            total_kopecks = sum(row[0] for row in db.execute(
                classified + "SELECT amount FROM classified WHERE counted AND amount IS NOT NULL", params))
            n = summary["n"]
            pages = max(1, (n + REPORT_PAGE_SIZE - 1) // REPORT_PAGE_SIZE)
            page = min(page, pages-1)
            rows = db.execute(classified + """SELECT *, COUNT(*) OVER (PARTITION BY order_id) AS attempts_in_list FROM listed
                ORDER BY COALESCE(issue_date, paid_at, confirmed_at) DESC, id DESC
                LIMIT :limit OFFSET :offset""",
                {**params, "limit":REPORT_PAGE_SIZE, "offset":page*REPORT_PAGE_SIZE}).fetchall()
        return format_report(self.staff.trainer_report_name, year, m, params["now"], total_kopecks, summary, rows, page, pages)


def page_bounds(page, count, size):
    if type(page) is not int or page < 0:
        raise ValueError("Некорректная страница")
    pages = max(1, (count + size - 1) // size)
    page = min(page, pages - 1)
    return page, pages, slice(page * size, (page + 1) * size)


def format_report(report_name, year, m, now, total_kopecks, summary, rows, page, pages):
    n = summary["n"]
    month_name = f"{MONTHS[m-1]} {year}"
    total = rubles(total_kopecks)
    scope = f" по ссылкам {report_name}" if report_name else ""
    if summary["undated"] or summary["disputed"]:
        header = f"{month_name} · Сверенная сумма{scope} — {total}. Итог неполный."
        if summary["undated"]:
            header += f" Оплат с неуточнённым месяцем: {summary['undated']}."
        if summary["disputed"]:
            header += f" Спорных попыток: {summary['disputed']}."
    else:
        header = f"{month_name} · Оплачено{scope} — {total}"
    return {"summary":header, "lines":[report_row(row, now, year) for row in rows],
            "count":n, "page":page, "pages":pages}


def issued_bill(response, amount, created, now):
    if not isinstance(response, dict) or type(response.get("code")) is not int or response["code"] != 0:
        return
    data = response.get("data")
    if not isinstance(data, dict) or type(data.get("number")) not in (int, str):
        return
    number = str(data["number"])
    if not number.strip() or len(number) > 64:
        return
    url = data.get("paymentUrlWeb") or data.get("paymentUrl") or None
    conflict = (data.get("method", "sbp") != "sbp"
                or ("amount" in data and not matches_amount(data["amount"], amount)))
    if conflict:
        url = None
        logging.warning("LIFE PAY вернул параметры, отличающиеся от запроса")
    issued = data.get("created")
    if not valid_timestamp(issued) or not created - 30 <= issued <= now + 30:
        issued = None
    interval = data.get("interval")
    delay = interval if type(interval) is int and 0 < interval <= 86400 else 0
    return number, url, issued, delay, conflict


def month_bounds(month):
    if not isinstance(month, str) or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
        raise ValueError("Выберите месяц в формате ГГГГ-ММ")
    year, m = map(int, month.split("-"))
    start = datetime(year, m, 1, tzinfo=MOSCOW)
    last = datetime(year, m, calendar.monthrange(year, m)[1], 23, 59, 59, tzinfo=MOSCOW)
    return int(start.timestamp()), int(last.timestamp()) + 1


def status_mark(row, now):
    state = row["state"] or "draft"
    if state == "waiting" or (state == "review" and row["code"] in (0, 15)):
        if row["expires"] is not None and now >= row["expires"]:
            return ORDER_MARKS["expired"]
    if state == "waiting" and row["code"] == 15:
        return ORDER_MARKS["processing"]
    return ORDER_MARKS[state]


def bill_dates(row):
    def local_date(timestamp):
        return datetime.fromtimestamp(timestamp, MOSCOW).strftime("%d.%m.%Y")

    if not row["state"]:
        return []
    if row["issued_at"] is not None:
        issue = "Выставлен " + local_date(row["issued_at"])
    elif row["created_at"] is not None:
        date = local_date(row["created_at"])
        issue = f"Выставлен {date} (по боту)" if row["number"] else f"Запрос на счёт {date}"
    else:
        issue = "Дата выставления неизвестна"
    dates = [issue]
    if row["state"] == "paid":
        if row["paid_at"] is not None:
            dates.append("Оплата " + local_date(row["paid_at"]))
        else:
            dates.append("Дата оплаты уточняется")
    return dates


def report_row(row, now, report_year):
    icon, _ = status_mark(row, now)
    dates = bill_dates(row)
    if row["state"] == "paid":
        if row["undated"]:
            dates.append("месяц на сверке")
        elif not row["counted"] and row["paid_at"] is not None:
            paid = datetime.fromtimestamp(row["paid_at"], MOSCOW)
            period = MONTHS[paid.month - 1].lower()
            if paid.year != report_year:
                period += f" {paid.year}"
            dates.append(f"В итоге за {period}")

    reference = order_number(row["order_id"])
    if row["attempts_in_list"] > 1:
        reference += f" / {row['number']}" if row["number"] else f" / попытка {row['id']}"
    return f"{icon} {reference} · {rubles(row['amount'])}\n" + " · ".join(dates)
