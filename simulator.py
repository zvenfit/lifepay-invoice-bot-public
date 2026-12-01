"""Synthetic LIFE PAY Bill API. All calls are local SQLite transactions."""
import json
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from database import connection

MOSCOW = ZoneInfo("Europe/Moscow")
FAULTS = {
    "normal": "Обычный ответ",
    "timeout": "Таймаут после создания",
    "no_number": "Ответ без номера",
    "no_link": "Номер без ссылки",
    "before_create": "Сбой до создания",
}


def payment_time(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Укажите дату платежа")
    dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=MOSCOW)
    return int(dt.timestamp())


def link(number):
    return "https://pay.example.invalid/bill/" + number


class LocalLifePay:
    def __init__(self, path, clock=time.time):
        self.path = path
        self.clock = clock

    def create(self, body, attempt_id):
        # The internal trace belongs to the simulator, outside the Bill API payload.
        with connection(self.path, write=True) as db:
            fault = db.execute("SELECT fault FROM sim_settings").fetchone()[0]
            db.execute("UPDATE sim_settings SET fault='normal'")
            request_id = db.execute(
                "INSERT INTO sim_requests(attempt_id,body) VALUES(?,?)",
                (attempt_id, json.dumps(body, ensure_ascii=False)),
            ).lastrowid
            number = "LP-" + str(request_id).zfill(6)
            if fault != "before_create":
                db.execute("INSERT INTO sim_bills(number,request_id) VALUES(?,?)", (number, request_id))
        if fault in ("timeout", "before_create"):
            raise TimeoutError()
        data = {"created": int(self.clock())}
        if fault != "no_number":
            data["number"] = number
        if fault != "no_link":
            data["paymentUrlWeb"] = link(number)
        return {"code": 0, "data": data}

    def status(self, number):
        with connection(self.path) as db:
            row = db.execute("SELECT status,unreachable FROM sim_bills WHERE number=?", (number,)).fetchone()
        if row is None or row["unreachable"]:
            raise ConnectionError()
        return {"number": number, "status": row["status"], "interval": 2}

    def notification(self, number):
        with connection(self.path) as db:
            row = db.execute("""SELECT b.paid_at, r.body FROM sim_bills b JOIN sim_requests r
                ON r.id=b.request_id WHERE b.number=? AND b.status=10""", (number,)).fetchone()
        if not row or row["paid_at"] is None:
            return None
        return {"type": "payment", "status": "success", "number": number,
                "amount": json.loads(row["body"])["amount"],
                "created": datetime.fromtimestamp(row["paid_at"], timezone.utc).isoformat()}

    def transactions(self, day, offset, limit):
        with connection(self.path) as db:
            rows = db.execute("""SELECT b.number,b.paid_at,r.body FROM sim_bills b
                JOIN sim_requests r ON r.id=b.request_id WHERE b.paid_at IS NOT NULL
                AND (? IS NULL OR date(b.paid_at,'unixepoch')=?) ORDER BY b.paid_at DESC,b.number
                LIMIT ? OFFSET ?""", (day, day, limit, offset)).fetchall()
        return [{"number": row["number"], "type": "payment", "status": "success",
                 "amount": json.loads(row["body"])["amount"],
                 "created": datetime.fromtimestamp(row["paid_at"], timezone.utc).isoformat()}
                for row in rows]

    def set_status(self, number, code, paid_at):
        with connection(self.path, write=True) as db:
            row = db.execute("SELECT paid_at FROM sim_bills WHERE number=?", (number,)).fetchone()
            if row is None:
                raise ValueError("Нет такого счёта в имитаторе")
            if code == 10 and row["paid_at"] is None and paid_at is None:
                raise ValueError("Укажите дату платежа")
            db.execute("""UPDATE sim_bills SET status=?,paid_at=COALESCE(paid_at,?)
                WHERE number=?""", (code, paid_at if code == 10 else None, number))
