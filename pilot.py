"""Start the Telegram long-polling pilot, or check its configuration offline."""
import argparse
from dataclasses import dataclass
from getpass import getpass
import hashlib
import json
import logging
import os
from pathlib import Path
import signal
import sqlite3
import sys
from threading import Event, Thread
from typing import Optional, Union
from uuid import uuid4

from billing import AMOUNTS, ApprovedIssue, Billing, InvoiceSettings
from chat import Chat
from database import DATABASES, connection, readonly, verify_runtime_pair
from staff import Club, Staff, validate_staff_ids


BILL_STATUS_ERROR = ".billing-status-error"


@dataclass(frozen=True)
class Config:
    staff: Optional[Union[Club, Staff]]
    data_dir: Path
    ttl: int
    transaction_history: bool = False
    issuance_paused: bool = False
    approved_issue: Optional[ApprovedIssue] = None
    invoice: Optional[InvoiceSettings] = None

    def require_invoice(self):
        if self.invoice is None:
            raise ValueError("Для рабочих счетов укажите прайс и назначение платежа в настройке invoice")

    @classmethod
    def read(cls, filename, *, allow_unassigned=False):
        raw = json.loads(Path(filename).read_text(encoding="utf-8"))
        return cls.parse(raw, Path(filename).resolve().parent, allow_unassigned=allow_unassigned)

    @classmethod
    def parse(cls, raw, base_directory, *, allow_unassigned=False, cloud=False):
        required = {"trainer_id", "owner_id", "manager_id", "data_dir"}
        labels = {"trainer_name", "trainer_report_name"}
        allowed = required | labels | {"admin_id", "ttl_minutes", "transaction_history",
                                       "issuance_paused", "approved_issue", "invoice"}
        if cloud:
            required = {"owner_id", "data_dir"}
            allowed = required | {"ttl_minutes", "transaction_history", "issuance_paused", "approved_issue", "invoice"}
        if not isinstance(raw, dict) or not required <= raw.keys() <= allowed:
            if cloud:
                raise ValueError("Проверьте поля облачной конфигурации. Из ролей укажите только owner_id")
            raise ValueError("Проверьте поля JSON по образцу pilot.example.json")
        if not isinstance(raw["data_dir"], str) or not raw["data_dir"].strip():
            raise ValueError("Задайте каталог данных")
        directory = Path(raw["data_dir"]).expanduser()
        if not directory.is_absolute():
            directory = base_directory / directory
        ttl = raw.get("ttl_minutes", 1440 if cloud else 60)
        if type(ttl) is not int or not 5 <= ttl <= 4320:
            raise ValueError("Срок ссылки должен быть от 5 до 4320 минут")
        if cloud:
            staff = Club(raw["owner_id"])
        else:
            admin_id = raw.get("admin_id")
            roles = (raw["trainer_id"], raw["owner_id"], raw["manager_id"])
            if allow_unassigned and None in roles:
                validate_staff_ids(*roles, admin_id, allow_missing=True)
                staff = None
            else:
                staff = Staff(*roles, admin=raw["owner_id"] if admin_id is None else admin_id,
                              **{key: raw[key] for key in labels if key in raw})
        history = raw.get("transaction_history", False)
        paused = raw.get("issuance_paused", False)
        if type(history) is not bool or type(paused) is not bool:
            raise ValueError("transaction_history и issuance_paused должны быть true или false")
        invoice = raw.get("invoice")
        if invoice is not None:
            if (not isinstance(invoice, dict) or invoice.keys() != {"prices_rubles", "description"}
                    or not isinstance(invoice["prices_rubles"], list)):
                raise ValueError("Для настроек invoice задайте список prices_rubles и описание платежа description")
            invoice = InvoiceSettings(tuple(invoice["prices_rubles"]), invoice["description"])
        approval = raw.get("approved_issue")
        if approval is not None:
            if not paused or staff is None:
                raise ValueError("Согласованный счёт требует общей паузы выдачи и настроенных ролей")
            fields = {"reference", "issuer_id", "amount_rubles"}
            if not isinstance(approval, dict) or not fields <= approval.keys() <= fields | {"expires_at"}:
                raise ValueError("Для согласованного счёта задайте reference, issuer_id, amount_rubles и, при наличии срока, expires_at")
            if "expires_at" in approval and approval["expires_at"] is None:
                raise ValueError("Укажите дату и время в expires_at или удалите поле для согласования без срока")
            approval = ApprovedIssue(**approval)
            if approval.amount_rubles not in (AMOUNTS if invoice is None else invoice.prices_rubles):
                raise ValueError("Выберите для согласованного счёта одну из сумм бота")
        return cls(staff, directory.resolve(), ttl, history, paused, approval, invoice)


def account_fingerprint(login, bot_id):
    return hashlib.sha256((str(bot_id) + "\0" + login).encode()).hexdigest()


def bind_accounts(path, login, bot_id):
    # Bind the billing history to the same provider account and Telegram bot.
    # Credential rotation keeps the identity unchanged.
    fingerprint = account_fingerprint(login, bot_id)
    with connection(path, write=True) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS pilot_account (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), fingerprint TEXT NOT NULL, instance TEXT NOT NULL)""")
        db.execute("INSERT OR IGNORE INTO pilot_account VALUES(1,?,?)", (fingerprint, uuid4().hex))
        current = db.execute("SELECT fingerprint,instance FROM pilot_account WHERE singleton=1").fetchone()
        if current["fingerprint"] != fingerprint:
            raise ValueError("Этот каталог уже связан с другим ботом или кабинетом LIFE PAY")
        return current["instance"]


def bind_transport(path, instance):
    with connection(path, write=True) as db:
        tables = {r["name"] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "pilot_state_binding" not in tables:
            if tables:
                raise ValueError("Выберите базу Telegram из той же резервной копии, что и база счетов")
            db.execute("CREATE TABLE pilot_state_binding(id INTEGER PRIMARY KEY CHECK(id=1), instance TEXT NOT NULL)")
            db.execute("INSERT INTO pilot_state_binding VALUES(1,?)", (instance,))
        row = db.execute("SELECT instance FROM pilot_state_binding WHERE id=1").fetchone()
        if not row or row[0] != instance:
            raise ValueError("База Telegram принадлежит другой базе счетов")


def poll_bills(billing, stop, heartbeat):
    provider_error = heartbeat.with_name(BILL_STATUS_ERROR)
    while not stop.is_set():
        try:
            provider_answered = billing.sync(stop_requested=stop.is_set)
            if provider_answered is True:
                provider_error.unlink(missing_ok=True)
            elif provider_answered is False:
                provider_error.touch()
            heartbeat.touch()
        except (OSError, sqlite3.Error, ValueError):
            logging.error("Не удалось обновить статусы счетов. Следующий цикл повторит проверку.")
        stop.wait(1)


def bot_token(rehearsal):
    bot_key = os.environ.get("ZVENFIT_TELEGRAM_BOT_TOKEN", "").strip()
    if rehearsal and not bot_key:
        bot_key = os.environ.get("ZVENFIT_TELEGRAM_DEMO_TOKEN", "").strip()
    return bot_key


def bot_lock_directory():
    state = os.environ.get("STATE_DIRECTORY")
    return Path(state) / "locks" if state else Path.home() / ".local" / "state" / "zvenfit-invoice-bot"


def start(config, token=None, *, rehearsal=False):
    from telegram_bot import TelegramAPI, poll_lock, receive_ids

    if config.staff is None and not rehearsal:
        raise ValueError("Для рабочих счетов укажите Telegram ID сотрудников")
    bot_key = token or bot_token(rehearsal)
    missing = [] if bot_key else ["ZVENFIT_TELEGRAM_BOT_TOKEN"]
    if not rehearsal:
        missing.extend(key for key in ("ZVENFIT_LIFEPAY_LOGIN", "ZVENFIT_LIFEPAY_API_KEY")
                       if not os.environ.get(key, "").strip())
    if missing:
        raise ValueError("Задайте переменные окружения " + ", ".join(missing))
    if not rehearsal:
        config.require_invoice()

    api = TelegramAPI(bot_key)
    config.data_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    locks = bot_lock_directory()
    locks.mkdir(mode=0o700, parents=True, exist_ok=True)
    with poll_lock(locks / f"telegram-{api.bot_id}.lock"), poll_lock(config.data_dir / ".maintenance.lock"):
        if config.staff is None:
            print("Бот готов к знакомству. Откройте /start, чтобы получить свой Telegram ID.", flush=True)
            receive_ids(api)
        else:
            serve(config, api, rehearsal)


def verify_existing_pair(database, state, mode, trainer, login, bot_id):
    if not all(path.is_file() and path.stat().st_size > 0 for path in (database, state)):
        raise ValueError("Нужны обе существующие базы: billing.sqlite3 и telegram.sqlite3")
    try:
        with readonly(database) as bills, readonly(state) as updates:
            verify_runtime_pair(bills, updates, mode, initial_issuer=trainer, bot_id=bot_id,
                                fingerprint=account_fingerprint(login, bot_id))
    except ValueError as exc:
        raise ValueError(f"Нужна инициализированная рабочая пара баз. {exc}") from None
    except sqlite3.Error:
        raise ValueError("Нужна инициализированная рабочая пара баз") from None


def serve(config, api, rehearsal):
    from telegram_bot import run_polling

    mode = "rehearsal" if rehearsal else "pilot"
    directory = config.data_dir / "rehearsal" if rehearsal else config.data_dir
    database, state = (directory / name for name in DATABASES)
    existing = os.path.lexists(database)
    if config.approved_issue is not None and not all(
            path.is_file() and path.stat().st_size > 0 for path in (database, state)):
        raise ValueError("Для одноразовой выдачи нужны обе существующие базы: billing.sqlite3 и telegram.sqlite3")
    if existing != os.path.lexists(state):
        raise ValueError("Ожидаются обе базы из одного комплекта. Остановите запуск и восстановите пару")
    if not existing and not rehearsal and not config.issuance_paused:
        raise ValueError("Первый рабочий запуск требует паузы выдачи и пустого каталога")
    if state.resolve() == database.resolve() or (state.exists() and database.exists() and state.samefile(database)):
        raise ValueError("Базам платежей и Telegram нужны отдельные файлы")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)

    if rehearsal:
        provider = None  # Billing constructs LocalLifePay on the rehearsal database.
        account = "local-simulator"
    else:
        from lifepay import LifePay
        account = os.environ["ZVENFIT_LIFEPAY_LOGIN"].strip()
        provider = LifePay(account, os.environ["ZVENFIT_LIFEPAY_API_KEY"].strip())
    restore_hold = os.path.lexists(directory / ".restore-hold")
    approval = None if restore_hold else config.approved_issue
    if existing:
        verify_existing_pair(database, state, mode, config.staff.trainer, account, api.bot_id)
    billing = Billing(database, config.ttl, provider=provider, staff=config.staff,
                      transaction_history=config.transaction_history, rehearsal=rehearsal,
                      issuance_paused=config.issuance_paused or restore_hold,
                      approved_issue=approval, invoice=config.invoice)
    if not existing:
        instance = bind_accounts(database, account, api.bot_id)
        bind_transport(state, instance)
    stop = Event()
    telegram_heartbeat = directory / ".telegram-heartbeat"
    billing_heartbeat = directory / ".billing-heartbeat"
    telegram_heartbeat.unlink(missing_ok=True)
    billing_heartbeat.unlink(missing_ok=True)
    worker = Thread(target=poll_bills, args=(billing, stop, billing_heartbeat), name="lifepay-poll", daemon=True)
    worker.start()
    try:
        run_polling(Chat(billing), api, state, on_poll=telegram_heartbeat.touch)
    finally:
        stop.set()
        worker.join()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "rehearse", "run"))
    parser.add_argument("--config", type=Path, help="Файл настроек для запуска или локальной проверки")
    parser.add_argument("--rehearsal", action="store_true", help="Проверить учебные настройки вместо рабочих")
    args = parser.parse_args(argv)
    if args.rehearsal and (args.action != "check" or args.config is None):
        parser.error("--rehearsal используется с check --config")
    try:
        if args.action != "check" and args.config is None:
            raise ValueError("Укажите файл настроек через --config")
        config = (Config.read(args.config, allow_unassigned=args.action == "rehearse" or args.rehearsal)
                  if args.config is not None else None)
        if args.action == "check":
            if config and not args.rehearsal:
                config.require_invoice()
            # Import both adapters to check the installation without reading credentials.
            from lifepay import LifePay
            from telegram_bot import TelegramAPI
            print("Настройки и адаптеры проверены." if config else "Адаптеры Telegram и LIFE PAY проверены локально.")
            return 0
        from telegram_bot import TelegramAPIError
        os.umask(0o077)
        def stop_pilot(signum, frame):
            raise KeyboardInterrupt
        signal.signal(signal.SIGTERM, stop_pilot)
        try:
            rehearsal = args.action == "rehearse"
            bot_key = bot_token(rehearsal)
            if rehearsal and not bot_key and sys.stdin.isatty():
                bot_key = getpass("Токен бота из Strongbox (ввод скрыт): ").strip()
            start(config, bot_key, rehearsal=rehearsal)
        except TelegramAPIError as exc:
            print(f"Telegram отклонил запрос (код {exc.code}). Проверьте токен и режим получения событий.", file=sys.stderr)
            return 1
    except (ValueError, OSError, sqlite3.Error) as exc:
        print(f"Запуск: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
