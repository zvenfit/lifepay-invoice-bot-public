"""Offline acceptance of the pilot entry point and upgrading a legacy local demo."""
from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import replace
from io import StringIO
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from billing import AMOUNTS, DESCRIPTION, ApprovedIssue, Billing, Denied
from database import connection, initialize
from pilot import Config, bind_accounts, bind_transport, bot_token, main, start
from staff import Staff


class RuntimeAcceptance(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        locks = patch("pilot.bot_lock_directory", return_value=self.root / "locks")
        locks.start()
        self.addCleanup(locks.stop)
        self.path = self.root / "billing.sqlite3"
        self.file = self.root / "config.json"
        self.settings = dict(trainer_id=66001, owner_id=66002, manager_id=66003, data_dir="runtime",
                             invoice={"prices_rubles": AMOUNTS, "description": DESCRIPTION})
        self.file.write_text(json.dumps(self.settings))

    def test_config_and_check_do_not_need_secrets_write_data_or_contact_network(self):
        config = Config.read(self.file)
        self.assertEqual(config.staff, Staff(66001, 66002, 66003, 66002))
        with patch.dict("os.environ", {}, clear=True), patch("socket.socket.connect", side_effect=AssertionError), redirect_stdout(StringIO()):
            self.assertEqual(main(["check"]), 0)
            self.assertEqual(main(["check", "--config", str(self.file)]), 0)
            with self.assertRaisesRegex(ValueError, "ZVENFIT_TELEGRAM_BOT_TOKEN"):
                start(config)
        self.assertFalse(config.data_dir.exists())

    def test_live_check_and_start_require_invoice_settings(self):
        without_invoice = {key: value for key, value in self.settings.items() if key != "invoice"}
        self.file.write_text(json.dumps(without_invoice))
        config = Config.read(self.file)
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as errors:
            self.assertEqual(main(["check", "--config", str(self.file)]), 1)
            self.assertIn("прайс и назначение платежа", errors.getvalue())
            self.assertEqual(main(["check", "--rehearsal", "--config", str(self.file)]), 0)
        env = {"ZVENFIT_TELEGRAM_BOT_TOKEN": "125:fixture", "ZVENFIT_LIFEPAY_LOGIN": "fixture",
               "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        with patch.dict("os.environ", env, clear=True), patch("telegram_bot.TelegramAPI") as telegram:
            with self.assertRaisesRegex(ValueError, "прайс и назначение платежа"):
                start(config)
        telegram.assert_not_called()
        self.assertFalse(config.data_dir.exists())

    def test_start_constructs_pilot_with_real_roles_and_restores_its_state(self):
        from telegram_bot import TelegramBot

        config = Config.read(self.file)
        env = {"ZVENFIT_TELEGRAM_BOT_TOKEN":"125:fixture", "ZVENFIT_LIFEPAY_LOGIN":"fixture",
               "ZVENFIT_LIFEPAY_API_KEY":"fixture"}
        seen = []
        def inspect(chat, api, state, *, on_poll):
            TelegramBot(chat, api, state)
            self.assertFalse(chat.b.is_demo)
            self.assertEqual(chat.b.staff, config.staff)
            self.assertEqual(state, config.data_dir / "telegram.sqlite3")
            self.assertEqual(api.bot_id, "125")
            if not chat.b.issuance_paused:
                seen.append(chat.b.draft(config.staff.trainer, request_key="fixture-retry"))
        with patch.dict("os.environ", env, clear=True), patch("socket.socket.connect", side_effect=AssertionError), \
                patch("telegram_bot.run_polling", side_effect=inspect):
            start(replace(config, issuance_paused=True))
            start(config)
            start(config)
        self.assertEqual(seen, [1,1])

    def test_rehearsal_is_separate_from_live_and_from_browser_demo(self):
        config = Config.read(self.file)
        with patch.dict("os.environ", {}, clear=True):
            with self.assertRaisesRegex(ValueError, "ZVENFIT_TELEGRAM_BOT_TOKEN"):
                start(config, rehearsal=True)
        self.assertFalse(config.data_dir.exists())
        rehearsal = Billing(self.path, staff=config.staff, rehearsal=True)
        for mode in ("pilot", "demo"):
            with self.assertRaises(ValueError):
                initialize(self.path, config.staff.trainer, mode=mode)
        with self.assertRaises(ValueError):
            Billing(self.root/"wrong.sqlite3", staff=config.staff, provider=object(), rehearsal=True)
        live = Billing(self.root/"live.sqlite3", staff=config.staff, provider=object())
        with self.assertRaises(Denied):
            live.simulate_payment(config.staff.admin, 1, "LP-000001")
        with self.assertRaises(Denied):
            rehearsal.simulate_payment(config.staff.trainer, 1, "LP-000001")

    def test_approved_issue_configuration_only_with_issuance_paused(self):
        approval = {"reference":"approval-example", "issuer_id":66001, "amount_rubles":875}
        self.file.write_text(json.dumps(dict(self.settings, issuance_paused=True, approved_issue=approval)))
        self.assertEqual(Config.read(self.file).approved_issue, ApprovedIssue(**approval))
        custom = {**self.settings, "invoice": {"prices_rubles": [12345], "description": "Учебное назначение"},
                  "trainer_name": "Учебная роль", "trainer_report_name": "учебной роли", "issuance_paused": True}
        with self.assertRaisesRegex(ValueError, "одну из сумм бота"):
            Config.parse({**custom, "approved_issue": approval}, self.root)
        parsed = Config.parse({**custom, "approved_issue": {**approval, "amount_rubles": 12345}}, self.root)
        self.assertEqual(parsed.approved_issue.amount, 1234500)
        self.assertEqual(parsed.staff.trainer_name, "Учебная роль")
        for expiry in ("2026-12-01T18:00:00+03:00", "2026-12-01T15:00:00Z"):
            scoped = {**approval, "expires_at": expiry}
            self.file.write_text(json.dumps(dict(self.settings, issuance_paused=True, approved_issue=scoped)))
            parsed = Config.read(self.file).approved_issue
            self.assertEqual(parsed.expires_at, expiry)
            self.assertEqual(parsed.deadline, 1796137200)
        for settings in (
            dict(issuance_paused=False, approved_issue=approval),
            dict(issuance_paused=True, approved_issue={**approval, "issuer_id":True}),
            dict(issuance_paused=True, approved_issue={**approval, "amount_rubles":875.0}),
            dict(issuance_paused=True, approved_issue={**approval, "amount_rubles":11000}),
            dict(issuance_paused=True, approved_issue={**approval, "reference":"old approval"}),
            dict(issuance_paused=True, approved_issue=[approval]),
            *(dict(issuance_paused=True, approved_issue={**approval, "expires_at": bad_deadline})
              for bad_deadline in (None, 1796137200, "2026-12-01T18:00:00", "2026-02-30T18:00:00+03:00",
                                   "2026-12-01T18:00:00+03:99")),
        ):
            with self.subTest(settings=settings):
                self.file.write_text(json.dumps(dict(self.settings, **settings)))
                with self.assertRaises(ValueError):
                    Config.read(self.file)

    def test_approved_issue_refuses_missing_or_empty_database_files_before_initializing(self):
        config = Config.read(self.file)
        approval = ApprovedIssue("approval-example", config.staff.trainer, 875)
        env = {"ZVENFIT_LIFEPAY_LOGIN": "fixture", "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        for label, files in (
            ("missing-catalog", None),
            ("empty-catalog", {}),
            ("only-billing", {"billing.sqlite3": b"existing"}),
            ("only-telegram", {"telegram.sqlite3": b"existing"}),
            ("empty-files", {"billing.sqlite3": b"", "telegram.sqlite3": b""}),
        ):
            with self.subTest(label=label):
                directory = self.root / label
                if files is not None:
                    directory.mkdir()
                    for name, content in files.items():
                        (directory / name).write_bytes(content)
                scoped = replace(config, data_dir=directory, issuance_paused=True, approved_issue=approval)
                with patch.dict("os.environ", env, clear=True), \
                        patch("socket.socket.connect", side_effect=AssertionError), \
                        patch("pilot.Billing") as billing, patch("telegram_bot.run_polling") as polling:
                    with self.assertRaisesRegex(ValueError, "одноразовой выдачи нужны обе существующие базы"):
                        start(scoped, "125:fixture")
                billing.assert_not_called()
                polling.assert_not_called()
                self.assertEqual({path.name: path.read_bytes() for path in directory.glob("*.sqlite3")}, files or {})

    def test_approved_issue_can_start_after_initialization_with_issuance_paused(self):
        from telegram_bot import TelegramBot

        config = replace(Config.read(self.file), issuance_paused=True)
        approval = ApprovedIssue("approval-example", config.staff.trainer, 875)
        env = {"ZVENFIT_LIFEPAY_LOGIN": "fixture", "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        approvals = []

        def inspect(chat, api, state, *, on_poll):
            TelegramBot(chat, api, state)
            approvals.append(chat.b.approved_issue)

        scoped = replace(config, approved_issue=approval)
        with patch.dict("os.environ", env, clear=True), patch("telegram_bot.run_polling") as polling:
            # The first startup reached transport binding but never initialized TelegramBot.
            start(config, "125:fixture")
            polling.reset_mock()
            with self.assertRaisesRegex(ValueError, "инициализированная рабочая пара баз"):
                start(scoped, "125:fixture")
            polling.assert_not_called()

        with patch.dict("os.environ", env, clear=True), patch("socket.socket.connect", side_effect=AssertionError), \
                patch("telegram_bot.run_polling", side_effect=inspect):
            config = replace(config, data_dir=self.root / "fully-initialized")
            scoped = replace(config, approved_issue=approval)
            start(config, "125:fixture")
            start(scoped, "125:fixture")
            with self.assertRaisesRegex(ValueError, "инициализированная рабочая пара баз"):
                start(scoped, "126:fixture")
            with connection(config.data_dir / "telegram.sqlite3", write=True) as state:
                state.execute("UPDATE pilot_state_binding SET instance='other-instance'")
            with self.assertRaisesRegex(ValueError, "инициализированная рабочая пара баз"):
                start(scoped, "125:fixture")
        self.assertEqual(approvals, [None, approval])

    def test_existing_pilot_refuses_lost_permissions_or_telegram_history(self):
        from telegram_bot import TelegramBot

        config = Config.read(self.file)
        env = {"ZVENFIT_LIFEPAY_LOGIN": "fixture", "ZVENFIT_LIFEPAY_API_KEY": "fixture"}

        def initialize_pair(chat, api, state, *, on_poll):
            TelegramBot(chat, api, state)
            chat.b.set_issuer(config.staff.owner, config.staff.trainer, False)

        for name, file, statement in (
            ("permissions", "billing.sqlite3", "DELETE FROM issuers"),
            ("deduplication", "telegram.sqlite3", "DROP TABLE telegram_updates"),
        ):
            with self.subTest(name=name), patch.dict("os.environ", env, clear=True):
                current = replace(config, data_dir=self.root / name)
                with patch("telegram_bot.run_polling", side_effect=initialize_pair):
                    start(replace(current, issuance_paused=True), "125:fixture")
                with connection(current.data_dir / file, write=True) as db:
                    db.execute(statement)
                with patch("telegram_bot.run_polling") as polling, patch("pilot.Billing") as billing:
                    with self.assertRaisesRegex(ValueError, "инициализированная рабочая пара баз"):
                        start(current, "125:fixture")
                polling.assert_not_called()
                billing.assert_not_called()

    def test_pilot_does_not_create_history_in_empty_data_dir_when_issuance_is_open(self):
        config = Config.read(self.file)
        env = {"ZVENFIT_LIFEPAY_LOGIN": "fixture", "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        with patch.dict("os.environ", env, clear=True), patch("telegram_bot.run_polling") as polling:
            with self.assertRaisesRegex(ValueError, "Первый рабочий запуск требует паузы"):
                start(config, "125:fixture")
        polling.assert_not_called()
        self.assertFalse(list(config.data_dir.glob("*.sqlite3")))

    def test_approved_issue_refuses_sqlite_files_without_previous_initialization(self):
        config = Config.read(self.file)
        config.data_dir.mkdir()
        for name in ("billing.sqlite3", "telegram.sqlite3"):
            with connection(config.data_dir / name) as db:
                db.execute("VACUUM")
        approval = ApprovedIssue("approval-example", config.staff.trainer, 875)
        env = {"ZVENFIT_LIFEPAY_LOGIN": "fixture", "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        with patch.dict("os.environ", env, clear=True), patch("pilot.Billing") as billing:
            with self.assertRaisesRegex(ValueError, "инициализированная рабочая пара баз"):
                start(replace(config, issuance_paused=True, approved_issue=approval), "125:fixture")
        billing.assert_not_called()

    def test_first_start_returns_only_senders_own_id_until_roles_are_configured(self):
        self.file.write_text(json.dumps(dict(self.settings, trainer_id=None, owner_id=None, manager_id=None)))
        def event(number, text="/start", chat_type="private", chat_id=8123):
            return {"update_id": number, "message": {"text": text, "chat": {"id": chat_id, "type": chat_type},
                    "from": {"id": 8123, "is_bot": False}}}
        updates = [event(1), event(2, chat_type="group"), event(3, chat_id=9000), event(4, "/report")]
        sent = []
        def transport(method, params):
            if method == "sendMessage":
                sent.append(params)
                return {"message_id": 1}
            self.assertEqual(method, "getUpdates")
            if "offset" in params:
                self.assertEqual(params["offset"], 5)
                raise KeyboardInterrupt
            return updates
        with patch.dict("os.environ", {"ZVENFIT_TELEGRAM_BOT_TOKEN": "125:fixture"}, clear=True), \
                patch("telegram_bot.TelegramAPI.call", side_effect=transport), patch("pilot.Billing") as billing, \
                patch("pilot.signal.signal"), patch("pilot.os.umask"), redirect_stdout(StringIO()):
            self.assertEqual(main(["rehearse", "--config", str(self.file)]), 0)
            billing.assert_not_called()
        self.assertEqual(len(sent), 1)
        self.assertEqual(sent[0]["chat_id"], 8123)
        self.assertEqual(sent[0]["reply_markup"]["inline_keyboard"],
                         [[{"text": "Скопировать Telegram ID", "copy_text": {"text": "8123"}}]])
        self.assertFalse(list((self.root / "runtime").rglob("*.sqlite3")))
        with self.assertRaises(ValueError):
            Config.read(self.file)

    def test_partially_configured_roles_allow_only_onboarding(self):
        values = dict(self.settings, trainer_id=None)
        self.file.write_text(json.dumps(values))
        self.assertIsNone(Config.read(self.file, allow_unassigned=True).staff)
        with self.assertRaises(ValueError):
            Config.read(self.file)
        for invalid in ({"owner_id": True}, {"manager_id": values["owner_id"]}):
            self.file.write_text(json.dumps(dict(values, **invalid)))
            with self.assertRaises(ValueError):
                Config.read(self.file, allow_unassigned=True)

    def test_single_bot_cannot_poll_in_both_modes_and_histories_stay_separate(self):
        config = Config.read(self.file)
        env = {"ZVENFIT_TELEGRAM_BOT_TOKEN": "125:fixture", "ZVENFIT_LIFEPAY_LOGIN": "fixture",
               "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        def inspect(chat, api, state, *, on_poll):
            self.assertEqual(api.bot_id, "125")
            if chat.b.rehearsal:
                self.assertEqual(state.parent, config.data_dir / "rehearsal")
                chat.b.draft(config.staff.trainer, request_key="example")
                with self.assertRaisesRegex(ValueError, "уже запущен"):
                    start(config)
                with self.assertRaisesRegex(ValueError, "уже запущен"):
                    start(replace(config, data_dir=self.root / "different"))
                self.assertFalse((config.data_dir / "billing.sqlite3").exists())
            else:
                self.assertEqual(state.parent, config.data_dir)
                with connection(chat.b.path) as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM orders").fetchone()[0], 0)
        with patch.dict("os.environ", env, clear=True), patch("socket.socket.connect", side_effect=AssertionError), \
                patch("telegram_bot.run_polling", side_effect=inspect):
            start(config, rehearsal=True)
            start(replace(config, issuance_paused=True))

    def test_demo_token_is_a_rehearsal_only_fallback(self):
        with patch.dict("os.environ", {"ZVENFIT_TELEGRAM_DEMO_TOKEN": "321:legacy"}, clear=True):
            self.assertEqual(bot_token(True), "321:legacy")
            self.assertEqual(bot_token(False), "")
            with patch.dict("os.environ", {"ZVENFIT_TELEGRAM_BOT_TOKEN": "123:canonical"}):
                self.assertEqual(bot_token(True), "123:canonical")

    def test_reject_invalid_configuration(self):
        for extra in ({"manager_id":66001}, {"trainer_id":True}, {"ttl_minutes":0},
                      {"admin_id":0}, {"admin_id":66001}, {"unexpected":"synthetic"}):
            with self.subTest(fields=list(extra)):
                self.file.write_text(json.dumps(dict(self.settings, **extra)))
                with redirect_stderr(StringIO()):
                    self.assertEqual(main(["check","--config",str(self.file)]), 1)

    def test_database_environment_and_identity_binding(self):
        initialize(self.path, 66001, mode="pilot")
        with self.assertRaises(ValueError):
            Billing(self.path)
        with self.assertRaises(ValueError):
            initialize(self.path, 66009, mode="pilot")
        bind_accounts(self.path, "fixture-login", "123")
        bind_accounts(self.path, "fixture-login", "123")
        for login,bot in (("fixture-login","124"),("second-fixture","123")):
            with self.assertRaises(ValueError):
                bind_accounts(self.path,login,bot)
        with connection(self.path) as db:
            tables = {r["name"] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertNotIn("sim_bills", tables)

    def test_transport_state_belongs_to_one_billing_history(self):
        initialize(self.path, 66001, mode="pilot")
        first = bind_accounts(self.path, "fixture", "30")
        state = self.root / "telegram.sqlite3"
        bind_transport(state, first)
        bind_transport(state, first)
        other = self.root / "new.sqlite3"
        initialize(other, 66001, mode="pilot")
        second = bind_accounts(other, "fixture", "30")
        self.assertNotEqual(first, second)
        with self.assertRaises(ValueError):
            bind_transport(state, second)

    def test_legacy_demo_data_and_issuer_revocation_survive_upgrade(self):
        # Old schema already used by the owner's local demo.
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript("""
                CREATE TABLE orders(id INTEGER PRIMARY KEY,trainer INTEGER,amount INTEGER,note TEXT);
                CREATE TABLE attempts(id INTEGER PRIMARY KEY,order_id INTEGER,active INTEGER,number TEXT,
                    url TEXT,state TEXT,code INTEGER,paid_at INTEGER,next_poll REAL,delay REAL,
                    expires REAL,receipt TEXT,delivery TEXT);
                CREATE TABLE sim_bills(number TEXT PRIMARY KEY);
                CREATE TABLE sim_settings(singleton INTEGER PRIMARY KEY, fault TEXT);
                CREATE TABLE issuers(user_id INTEGER PRIMARY KEY,enabled INTEGER);
                INSERT INTO orders VALUES(1,101,34000,'');
                INSERT INTO attempts(id,order_id,active,number,state,paid_at) VALUES(1,1,1,'LP-01','paid',1794900000);
                INSERT INTO issuers VALUES(101,0);
            """)
        with self.assertRaises(ValueError):
            initialize(self.path, 66001, mode="pilot")
        demo = Billing(self.path)
        self.assertEqual(demo.report("2026-11"), "Ноябрь 2026 · Оплачено по ссылкам тренера — 340 ₽")
        self.assertFalse(demo.issuer_status(101))
        demo = Billing(self.path)
        with connection(self.path) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM attempts").fetchone()[0], 1)
            self.assertIsNone(db.execute("SELECT created_at FROM attempts").fetchone()[0])
