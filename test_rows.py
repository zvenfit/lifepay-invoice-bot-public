"""Production row runtime, offline. The same scenarios also run against local YDB."""
from contextlib import contextmanager
from types import SimpleNamespace
from cloud_state import StateUnavailable, StateBusy
from threading import RLock
import time
import unittest
from unittest.mock import patch

import test_cloud as old
from test_telegram import OWNER, TRAINER, MANAGER, OTHER
from invoice_store import UnitOfWork
from invoice_runtime import run_event


class MemoryRows:
    def __init__(self):
        self.rows = {}
        self.legacy = None
        self.lock = RLock()

    def create_schema(self, deadline):
        pass

    def retryable(self, error):
        return isinstance(error, (ConnectionError, TimeoutError))

    def transact(self, fn, deadline):
        with self.lock:
            unit = UnitOfWork(lambda keys: {k: self.rows[k] for k in keys if k in self.rows},
                              lambda table, part, low, high, limit: sorted(
                                  (k, v) for k, v in self.rows.items()
                                  if k[:2] == (table, part) and low <= k[2] < high)[:limit])
            unit.read_legacy = lambda: self.legacy
            unit.empty = lambda: not self.rows
            result = fn(unit)
            if unit.legacy:
                self.legacy = SimpleNamespace(snapshot=unit.legacy["$archive"], leased_until=unit.legacy["$until"],
                                              holder=unit.legacy["$owner"])
            for k, value in unit.changes.items():
                if value is None:
                    self.rows.pop(k, None)
                else:
                    self.rows[k] = value
            return result


class RowTests(unittest.TestCase):
    telegram = old.CloudTest.telegram
    make_store = staticmethod(MemoryRows)

    def setUp(self):
        old.CloudTest.setUp(self)
        self.now = int(time.time())
        self.store = self.make_store()
        self.version = "a" * 32
        self.invoke({"operation": "initialize"})

    def invoke(self, event, version=None):
        return run_event(event, self.store, self.settings.copy(), self.api, self.provider, self.login,
                         version or self.version, clock=lambda: self.now)

    @contextmanager
    def interrupt_result(self, after_call, *, committed):
        """Fail the first transaction after an external call, before or after commit."""
        transact = self.store.transact
        failed = False

        def interrupt(fn, deadline):
            nonlocal failed
            if not failed and after_call():
                failed = True
                if committed:
                    transact(fn, deadline)
                raise TimeoutError("lost YDB response")
            return transact(fn, deadline)

        with patch.object(self.store, "transact", side_effect=interrupt):
            yield
        self.assertTrue(failed)

    def test_owner_report_never_opens_sqlite(self):
        with patch("sqlite3.connect", side_effect=AssertionError("SQLite on a cloud event")):
            self.invoke(self.telegram(OWNER))
            report = self.telegram(OWNER, label="Отчёт за месяц")
            self.invoke(report)
            self.invoke(report)
        self.assertIn("0 ₽", self.api.last(OWNER)["text"])
        self.assertEqual([m for m, _ in self.api.history].count("editMessageText"), 1)

    def switch(self, version, expected):
        health = self.invoke({"operation": "health"}, version)
        self.invoke({"operation": "activate", "previous": expected, "generation": health["generation"]}, version)
        self.version = version

    def confirmation(self):
        self.settings["issuance_paused"] = False
        self.switch("b" * 32, self.version)
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(TRAINER, label=label))
        return self.telegram(TRAINER, label="Получить ссылку")

    def test_issue_after_restart_and_lost_response(self):
        event = self.confirmation()
        second = self.telegram(TRAINER, label="Получить ссылку")
        self.invoke(event)
        self.assertIn("Ссылка для клиента", self.api.last(TRAINER)["text"])
        self.invoke(event)
        self.invoke(second)
        self.assertEqual(len(self.provider.creations), 1)
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(TRAINER, label=label))
        event = self.telegram(TRAINER, label="Получить ссылку")
        with patch.object(self.provider, "create", side_effect=TimeoutError) as create:
            self.invoke(event)
            self.invoke(event)
            create.assert_called_once()
        self.assertIn("Нужна сверка", self.api.last(TRAINER)["text"])
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("Итог неполный", self.api.last(OWNER)["text"])

    def test_known_bill_survives_timeout_before_or_after_result_commit(self):
        for committed in (False, True):
            with self.subTest(committed=committed):
                self.now += 70
                event = self.confirmation()
                before = len(self.provider.creations)
                with self.interrupt_result(lambda: len(self.provider.creations) > before, committed=committed):
                    self.invoke(event)
                self.now += 70
                self.invoke(event)
                number = str(before + 1)
                self.assertEqual(len(self.provider.creations), before + 1)
                self.assertIn(self.provider.link(number), self.api.last(TRAINER)["text"])
                self.provider.paid.add(number)
                with patch.object(self.provider, "status", wraps=self.provider.status) as status:
                    self.invoke(self.telegram(TRAINER, label="Обновить статус"))
                    status.assert_called_once_with(number)
                self.assertIn("Оплачено", self.api.last(TRAINER)["text"])

    def test_slow_provider_does_not_lock_report_or_start_second_poll(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        self.invoke(self.confirmation())
        self.invoke(self.telegram(OWNER))
        self.now += 60
        entered, resume = Event(), Event()
        timer = {"messages": [{}]}
        def status(number):
            entered.set()
            self.assertTrue(resume.wait(10))
            return {"number": number, "status": 10}
        with patch.object(self.provider, "status", side_effect=status) as call, ThreadPoolExecutor(1) as pool:
            result = pool.submit(self.invoke, timer)
            try:
                self.assertTrue(entered.wait(3))
                self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
                self.assertIn("0 ₽", self.api.last(OWNER)["text"])
                self.invoke(self.telegram(TRAINER, label="Обновить статус"))
                self.invoke(timer)
                call.assert_called_once()
            finally:
                resume.set()
            result.result()
        self.invoke(self.telegram(OWNER, label="Обновить"))
        self.assertIn("875 ₽", self.api.last(OWNER)["text"])

    def test_refresh_obeys_interval(self):
        with patch.object(self.provider, "create", return_value={"code": 0, "data": {
                "number": "1", "paymentUrlWeb": self.provider.link(1), "interval": 30}}):
            self.invoke(self.confirmation())
        self.provider.paid.add("1")
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.invoke(self.telegram(TRAINER, label="Обновить статус"))
            status.assert_not_called()
            self.now += 60
            self.invoke(self.telegram(TRAINER, label="Обновить статус"))
            status.assert_called_once_with("1")
        self.assertNotIn("Ссылка для клиента", self.api.last(TRAINER)["text"])

    def test_controlled_migration_and_rollback(self):
        case = old.CloudTest()
        case.setUp()
        case.now = self.now
        confirm = case.invoice_confirmation()
        case.invoke(confirm)
        case.provider.paid.add("1")
        case.now += 60
        case.invoke({"messages": [{"event_metadata": {"event_type": old.TIMER}}]})
        case.settings["issuance_paused"] = True
        case.invoke(case.telegram(OWNER))
        case.invoke(case.telegram(OWNER, label="Счета на сверку"))
        paid = next(b["text"] for r in case.api.last(OWNER)["reply_markup"]["inline_keyboard"]
                    for b in r if "Счёт №1" in b["text"])
        case.invoke(case.telegram(OWNER, label=paid))
        case.invoke(case.telegram(OWNER, label="Чек сверен"))
        case.invoke(case.telegram(OWNER))
        case.invoke(case.telegram(OWNER, label="Кто может выставлять ссылки"))
        disable = next(b["text"] for r in case.api.last(OWNER)["reply_markup"]["inline_keyboard"]
                       for b in r if "Отключить" in b["text"])
        case.invoke(case.telegram(OWNER, label=disable))
        self.store = self.make_store()
        self.store.create_schema(time.monotonic() + 35)
        def seed(db):
            db.legacy = {"$archive": case.state.data, "$until": 0, "$owner": ""}
        self.store.transact(seed, time.monotonic() + 35)
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "initialize"})
        with patch.object(self, "login", "another-account"), self.assertRaises(ValueError):
            self.invoke({"operation": "prepare"})
        self.invoke({"operation": "prepare"})
        def hold(db):
            seed(db)
            db.legacy["$until"] = self.now + 30
        self.store.transact(hold, time.monotonic() + 10)
        with self.assertRaises(StateBusy):
            self.invoke({"operation": "migrate"})
        self.now += 60
        self.invoke({"operation": "migrate"})
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "migrate"})
        legacy = self.store.transact(lambda db: db.read_legacy(), time.monotonic() + 10)
        self.assertGreater(legacy.leased_until, self.now + 120)
        self.assertEqual(legacy.snapshot, case.state.data)
        self.invoke({"operation": "rollback", "generation": self.invoke({"operation": "health"})["generation"]})
        self.assertEqual(self.store.transact(lambda db: db.read_legacy().leased_until, time.monotonic()+5), 0)
        self.invoke({"operation": "migrate"})
        self.invoke(confirm)
        self.assertEqual([m for m, _ in self.api.history], ["answerCallbackQuery"])
        self.assertFalse(self.provider.creations)
        self.update_id = 100
        self.invoke(self.telegram(TRAINER))
        self.assertNotIn("приостановлено", self.api.last(TRAINER)["text"])
        self.assertIn(f"Ваш Telegram ID — {TRAINER}", self.api.last(TRAINER)["text"])
        self.assertNotIn("Мои счета", str(self.api.last(TRAINER)))
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.assertIn("Разрешить · Менеджер", str(self.api.last(OWNER)))
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Счета на сверку"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertIn("Проверен администратором", self.api.last(OWNER)["text"])
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(OWNER)["text"])
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "rollback", "generation": self.invoke({"operation": "health"})["generation"]})

    def button(self, actor, fragment):
        return next(b["text"] for r in self.api.last(actor)["reply_markup"]["inline_keyboard"]
                    for b in r if fragment in b["text"])

    def test_owner_issuing_receives_link_after_telegram_failure(self):
        from telegram_transport import TelegramAPIError
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Владелец")))
        self.invoke(self.telegram(OWNER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(OWNER, label=label))
        confirm = self.telegram(OWNER, label="Получить ссылку")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(confirm)
        self.assertIn(self.provider.link(1), self.api.last(OWNER)["text"])
        self.invoke(confirm)
        self.assertIn(self.provider.link(1), self.api.last(OWNER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_revoked_additional_trainer_returns_to_initial_screen_on_pause(self):
        self.invoke(self.telegram(OTHER))
        initial = self.api.last(OTHER)
        self.assertIn(f"Ваш Telegram ID — {OTHER}", initial["text"])
        self.assertEqual(initial["reply_markup"]["inline_keyboard"],
                         [[{"text": "Скопировать Telegram ID", "copy_text": {"text": str(OTHER)}}]])
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.invoke(self.telegram(OWNER, label="Разрешить по Telegram ID"))
        self.invoke(self.telegram(OWNER, text=str(OTHER)))
        self.invoke(self.telegram(OTHER))
        orders = self.telegram(OTHER, label="Мои счета")
        self.invoke(self.telegram(OTHER, label="Мои счета"))
        menu = self.telegram(OTHER, label="В меню")
        self.invoke(self.telegram(OWNER, label=f"Отключить · ID {OTHER}"))
        self.assertNotIn(f"ID {OTHER}", str(self.api.last(OWNER)["reply_markup"]))
        for event in (menu, orders, self.telegram(OTHER)):
            self.invoke(event)
            self.assertEqual(self.api.last(OTHER)["text"], initial["text"])
            self.assertEqual(self.api.last(OTHER)["reply_markup"], initial["reply_markup"])
        self.invoke(self.telegram(OWNER, label="Разрешить по Telegram ID"))
        self.invoke(self.telegram(OWNER, text=str(OTHER)))
        self.assertIn(f"Отключить · ID {OTHER}", str(self.api.last(OWNER)["reply_markup"]))

    def test_revocation_and_pause_invalidate_confirmation(self):
        event = self.confirmation()
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Отключить")))
        self.invoke(event)
        self.assertNotIn("Ссылка для клиента", self.api.last(TRAINER)["text"])
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Разрешить · Менеджер")))
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
        event = self.telegram(TRAINER, label="Получить ссылку")
        self.settings["issuance_paused"] = True
        self.switch("c"*32, self.version)
        self.invoke(event)
        with self.assertRaises(StateUnavailable):
            self.invoke(self.telegram(TRAINER), version="b"*32)
        self.assertFalse(self.provider.creations)

    def test_revoked_trainer_cannot_read_or_refresh_until_granted_again(self):
        from datetime import datetime, timezone
        self.now = int(datetime(2030, 11, 12, 12, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        refresh = self.telegram(TRAINER, label="Обновить статус")
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Мои счета"))
        detail = self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1"))
        months = self.telegram(TRAINER, label="Все месяцы ▾")
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Отключить")))
        self.now += 60
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            for event in (refresh, detail, months, self.telegram(TRAINER)):
                self.invoke(event)
                reply = self.api.last(TRAINER)
                self.assertIn(f"Ваш Telegram ID — {TRAINER}", reply["text"])
                self.assertNotIn("875 ₽", reply["text"])
                self.assertNotIn(self.provider.link(1), str(reply))
                self.assertEqual(reply["reply_markup"]["inline_keyboard"],
                                 [[{"text": "Скопировать Telegram ID", "copy_text": {"text": str(TRAINER)}}]])
            status.assert_not_called()
        self.provider.paid.add("1")
        self.invoke({"messages": [{}]})
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Разрешить · Менеджер")))
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Мои счета"))
        self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
        self.assertIn("Оплачено", self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_revocation_after_click_commit_hides_first_edit(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        transact = self.store.transact

        def revoke_after_commit(fn, deadline):
            nonlocal revoke
            result = transact(fn, deadline)
            if revoke:
                event, revoke = revoke, None
                self.invoke(event)
            return result

        for path in (("Мои счета",), ("Мои счета", "В меню"),
                     ("Мои счета", "Все месяцы ▾"), ("Мои счета", "Все месяцы ▾", "Изменить год"),
                     ("Новый счёт", "875 ₽")):
            self.invoke(self.telegram(TRAINER))
            for label in path[:-1]:
                self.invoke(self.telegram(TRAINER, label=label))
            click = self.telegram(TRAINER, label=path[-1])
            revoke = self.telegram(OWNER, label=self.button(OWNER, "Отключить · Менеджер"))
            start = len(self.api.history)
            with patch.object(self.store, "transact", new=revoke_after_commit):
                self.invoke(click)
            with self.subTest(path=path):
                replies = [(method, p) for method, p in self.api.history[start:] if p.get("chat_id") == TRAINER]
                self.assertEqual([method for method, _ in replies], ["editMessageText"])
                reply = replies[0][1]
                self.assertIn(f"Ваш Telegram ID — {TRAINER}", reply["text"])
                self.assertNotIn("875 ₽", str(reply))
                self.assertEqual(reply["reply_markup"]["inline_keyboard"],
                                 [[{"text": "Скопировать Telegram ID", "copy_text": {"text": str(TRAINER)}}]])
            self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Разрешить · Менеджер")))
        self.assertEqual(len(self.provider.creations), 1)

    def test_revocation_during_issue_keeps_result_private_and_recoverable(self):
        event = self.confirmation()
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        revoke = self.telegram(OWNER, label=self.button(OWNER, "Отключить · Менеджер"))
        create = self.provider.create

        def finish_after_revocation(body, claim):
            self.invoke(revoke)
            return create(body, claim)

        with patch.object(self.provider, "create", side_effect=finish_after_revocation):
            self.invoke(event)
            self.invoke(event)
        self.assertIn(f"Ваш Telegram ID — {TRAINER}", self.api.last(TRAINER)["text"])
        self.assertNotIn(self.provider.link(1), str(self.api.history))
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Счета на сверку"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertIn("Номер LIFE PAY: 1", self.api.last(OWNER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_paid_manual_receipt_and_manager_report(self):
        self.invoke(self.confirmation())
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{}]})
        self.settings["issuance_paused"] = True
        self.switch("c"*32, self.version)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Счета на сверку"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertIn("Требует сверки", self.api.last(OWNER)["text"])
        stale = self.telegram(OWNER, label="Ошибка в чеке")
        self.invoke(self.telegram(OWNER, label="Чек сверен"))
        self.assertIn("Проверен администратором", self.api.last(OWNER)["text"])
        self.invoke(stale)
        self.assertIn("не выполнено", self.api.last(OWNER)["text"])
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(MANAGER)["text"])

    def test_delayed_report_rechecks_the_original_moscow_month(self):
        from datetime import datetime, timezone
        from telegram_transport import TelegramAPIError
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        self.invoke(self.telegram(MANAGER))
        report = self.telegram(MANAGER, label="Отчёт за месяц")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(report)
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{}]})
        self.now += 120
        self.invoke(report)
        self.assertIn("Ноябрь 2030 · Оплачено по ссылкам тренера — 875 ₽", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("Декабрь 2030 · Оплачено по ссылкам тренера — 0 ₽", self.api.last(OWNER)["text"])

    def test_timer_records_failure_and_waits_for_backoff(self):
        self.invoke(self.confirmation())
        self.now += 60
        with patch.object(self.provider, "status", side_effect=TimeoutError) as status:
            with self.assertRaises(StateUnavailable), self.assertLogs(level="WARNING"):
                self.invoke({"messages": [{}]})
            self.invoke({"messages": [{}]})
            status.assert_called_once()
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
        self.assertIn("Нужна сверка", self.api.last(TRAINER)["text"])

    def test_health_rechecks_one_time_expiry_after_commit(self):
        from datetime import datetime, timezone
        end = self.now + 1
        self.settings["approved_issue"] = dict(reference="boundary", issuer_id=TRAINER, amount_rubles=875,
            expires_at=datetime.fromtimestamp(end, timezone.utc).isoformat())
        transact = self.store.transact

        def finish_at_expiry(fn, deadline):
            result = transact(fn, deadline)
            self.now = end
            return result

        with patch.object(self.store, "transact", side_effect=finish_at_expiry), \
                self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, "b"*32)
        self.assertEqual(self.now, end)
        self.assertFalse(self.provider.creations)
        self.assertFalse(self.api.history)

    def test_expired_approval_and_replayed_activation_cannot_reopen(self):
        from datetime import datetime, timezone
        approval = dict(reference="one", issuer_id=TRAINER, amount_rubles=875,
                        expires_at=datetime.fromtimestamp(self.now+60, timezone.utc).isoformat())
        self.settings["approved_issue"] = approval
        first = self.version
        generation = self.invoke({"operation":"health"}, "b"*32)["generation"]
        self.switch("b"*32, first)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        event = self.telegram(TRAINER, label="Получить ссылку")
        self.settings.pop("approved_issue")
        self.switch(first, self.version)
        self.settings["approved_issue"] = approval
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation":"activate", "previous":first, "generation":generation}, "b"*32)
        with patch.dict(approval, expires_at=datetime.fromtimestamp(self.now+600, timezone.utc).isoformat()):
            with self.assertRaises(StateUnavailable):
                self.invoke({"operation": "health"}, "c"*32)
        self.switch("b"*32, first)
        self.now += 61
        self.invoke(event)
        self.assertFalse(self.provider.creations)

    def test_fallback_rechecks_access_before_sending(self):
        from telegram_transport import TelegramAPIError
        event = self.confirmation()
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        revoke = self.telegram(OWNER, label=self.button(OWNER, "Отключить"))
        original = self.api.call

        def fail_edit(method, params):
            if method == "editMessageText" and params["chat_id"] == TRAINER:
                self.assertIn(self.provider.link(1), params["text"])
                self.invoke(revoke)
                raise TelegramAPIError(400)
            return original(method, params)
        with patch.object(self.api, "call", side_effect=fail_edit):
            self.invoke(event)
        self.assertNotIn(self.provider.link(1), str(self.api.last(TRAINER)))
        self.assertIn(f"Ваш Telegram ID — {TRAINER}", self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_retry_after_revocation_replaces_delayed_price_prompt(self):
        from telegram_transport import TelegramAPIError
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Новый счёт"))
        prompt = self.telegram(TRAINER, label="875 ₽")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(prompt)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Кто может выставлять ссылки"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Отключить · Менеджер")))
        self.invoke(prompt)
        self.assertIn(f"Ваш Telegram ID — {TRAINER}", self.api.last(TRAINER)["text"])
        self.assertNotIn("875 ₽", str(self.api.last(TRAINER)))
        self.assertFalse(self.provider.creations)

    def test_real_handler_pinned_operations_and_no_sqlite(self):
        import json
        from io import StringIO
        from contextlib import redirect_stdout
        import cloud_function
        ctx = SimpleNamespace(function_version="pinned")
        env = {"ZVENFIT_RELEASE_REF": self.version, "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture",
               "ZVENFIT_LIFEPAY_LOGIN": self.login, "ZVENFIT_LIFEPAY_API_KEY": "fixture",
               "ZVENFIT_CLOUD_CONFIG": json.dumps(self.settings)}
        with patch.dict("os.environ", env, clear=True), patch("cloud_function.Rows", return_value=self.store), \
                patch("cloud_function.ydb_state", return_value=None), patch("cloud_function.TelegramAPI", return_value=self.api), \
                patch("cloud_function.LifePay", return_value=self.provider), redirect_stdout(StringIO()) as logs, \
                patch("sqlite3.connect", side_effect=AssertionError("SQLite on a cloud event")):
            for op in ("prepare", "migrate", "activate", "rollback", "initialize", "health"):
                with self.assertRaises(RuntimeError), self.assertLogs(level="ERROR"):
                    cloud_function.handler({"operation": op, "expected_version": "wrong"}, ctx)
            with self.assertRaises(RuntimeError), self.assertLogs(level="ERROR"):
                cloud_function.handler({**self.telegram(OWNER), "operation":"initialize", "expected_version":"pinned"}, ctx)
            status = cloud_function.handler({"operation":"health", "expected_version":"pinned"}, ctx)
            self.assertEqual(status["active"], self.version)
            self.assertEqual(status["storage"], "rows-v1")
            cloud_function.handler(self.telegram(OWNER), ctx)
            cloud_function.handler(self.telegram(OWNER, label="Отчёт за месяц"), ctx)
            cloud_function.handler({"messages": [{"event_metadata": {"event_type": old.TIMER}}]}, ctx)
        timing = json.loads(logs.getvalue().splitlines()[-1])
        self.assertEqual(timing["action"], "report")
        self.assertIn("reply_ms", timing)
        self.assertTrue(timing["ok"])
        self.assertNotIn("snapshot_bytes", timing)
        self.assertNotIn("Отчёт за месяц", logs.getvalue())

    def test_ambiguous_send_is_not_replayed_but_unwritten_request_is(self):
        from telegram_transport import TelegramAPIError, TelegramNotSent
        for error, count in ((TelegramAPIError(None), 1), (TelegramNotSent(), 2), (TelegramAPIError(429), 2)):
            event = self.telegram(OWNER)
            self.api.history.clear()
            self.api.failure = error
            with self.assertRaises(TelegramAPIError):
                self.invoke(event)
            self.invoke(event)
            self.assertEqual([m for m, _ in self.api.history].count("sendMessage"), count)

    def test_failed_send_survives_timeout_saving_the_retry_decision(self):
        from telegram_transport import TelegramAPIError, TelegramNotSent
        for error, committed, sends in ((TelegramNotSent(), False, 2), (TelegramAPIError(429), False, 2),
                                        (TelegramNotSent(), True, 2), (TelegramAPIError(None), True, 1),
                                        (TelegramAPIError(None), False, 1)):
            with self.subTest(error=type(error).__name__, code=error.code, committed=committed):
                self.now += 70
                event = self.telegram(OWNER)
                self.api.history.clear()
                self.api.failure = error
                with self.interrupt_result(lambda: self.api.history, committed=committed), \
                        self.assertRaises(TelegramAPIError) as raised:
                    self.invoke(event)
                self.assertIs(raised.exception, error)
                self.assertEqual(len(self.api.history), 1)
                self.invoke(event)
                self.invoke(event)
                self.assertEqual([m for m, _ in self.api.history], ["sendMessage"] * sends)
                self.assertIn("Отчёт за месяц", str(self.api.last(OWNER)))

    def test_inflight_report_blocks_role_change_during_cutover(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event
        self.invoke(self.telegram(MANAGER))
        report = self.telegram(MANAGER, label="Отчёт за месяц")
        entered, resume = Event(), Event()
        original = self.api.call

        def delay(method, params):
            if method == "editMessageText":
                entered.set()
                self.assertTrue(resume.wait(10))
            return original(method, params)

        with patch.object(self.api, "call", side_effect=delay), ThreadPoolExecutor(2) as pool:
            result = pool.submit(self.invoke, report)
            try:
                self.assertTrue(entered.wait(4))
                with patch.dict(self.settings, manager_id=77777777), self.assertRaises(StateBusy):
                    self.switch("b"*32, self.version)
                repeated = pool.submit(self.invoke, report)
                time.sleep(0.15)
                self.assertFalse(repeated.done())
            finally:
                resume.set()
            result.result()
            repeated.result()
        self.assertEqual([m for m, _ in self.api.history].count("editMessageText"), 1)
        self.settings["manager_id"] = 77777777
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(MANAGER, label="Обновить"))
        self.assertNotIn("Оплачено по ссылкам", self.api.last(MANAGER)["text"])

    def test_another_click_waits_for_slow_edit_within_deadline(self):
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        click = self.telegram(OWNER, label="Обновить")
        start = self.now
        self.store.transact(lambda db: db.put("control", "chat", OWNER, {"owner":"other", "until":start + 3.8}),
                            time.monotonic() + 10)
        def advance(delay):
            self.now += delay
        with patch("cloud_state.time.sleep", side_effect=advance):
            self.invoke(click)
        self.assertGreaterEqual(self.now, start + 3.8)
        self.assertEqual([m for m, _ in self.api.history].count("editMessageText"), 2)

    def test_unknown_commit_and_crash_after_post_never_repeat_creation(self):
        event = self.confirmation()
        post = self.provider.create
        def crash(*args):
            post(*args)
            raise RuntimeError("interrupted after POST")
        with patch.object(self.provider, "create", side_effect=crash):
            with self.assertRaisesRegex(RuntimeError, "interrupted after POST"):
                self.invoke(event)
        self.now += 70
        self.invoke(event)
        self.assertIn("Нужна сверка", self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(TRAINER, label=label))
        second = self.telegram(TRAINER, label="Получить ссылку")
        commit = self.store.transact
        def lose_commit(fn, deadline):
            commit(fn, deadline)
            raise TimeoutError("commit result lost")
        with patch.object(self.store, "transact", side_effect=lose_commit), self.assertRaises(TimeoutError):
            self.invoke(second)
        self.now += 70
        self.invoke(second)
        self.assertIn("Нужна сверка", self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_journal_matches_exact_payment_across_moscow_midnight(self):
        from datetime import datetime, timezone
        self.settings["transaction_history"] = True
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        self.provider.paid.add("1")
        self.now += 240
        result = dict(number="1", type="payment", status="success", amount="875.00",
                      created="2030-12-01T00:01:00+03:00")
        with patch.object(self.provider, "transactions", create=True,
                          return_value=[dict(result, number="2", created="2030-11-30T23:59:00+03:00"), result]) as read:
            self.invoke({"messages":[{}]})
            self.invoke({"messages":[{}]})
            read.assert_called_once_with("2030-11-30", 0, 10)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("Декабрь 2030 · Оплачено по ссылкам тренера — 875 ₽", self.api.last(OWNER)["text"])

    def test_simultaneous_confirmations_only_submit_once(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        first = self.confirmation()
        second = self.telegram(TRAINER, label="Получить ссылку")
        ready = Barrier(2)
        def run(event):
            ready.wait(timeout=5)
            self.invoke(event)
        with ThreadPoolExecutor(2) as pool:
            list(pool.map(run, (first, second)))
        self.assertEqual(len(self.provider.creations), 1)
        self.assertIn(self.provider.link(1), self.api.last(TRAINER)["text"])

    def test_two_equal_payments_and_manual_date(self):
        from datetime import datetime, timezone
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки", "Получить ссылку"):
            self.invoke(self.telegram(TRAINER, label=label))
        self.now += 240
        self.provider.paid.update(("1", "2"))
        self.invoke({"messages":[{}]})
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Счета на сверку"))
        for number in (1, 2):
            self.invoke(self.telegram(OWNER, label=self.button(OWNER, f"Счёт №{number}")))
            self.invoke(self.telegram(OWNER, label="Сверить дату платежа"))
            self.invoke(self.telegram(OWNER, text="875.00"))
            self.invoke(self.telegram(OWNER, text="2030-12-01 00:01:00+03:00"))
            self.assertIn("Оплата 01.12.2030", self.api.last(OWNER)["text"])
            self.invoke(self.telegram(OWNER, label="К списку счетов"))
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("1 750 ₽", self.api.last(MANAGER)["text"])
        self.assertIn("Счетов в списке: 2", self.api.last(MANAGER)["text"])
        self.assertNotIn("Итог неполный", self.api.last(MANAGER)["text"])

    def test_partial_storage_cannot_be_reinitialized(self):
        self.store.transact(lambda db: db.delete("control", "runtime", ""), time.monotonic() + 5)
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation":"initialize"})
        with self.assertRaises(StateUnavailable):
            self.invoke(self.telegram(TRAINER))
        self.assertFalse(self.api.history)

    def test_one_time_agreement_cannot_be_reused_after_restart(self):
        from datetime import datetime, timezone
        self.settings["approved_issue"] = dict(reference="single-issue", issuer_id=TRAINER, amount_rubles=875,
            expires_at=datetime.fromtimestamp(self.now+60, timezone.utc).isoformat())
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        self.assertIn(self.provider.link(1), self.api.last(TRAINER)["text"])
        self.assertNotIn("Получить ссылку", str(self.api.last(TRAINER)))
        self.assertEqual(len(self.provider.creations), 1)
        self.assertEqual(self.provider.creations[0][0]["amount"], "875.00")
        self.assertIs(self.provider.creations[0][0]["send_sms"], False)

    def test_missing_approval_index_cannot_reopen_a_used_agreement(self):
        from datetime import datetime, timezone
        approval = dict(reference="used", issuer_id=TRAINER, amount_rubles=875,
                        expires_at=datetime.fromtimestamp(self.now+600, timezone.utc).isoformat())
        self.settings["approved_issue"] = approval
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
        self.invoke(self.telegram(TRAINER))
        reopen = self.telegram(TRAINER, label="Согласованный счёт · 875 ₽")
        self.store.transact(lambda db: db.delete("refs", "approval", "used"), time.monotonic() + 10)
        with self.assertRaises(StateUnavailable):
            self.invoke(reopen)
        self.settings["approved_issue"] = None
        self.switch("a"*32, self.version)
        self.invoke({"operation": "initialize"})
        self.settings["approved_issue"] = approval
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, "b"*32)
        self.assertEqual(len(self.provider.creations), 1)

    def test_missing_counter_cannot_reuse_an_order_number(self):
        self.invoke(self.confirmation())
        self.store.transact(lambda db: db.delete("control", "counter", "order"), time.monotonic() + 10)
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation":"health"})
        self.invoke(self.telegram(TRAINER))
        fresh = self.telegram(TRAINER, label="Новый счёт")
        with self.assertRaises(StateUnavailable):
            self.invoke(fresh)
        self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
        self.assertIn(self.provider.link(1), self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_import_preserves_approval_terms_and_invalidates_old_confirmation(self):
        from base64 import b64encode
        from datetime import datetime, timezone
        approval = dict(reference="archive", issuer_id=TRAINER, amount_rubles=875,
                        expires_at=datetime.fromtimestamp(self.now+600, timezone.utc).isoformat())
        case = old.CloudTest()
        case.setUp()
        case.now = self.now
        case.invoke({"operation":"initialize"})
        case.settings["approved_issue"] = approval
        case.invoke({"operation":"health"})
        case.invoke(case.telegram(TRAINER))
        case.invoke(case.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        old_button = case.telegram(TRAINER, label="Получить ссылку")
        self.store = self.make_store()
        event = {"operation":"initialize", "snapshot":b64encode(case.state.data).decode("ascii")}
        self.invoke(event)
        with self.assertRaises(StateUnavailable):
            self.invoke(event)
        self.settings["approved_issue"] = approval
        with patch.dict(approval, expires_at=datetime.fromtimestamp(self.now+3600, timezone.utc).isoformat()):
            with self.assertRaises(StateUnavailable):
                self.invoke({"operation":"health"}, "b"*32)
        self.switch("b"*32, self.version)
        self.invoke(old_button)
        self.assertFalse(self.provider.creations)
        self.assertIn("устарела", self.api.history[-1][1]["text"])
        self.update_id = 100
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
        self.assertEqual(len(self.provider.creations), 1)
