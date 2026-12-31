"""Production row runtime, offline. The same scenarios also run against local YDB."""
from contextlib import contextmanager
from types import SimpleNamespace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import RLock
import time
import unittest
from unittest.mock import ANY, patch

import test_cloud as old
from cloud_state import StateUnavailable, StateBusy, restore_pair, snapshot_pair
from database import connection
from test_telegram import OWNER, TRAINER, MANAGER, OTHER
from invoice_store import UnitOfWork
from invoice_runtime import run_event
from lifepay import LifePay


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
        self.settings.pop("trainer_id")
        self.settings.pop("manager_id")
        self.now = int(time.time())
        self.store = self.make_store()
        self.version = "a" * 32
        self.invoke({"operation": "initialize"})

        def staffed(db):
            control = db.get("control", "runtime")
            control["employees"] = {"issuer": dict(revision=1, members=[dict(id=TRAINER, name="Дарья", revision=1)]),
                                    "supervisor": dict(revision=1, members=[dict(id=MANAGER, name="Лев", revision=1)])}
            db.put("control", "runtime", "", control)
        self.store.transact(staffed, time.monotonic() + 10)

    def register(self, user):
        event = self.telegram(user)
        event["message"]["from"]["first_name"] = "Женя"
        self.invoke(event)

    def staff_action(self, role="Менеджер", user=None, *, pending=False):
        if user:
            self.register(user)
        self.invoke(self.telegram(OWNER))
        self.press(OWNER, "Сотрудники")
        current = self.press(OWNER, "Менеджеры" if role == "Менеджер" else "Управляющие")
        if " · ID " in str(current):
            current = self.press(OWNER, self.button(OWNER, " · ID "))
        if user:
            label = "Добавить менеджера" if role == "Менеджер" else "Добавить управляющего"
            self.press(OWNER, "Заменить сотрудника" if "Отозвать доступ" in str(current) else label)
            self.invoke(self.telegram(OWNER, text=str(user)))
        else:
            self.press(OWNER, "Отозвать доступ")
        confirm = self.telegram(OWNER, label="Подтвердить назначение" if user else "Подтвердить отзыв")
        if pending:
            return confirm
        self.invoke(confirm)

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

    def press(self, actor, label):
        self.invoke(self.telegram(actor, label=label))
        return self.api.last(actor)

    def test_issue_one_forwardable_qr_for_the_same_bill(self):
        from datetime import datetime
        import segno
        from simulator import MOSCOW
        self.now = int(datetime(2030, 12, 31, 23, 58, 59, tzinfo=MOSCOW).timestamp())
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.press(TRAINER, "Новый счёт")
        self.press(TRAINER, "875 ₽")
        self.invoke(self.telegram(TRAINER, text="Занятие утром"))
        issue = self.telegram(TRAINER, label="Получить ссылку")
        again = self.telegram(TRAINER, label="Получить ссылку")
        target = "X"*32 + "?type=02&bank=100000000007&sum=87500&cur=RUB&crc=ABCD"
        web, direct = "https://web.qr.nspk.ru/" + target, "https://qr.nspk.ru/" + target
        calls = []

        def exchange(method, path, body):
            calls.append((method, path, body["ttl"], body["send_sms"]))
            self.now += 2
            return {"code": 0, "data": {"number": "123", "status": 15, "created": self.now,
                                        "paymentUrlWeb": web, "paymentUrl": direct}}

        self.provider = LifePay("demo", "demo", transport=exchange)
        with patch("segno.make_qr", wraps=segno.make_qr) as encode:
            self.invoke(issue)
        self.assertEqual(encode.call_args.args[0], direct)
        self.invoke(issue)
        self.invoke(again)
        self.assertEqual(calls, [("POST", "/v1/bill", 1440, False)])
        photo, = [p for method, p in self.api.history if method == "sendPhoto"]
        self.assertEqual(photo["chat_id"], TRAINER)
        self.assertNotIn("reply_markup", photo)
        self.assertTrue(photo["photo"].startswith(b"\x89PNG\r\n\x1a\n"))
        for value in (web, "875 ₽", "31.12.2030 23:59", "01.01.2031 23:59", "МСК"):
            self.assertIn(value, photo["caption"])
        for private in (direct, "Занятие утром", str(TRAINER)):
            self.assertNotIn(private, photo["caption"])

    def short_sbp_bill(self):
        target = "X"*32
        data = {"number": "123", "paymentUrlWeb": "https://web.qr.nspk.ru/" + target,
                "paymentUrl": "https://qr.nspk.ru/" + target}
        self.provider = LifePay("demo", "demo", transport=lambda *_: {"code": 0, "data": data})
        return data["paymentUrlWeb"]

    def test_revoke_after_private_card_stops_photo(self):
        issue = self.confirmation()
        revoke = self.staff_action(pending=True)
        web = self.short_sbp_bill()
        call = self.api.call

        def revoke_on_card(method, params):
            result = call(method, params)
            if method == "editMessageText" and web in params["text"]:
                self.invoke(revoke)
            return result

        with patch.object(self.api, "call", side_effect=revoke_on_card):
            self.invoke(issue)
        self.assertIn(web, self.api.last(TRAINER)["text"])
        self.assertNotIn("sendPhoto", [method for method, _ in self.api.history])

    def check_change_during_qr_generation(self, change):
        import segno
        issue = self.confirmation()
        self.short_sbp_bill()
        encode = segno.make_qr

        def change_during_encoding(*args, **kwargs):
            change()
            return encode(*args, **kwargs)

        with patch("segno.make_qr", side_effect=change_during_encoding) as render, \
                patch.object(self.provider, "create", wraps=self.provider.create) as create:
            self.invoke(issue)
            self.invoke(issue)
        render.assert_called_once()
        create.assert_called_once()
        self.assertNotIn("sendPhoto", [method for method, _ in self.api.history])

    def test_revoke_during_qr_generation_stops_photo(self):
        self.check_change_during_qr_generation(self.staff_action)

    def test_payment_during_qr_generation_stops_photo(self):
        def confirm_payment():
            with patch.object(self.provider, "status", return_value={"number": "123", "status": 10}) as read:
                self.invoke({"messages": [{}]})
                read.assert_called_once_with("123")

        self.check_change_during_qr_generation(confirm_payment)
        self.invoke(self.telegram(TRAINER))
        self.assertIn("Оплачено", self.press(TRAINER, self.button(TRAINER, "Счёт №1"))["text"])

    def test_uncertain_photo_is_not_replayed_and_same_link_remains_available(self):
        from telegram_transport import TelegramAPIError
        issue = self.confirmation()
        web = self.short_sbp_bill()
        call = self.api.call

        def lose_reply(method, params):
            result = call(method, params)
            if method == "sendPhoto":
                raise TelegramAPIError(None)
            return result

        with patch.object(self.api, "call", side_effect=lose_reply), self.assertLogs(level="WARNING") as logs:
            self.invoke(issue)
            self.invoke(issue)
        self.assertNotIn(web, str(logs.output))
        self.invoke(self.telegram(TRAINER))
        self.assertIn(web, self.press(TRAINER, self.button(TRAINER, "Счёт №1"))["text"])
        self.assertEqual([method for method, _ in self.api.history].count("sendPhoto"), 1)

    def test_home_help_follows_roles_and_ignores_old_topics_after_revocation(self):
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)

        def topics(actor):
            self.invoke(self.telegram(actor))
            return str(self.press(actor, "❓ Помощь")["reply_markup"])

        issuer = topics(TRAINER)
        self.assertIn("Как выставить счёт", issuer)
        self.assertIn("Как отправить ссылку", issuer)
        self.assertIn("Как работает отчёт", issuer)
        self.assertNotIn("Как найти счета менеджера", issuer)
        old = self.telegram(TRAINER, label="Как выставить счёт")
        self.assertIn("Получить ссылку", self.press(TRAINER, "Как выставить счёт")["text"])
        self.press(TRAINER, "К разделам помощи")
        self.press(TRAINER, "В меню")
        manager = topics(MANAGER)
        self.assertIn("Как работает отчёт", manager)
        self.assertNotIn("Как выставить счёт", manager)
        self.assertNotIn("Как сверить чек", manager)
        self.assertNotIn("Как изменить доступ", manager)
        self.assertNotIn("Как отменить счёт", manager)
        self.assertIn("Все менеджеры", self.press(MANAGER, "Как найти счета менеджера")["text"])
        self.press(MANAGER, "К разделам помощи")
        self.assertIn("прежних Менеджеров", self.press(MANAGER, "Как считается сумма")["text"])
        owner = topics(OWNER)
        self.assertIn("Как изменить доступ", owner)
        self.assertIn("Как отменить счёт", owner)
        self.assertIn("Как работает отчёт", owner)
        self.assertNotIn("Как сверить чек", owner)
        access = self.press(OWNER, "Как изменить доступ")["text"]
        self.assertIn("Сотрудник", access)
        self.assertNotIn("чек", access.lower())
        self.staff_action()
        self.invoke(old)
        self.assertIn("Доступ выдаёт", self.api.last(TRAINER)["text"])
        self.assertNotIn("Получить ссылку", str(self.api.last(TRAINER)))
        self.assertFalse(self.provider.creations)

    def test_help_preserves_price_note_and_one_confirmation(self):
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.press(TRAINER, "Новый счёт")
        self.assertIn("сумму", self.press(TRAINER, "❓ Помощь")["text"])
        self.press(TRAINER, "К выбору суммы")
        self.press(TRAINER, "875 ₽")
        self.assertIn("управляющие", self.press(TRAINER, "❓ Помощь")["text"])
        self.assertIn("875 ₽", self.press(TRAINER, "‹ Назад")["text"])
        self.invoke(self.telegram(TRAINER, text="Занятие утром"))
        first = self.telegram(TRAINER, label="Получить ссылку")
        help_card = self.press(TRAINER, "❓ Помощь")
        self.assertIn("Получить ссылку", help_card["text"])
        self.assertNotIn("Получить ссылку", str(help_card["reply_markup"]))
        card = self.press(TRAINER, "К счёту")
        self.assertIn("Счёт №1 · 875 ₽", card["text"])
        self.assertIn("Пометка: Занятие утром", card["text"])
        self.assertFalse(self.provider.creations)
        self.press(TRAINER, "Получить ссылку")
        self.invoke(first)
        self.assertEqual(len(self.provider.creations), 1)

    def test_delayed_help_rechecks_topics_after_revoking_supervisor(self):
        from telegram_transport import TelegramAPIError
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(MANAGER))
        event = self.telegram(MANAGER, label="❓ Помощь")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(event)
        self.assertIn("Как работает отчёт", str(self.api.last(MANAGER)))
        self.staff_action("Управляющий")
        self.invoke(event)
        self.assertIn("Доступ выдаёт", str(self.api.last(MANAGER)))
        self.assertNotIn("Как работает отчёт", str(self.api.last(MANAGER)))
        self.assertNotIn("Как выставить счёт", str(self.api.last(MANAGER)))

    def test_calendar_help_returns_to_the_selected_year_and_scope(self):
        for actor, menu, picker, expected in ((MANAGER, "Отчёт за месяц", "Выбрать другой месяц", "оплаты"),
                                               (TRAINER, "Мои счета", "Все месяцы ▾", "выставления")):
            self.invoke(self.telegram(actor))
            self.press(actor, menu)
            self.press(actor, picker)
            self.press(actor, "Изменить год")
            years = self.press(actor, "‹ Раньше")
            year = years["reply_markup"]["inline_keyboard"][0][0]["text"]
            self.assertIn(expected, self.press(actor, "❓ Помощь")["text"])
            self.assertIn(year, str(self.press(actor, "К выбору года")["reply_markup"]))
            self.press(actor, year)
            self.assertIn(expected, self.press(actor, "❓ Помощь")["text"])
            self.assertIn(year, self.press(actor, "К выбору месяца")["text"])
            self.assertIn(f"Март {year}", str(self.press(actor, "Март")))

    def test_uncertain_bill_help_cannot_repeat_an_issue(self):
        event = self.confirmation()
        with patch.object(self.provider, "create", side_effect=TimeoutError) as create:
            self.invoke(event)
            self.assertIn("Нужна сверка", self.api.last(TRAINER)["text"])
            guide = self.press(TRAINER, "Что делать?")
            self.assertIn("Не выставляйте счёт повторно", guide["text"])
            self.assertIn("управляющему", guide["text"])
            self.invoke(self.telegram(OWNER))
            self.press(OWNER, "Все счета")
            self.press(OWNER, self.button(OWNER, "Счёт №1"))
            self.assertIn("LIFE PAY", self.press(OWNER, "Что делать?")["text"])
            self.assertNotIn("Получить ссылку", str(self.press(TRAINER, "К счёту")))
            self.invoke(event)
            self.assertEqual(create.call_count, 1)

    def test_help_on_errors_keeps_the_step_and_rechecks_late_payment(self):
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(TRAINER))
        self.press(TRAINER, "Новый счёт")
        self.press(TRAINER, "875 ₽")
        self.invoke(self.telegram(TRAINER, text="З" * 81))
        self.assertIn("80 символов", self.press(TRAINER, "Что делать?")["text"])
        self.press(TRAINER, "‹ Назад")
        self.press(TRAINER, "Без пометки")
        self.press(TRAINER, "Получить ссылку")
        self.press(TRAINER, "Отменить счёт")
        with patch.object(self.provider, "cancel", create=True, side_effect=TimeoutError) as cancel:
            self.press(TRAINER, "Подтвердить отмену")
            self.assertIn("Отмена не подтверждена", self.press(TRAINER, "Что делать?")["text"])
            self.provider.paid.add("1")
            self.now += 70
            self.invoke({"messages": [{}]})
            card = self.press(TRAINER, "К счёту")
            self.assertIn("Оплачено", card["text"])
            self.assertNotIn("Подтвердить отмену", str(card))
            cancel.assert_called_once_with("1")

    def test_reviewer_does_not_get_copy_instructions_for_own_bill_from_all_orders(self):
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки", "Получить ссылку"):
            self.press(TRAINER, label)
        self.staff_action()
        self.staff_action("Управляющий", TRAINER)
        self.invoke(self.telegram(TRAINER))
        self.press(TRAINER, "Все счета")
        self.press(TRAINER, self.button(TRAINER, "Счёт №1"))
        self.assertNotIn("Скопировать ссылку", str(self.press(TRAINER, "❓ Помощь")))
        self.assertNotIn(self.provider.link(1), str(self.press(TRAINER, "К счёту")))

    def test_access_help_keeps_form_and_ignores_id_until_back(self):
        self.invoke(self.telegram(OWNER))
        self.press(OWNER, "Сотрудники")
        self.assertIn("Отзыв доступа", self.press(OWNER, "❓ Помощь")["text"])
        self.assertIn("Менеджер", str(self.press(OWNER, "К сотрудникам")))
        self.press(OWNER, "Менеджеры")
        self.press(OWNER, "Добавить менеджера")
        self.assertIn("после подтверждения", self.press(OWNER, "❓ Помощь")["text"])
        self.invoke(self.telegram(OWNER, text=str(OTHER)))
        self.register(OTHER)
        self.assertIn("Доступ выдаёт", self.api.last(OTHER)["text"])
        self.assertIn("Введите числовой", self.press(OWNER, "‹ Назад")["text"])
        self.invoke(self.telegram(OWNER, text=str(OTHER)))
        self.assertIn(f"Telegram ID · {OTHER}", self.api.last(OWNER)["text"])

    def test_delayed_help_back_cannot_replace_the_opposite_access_prompt(self):
        from telegram_transport import TelegramAPIError
        self.invoke(self.telegram(OWNER))
        for label in ("Сотрудники", "Управляющие", f"Лев · ID {MANAGER}", "Заменить сотрудника", "❓ Помощь"):
            self.press(OWNER, label)
        old = self.telegram(OWNER, label="‹ Назад")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(old)
        self.invoke(self.telegram(OWNER))
        for label in ("Сотрудники", "Менеджеры", "Добавить менеджера"):
            event = self.telegram(OWNER, label=label)
            event["callback_query"]["message"]["message_id"] = 18
            self.invoke(event)
        self.assertIn("Назначение · Менеджер", self.api.last(OWNER)["text"])
        start = len(self.api.history)
        self.invoke(old)
        self.assertFalse(any(m in ("sendMessage", "editMessageText") for m, _ in self.api.history[start:]))
        self.register(OTHER)
        self.invoke(self.telegram(OWNER, text=str(OTHER)))
        self.assertIn(f"Telegram ID · {OTHER}", self.api.last(OWNER)["text"])

    def test_delayed_field_help_does_not_cover_resumed_input_in_another_message(self):
        from telegram_transport import TelegramAPIError
        self.invoke(self.telegram(OWNER))
        self.press(OWNER, "Сотрудники")
        self.press(OWNER, "Менеджеры")
        self.press(OWNER, "Добавить менеджера")
        old = self.telegram(OWNER, label="❓ Помощь")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(old)
        self.invoke(self.telegram(OWNER, text="123456"))
        resume = self.telegram(OWNER, label="‹ Назад")
        resume["callback_query"]["message"]["message_id"] = 18
        self.invoke(resume)
        self.invoke(old)
        self.assertIn("Назначение · Менеджер", self.api.last(OWNER)["text"])

    def test_reconciliation_help_keeps_amount_and_rejects_stale_back(self):
        from datetime import datetime, timezone
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        self.now += 240
        self.provider.paid.add("1")
        self.invoke({"messages": [{}]})
        self.invoke(self.telegram(OWNER))
        old_menu = self.telegram(OWNER, label="❓ Помощь")
        self.press(OWNER, "Отчёт за месяц")
        old_legend = self.telegram(OWNER, label="❓ Помощь")
        self.invoke(self.telegram(OWNER))
        self.press(OWNER, "Все счета")
        self.press(OWNER, self.button(OWNER, "Счёт №1"))
        help_text = self.press(OWNER, "❓ Помощь")["text"]
        self.assertIn("Сверить дату платежа", help_text)
        self.assertNotIn("чек", help_text.lower())
        self.press(OWNER, "К счёту")
        self.press(OWNER, "Сверить дату платежа")
        self.assertIn("сумму", self.press(OWNER, "❓ Помощь")["text"])
        stale = self.telegram(OWNER, label="‹ Назад")
        self.press(OWNER, "‹ Назад")
        self.invoke(self.telegram(OWNER, text="875.00"))
        for event in (old_menu, old_legend):
            event["callback_query"]["message"]["message_id"] = 16
            self.invoke(event)
            self.assertIn("часовым поясом", self.api.last(OWNER)["text"])
            self.press(OWNER, "‹ Назад")
        self.assertIn("часовым поясом", self.press(OWNER, "❓ Помощь")["text"])
        self.press(OWNER, "‹ Назад")
        self.invoke(self.telegram(OWNER, text="2030-12-01 00:01:00+03:00"))
        self.assertIn("Оплата 01.12.2030", self.api.last(OWNER)["text"])
        self.invoke(stale)
        self.assertIn("устарел", self.api.last(OWNER)["text"])
        self.assertNotIn("Номер LIFE PAY", self.api.last(OWNER)["text"])

    def test_bill_help_reads_current_state_without_polling_or_repeating_cancellation(self):
        self.settings["ttl_minutes"] = 60
        self.invoke(self.confirmation())
        with patch.object(self.provider, "status", wraps=self.provider.status) as status, \
                patch.object(self.provider, "cancel", create=True) as cancel:
            help_card = self.press(TRAINER, "❓ Помощь")
            self.assertIn("Скопировать ссылку", help_card["text"])
            self.assertNotIn(self.provider.link(1), str(help_card))
            self.press(TRAINER, "К счёту")
            self.press(TRAINER, "Отменить счёт")
            stale = self.telegram(TRAINER, label="Подтвердить отмену")
            self.assertIn("отмен", self.press(TRAINER, "❓ Помощь")["text"])
            self.press(TRAINER, "К подтверждению отмены")
            self.invoke(stale)
            self.press(TRAINER, "‹ Назад")
            self.now += 3601
            self.assertIn("Срок ссылки истёк", self.press(TRAINER, "❓ Помощь")["text"])
            self.press(TRAINER, "К счёту")
            status.assert_not_called()
            cancel.assert_not_called()
            self.provider.paid.add("1")
            self.press(TRAINER, "Обновить статус")
            self.assertIn("Оплачено", self.press(TRAINER, "❓ Помощь")["text"])
            self.assertNotIn("Чек сверен", self.api.last(TRAINER)["text"])
            self.press(TRAINER, "К счёту")
            status.assert_called_once_with("1")
            self.assertEqual(len(self.provider.creations), 1)

    def test_cancel_requires_confirmation_and_verifies_the_same_bill(self):
        self.invoke(self.confirmation())
        calls = []

        def status(number):
            calls.append(("status", number))
            return {"number": number, "status": 30 if ("cancel", number) in calls else 15}

        with patch.object(self.provider, "status", side_effect=status), patch.object(
                self.provider, "cancel", create=True, side_effect=lambda n: calls.append(("cancel", n))):
            self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
            card = self.api.last(TRAINER)
            self.assertIn("Счёт №1 · 875 ₽", card["text"])
            self.assertIn("LIFE PAY", card["text"])
            self.assertNotIn(self.provider.link(1), str(card))
            abandoned = self.telegram(TRAINER, label="Подтвердить отмену")
            self.invoke(self.telegram(TRAINER, label="‹ Назад"))
            self.assertIn(self.provider.link(1), str(self.api.last(TRAINER)))
            self.invoke(abandoned)
            self.assertEqual(calls, [])
            self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
            event = self.telegram(TRAINER, label="Подтвердить отмену")
            repeat = self.telegram(TRAINER, label="Подтвердить отмену")
            self.assertEqual(calls, [])
            self.invoke(event)
            self.invoke(event)
            self.invoke(repeat)
        self.assertEqual(calls, [("status", "1"), ("cancel", "1"), ("status", "1")])
        self.assertEqual(len(self.provider.creations), 1)
        result = self.api.last(TRAINER)
        self.assertIn("Отменён", result["text"])
        self.assertNotIn(self.provider.link(1), str(result))
        self.assertNotIn("Отменить счёт", str(result))
        self.assertNotIn("Получить ссылку", str(result))
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("— 0 ₽", self.api.last(OWNER)["text"])
        self.assertIn("🚫", self.api.last(OWNER)["text"])

    def test_owner_can_cancel_another_issuers_bill_even_with_separate_reviewer(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Все счета"))
        self.invoke(self.telegram(MANAGER, label=self.button(MANAGER, "Счёт №1")))
        self.assertNotIn("Отменить счёт", str(self.api.last(MANAGER)))
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertNotIn(self.provider.link(1), str(self.api.last(OWNER)))
        self.invoke(self.telegram(OWNER, label="Отменить счёт"))
        self.assertIn(str(TRAINER), self.api.last(OWNER)["text"])
        with patch.object(self.provider, "status", side_effect=[{"status": 15, "number": "1"},
                {"status": 30, "number": "1"}]), patch.object(self.provider, "cancel", create=True) as cancel:
            self.invoke(self.telegram(OWNER, label="Подтвердить отмену"))
            cancel.assert_called_once_with("1")
        self.assertIn("Отменён", self.api.last(OWNER)["text"])
        self.invoke(self.telegram(TRAINER))
        self.assertIn("🚫", self.button(TRAINER, "Счёт №1"))

    def test_cancel_pending_status_never_reoffers_link_or_repeats_post(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        confirm = self.telegram(TRAINER, label="Подтвердить отмену")
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.invoke(self.telegram(OWNER, label="Отменить счёт"))
        other = self.telegram(OWNER, label="Подтвердить отмену")
        waiting = {"number": "1", "status": 15}
        with patch.object(self.provider, "status", side_effect=[waiting, waiting, {"number": "1", "status": 30}]), \
                patch.object(self.provider, "cancel", create=True, side_effect=TimeoutError) as cancel:
            self.invoke(confirm)
            self.invoke(confirm)
            self.invoke(other)
            cancel.assert_called_once_with("1")
            for actor in (TRAINER, OWNER):
                reply = self.api.last(actor)
                self.assertIn("Отмена не подтверждена", reply["text"])
                self.assertNotIn("Отменён", reply["text"])
                self.assertNotIn(self.provider.link(1), str(reply))
                self.assertNotIn("Отменить счёт", str(reply))
            self.now += 70
            self.invoke(self.telegram(OWNER, label="Обновить статус"))
            self.assertIn("Отменён", self.api.last(OWNER)["text"])
            cancel.assert_called_once_with("1")

    def test_cancel_pending_survives_old_status_reader(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        with patch.object(self.provider, "cancel", create=True, side_effect=TimeoutError) as cancel:
            self.invoke(self.telegram(TRAINER, label="Подтвердить отмену"))
            self.assertIn("Отмена не подтверждена", self.api.last(TRAINER)["text"])
            self.settings["issuance_paused"] = True
            self.switch("c"*32, self.version)

            # Simulate the old reader, which decides if a link is usable
            # from the status and URL alone, ignoring the new reservation flag.
            def previous_reader(db):
                item, attempt = db.scan("attempts", 1)[0]
                attempt.pop("cancel_requested", None)
                db.put("attempts", 1, item, attempt)
            self.store.transact(previous_reader, time.monotonic() + 10)
            self.now += 70
            with patch.object(self.provider, "status", wraps=self.provider.status) as read:
                self.invoke(self.telegram(TRAINER, label="Обновить статус"))
                read.assert_called_once_with("1")
            self.settings["issuance_paused"] = False
            self.switch("d"*32, self.version)
            self.invoke(self.telegram(TRAINER))
            self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
            reply = self.api.last(TRAINER)
            self.assertNotIn(self.provider.link(1), str(reply))
            self.assertNotIn("Отменить счёт", str(reply))
            self.assertIn("Нужна сверка", reply["text"])
            self.provider.paid.add("1")
            self.now += 70
            self.invoke(self.telegram(TRAINER, label="Обновить статус"))
            self.assertIn("Оплачено", self.api.last(TRAINER)["text"])
            cancel.assert_called_once_with("1")

    def test_cancellation_cannot_override_a_payment_poll_in_flight(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        confirm = self.telegram(TRAINER, label="Подтвердить отмену")
        self.now += 60
        reads = []
        def status(number):
            reads.append(number)
            if len(reads) == 1:
                self.invoke(confirm)
                return {"number": number, "status": 10}
            return {"number": number, "status": 15}
        with patch.object(self.provider, "status", side_effect=status), \
                patch.object(self.provider, "cancel", create=True) as cancel:
            self.invoke({"messages": [{}]})
            cancel.assert_not_called()
        self.invoke(self.telegram(TRAINER))
        self.assertIn("✅", self.button(TRAINER, "Счёт №1"))

    def test_cancel_checks_payment_and_access_again_before_post(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        revoke = self.staff_action(pending=True)
        def revoke_during_read(number):
            self.invoke(revoke)
            return {"number": number, "status": 15}
        with patch.object(self.provider, "cancel", create=True) as cancel:
            with patch.object(self.provider, "status", side_effect=revoke_during_read):
                self.invoke(self.telegram(TRAINER, label="Подтвердить отмену"))
            self.assertIn("Доступ выдаёт", self.api.last(TRAINER)["text"])
            self.assertNotIn("875 ₽", str(self.api.last(TRAINER)))
            self.invoke(self.telegram(OWNER))
            self.invoke(self.telegram(OWNER, label="Все счета"))
            self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
            self.invoke(self.telegram(OWNER, label="Отменить счёт"))
            self.provider.paid.add("1")
            self.invoke(self.telegram(OWNER, label="Подтвердить отмену"))
            cancel.assert_not_called()
        self.assertIn("Оплачено", self.api.last(OWNER)["text"])
        self.assertNotIn("Отменить счёт", str(self.api.last(OWNER)))
        self.assertNotIn("чек", str(self.api.last(OWNER)).lower())

    def test_replacement_issuer_sees_payment_that_wins_the_cancel_race(self):
        self.settings["issuance_paused"] = False
        self.switch("b" * 32, self.version)
        self.staff_action(user=OTHER)
        self.invoke(self.telegram(OTHER))
        for label in ("Новый счёт", "875 ₽", "Без пометки", "Получить ссылку", "Отменить счёт"):
            self.invoke(self.telegram(OTHER, label=label))
        confirm = self.telegram(OTHER, label="Подтвердить отмену")

        def paid_during_cancel(number):
            self.provider.paid.add(number)
            raise TimeoutError()

        with patch.object(self.provider, "cancel", create=True, side_effect=paid_during_cancel) as cancel:
            self.invoke(confirm)
            self.invoke(confirm)
            cancel.assert_called_once_with("1")
        for actor, menu in ((OTHER, "Мои счета"), (OWNER, "Все счета")):
            self.invoke(self.telegram(actor))
            self.invoke(self.telegram(actor, label=menu))
            self.invoke(self.telegram(actor, label=self.button(actor, "Счёт №1")))
            reply = self.api.last(actor)
            self.assertIn("Оплачено", reply["text"])
            self.assertNotIn("Отменить счёт", str(reply))
            self.assertNotIn(self.provider.link(1), str(reply))

    def test_cancel_failure_before_post_does_not_cancel_or_offer_payment(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        with patch.object(self.provider, "status", return_value={"number": "2", "status": 15}), \
                patch.object(self.provider, "cancel", create=True) as cancel:
            self.invoke(self.telegram(TRAINER, label="Подтвердить отмену"))
            cancel.assert_not_called()
        reply = self.api.last(TRAINER)
        self.assertIn("Нужна сверка", reply["text"])
        self.assertNotIn("Отменить счёт", str(reply))
        self.assertNotIn(self.provider.link(1), str(reply))

    def test_cancel_rechecks_release_and_expiry_and_rejects_foreign_callback(self):
        self.settings["ttl_minutes"] = 60
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        confirm = self.telegram(TRAINER, label="Подтвердить отмену")
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.invoke(self.telegram(OWNER, label="Отменить счёт"))
        owner_confirm = self.telegram(OWNER, label="Подтвердить отмену")
        self.invoke(self.telegram(MANAGER))
        forged = self.telegram(MANAGER, label="Отчёт за месяц")
        forged["callback_query"]["data"] = confirm["callback_query"]["data"]
        with patch.object(self.provider, "cancel", create=True) as cancel, patch.object(self.provider, "status") as status:
            self.invoke(forged)
            self.settings["issuance_paused"] = True
            self.switch("c"*32, self.version)
            self.invoke(confirm)
            self.assertNotIn("Отменить счёт", str(self.api.last(TRAINER)))
            self.settings["issuance_paused"] = False
            self.switch("d"*32, self.version)
            self.now += 3601
            self.invoke(owner_confirm)
            self.invoke(self.telegram(OWNER))
            self.invoke(self.telegram(OWNER, label="Все счета"))
            self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
            self.assertNotIn("Отменить счёт", str(self.api.last(OWNER)))
            status.assert_not_called()
            cancel.assert_not_called()

    def test_cancel_does_not_send_after_expiry_during_commit(self):
        self.settings["ttl_minutes"] = 5
        self.invoke(self.confirmation())
        self.now += 298
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        confirm = self.telegram(TRAINER, label="Подтвердить отмену")
        transact = self.store.transact

        def finish_at_expiry(fn, deadline):
            result = transact(fn, deadline)
            if read.call_count == 1:
                self.now += 2
            return result

        with patch.object(self.provider, "status", side_effect=[{"status": 15, "number": "1"},
                                                                {"status": 10, "number": "1"}]) as read, \
                patch.object(self.provider, "cancel", create=True) as cancel, \
                patch.object(self.store, "transact", side_effect=finish_at_expiry):
            self.invoke(confirm)
            self.invoke(confirm)
            cancel.assert_not_called()
            self.assertEqual(read.call_count, 2)
        reply = self.api.last(TRAINER)
        self.assertIn("Оплачено", reply["text"])
        self.assertNotIn(self.provider.link(1), str(reply))

    def test_cancel_keeps_precheck_payment_on_ydb_timeout(self):
        from datetime import datetime, timezone
        self.now = int(datetime(2030, 11, 12, 12, tzinfo=timezone.utc).timestamp())
        for number, committed, total in ((1, False, "875"), (2, True, "1 750")):
            with self.subTest(committed=committed):
                self.now += 70
                self.invoke(self.confirmation())
                self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
                event = self.telegram(TRAINER, label="Подтвердить отмену")
                self.provider.paid.add(str(number))
                with patch.object(self.provider, "status", wraps=self.provider.status) as read, \
                        patch.object(self.provider, "cancel", create=True) as cancel:
                    with self.interrupt_result(lambda: read.called, committed=committed):
                        self.invoke(event)
                    self.now += 70
                    self.invoke(event)
                    read.assert_called_once_with(str(number))
                    cancel.assert_not_called()
                reply = self.api.last(TRAINER)
                self.assertIn("Оплачено", reply["text"])
                self.assertNotIn(self.provider.link(number), str(reply))
                self.assertNotIn("Отменить счёт", str(reply))
                self.invoke(self.telegram(OWNER))
                self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
                self.assertIn(f"— {total} ₽", self.api.last(OWNER)["text"])

    def test_cancel_button_disappears_on_retried_paid_card(self):
        from telegram_transport import TelegramAPIError
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER))
        event = self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1"))
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(event)
        self.assertIn("Отменить счёт", str(self.api.last(TRAINER)))
        self.provider.paid.add("1")
        self.now += 60
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.invoke(self.telegram(OWNER, label="Обновить статус"))
        self.invoke(event)
        reply = self.api.last(TRAINER)
        self.assertIn("Оплачено", reply["text"])
        self.assertNotIn("Отменить счёт", str(reply))
        self.assertNotIn(self.provider.link(1), str(reply))

    def test_rollback_keyboard_has_no_cancel_controls_after_telegram_error(self):
        from telegram_transport import TelegramAPIError
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER))
        for click, expected in ((self.button(TRAINER, "Счёт №1"), "Отменить счёт"),
                                ("Отменить счёт", "Подтвердить отмену")):
            with self.subTest(button=expected):
                event = self.telegram(TRAINER, label=click)
                self.api.failure = TelegramAPIError(503)
                with self.assertRaises(TelegramAPIError):
                    self.invoke(event)
                # The rollback version sends the stored keyboard without
                # knowing how to revalidate either cancellation button.
                def previous_keyboard(db):
                    record = db.get("events", "update", event["update_id"])
                    return record["payload"]["reply_markup"]["inline_keyboard"]
                keyboard = self.store.transact(previous_keyboard, time.monotonic() + 10)
                self.assertNotIn(expected, str(keyboard))
                self.invoke(event)
                self.assertEqual(self.button(TRAINER, expected), expected)
        with patch.object(self.provider, "cancel", create=True) as cancel:
            self.invoke(self.telegram(TRAINER, label="Подтвердить отмену"))
            cancel.assert_called_once_with("1")

    def test_cancel_keeps_verified_result_on_lost_ydb_commit(self):
        self.invoke(self.confirmation())
        self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
        confirm = self.telegram(TRAINER, label="Подтвердить отмену")
        with patch.object(self.provider, "cancel", create=True) as cancel, \
                patch.object(self.provider, "status", side_effect=[{"status": 15, "number": "1"},
                                                                   {"status": 30, "number": "1"}]) as read:
            with self.interrupt_result(lambda: read.call_count == 2, committed=True):
                self.invoke(confirm)
            self.invoke(confirm)
            cancel.assert_called_once_with("1")
            self.assertEqual(read.call_count, 2)
        self.assertIn("Отменён", self.api.last(TRAINER)["text"])

    def test_former_supervisor_cannot_receive_delayed_list_of_other_issuers_bills(self):
        self.check_former_supervisor_reply(rollback=False)

    def test_former_supervisor_cannot_receive_delayed_list_after_rollback(self):
        self.check_former_supervisor_reply(rollback=True)

    def check_former_supervisor_reply(self, *, rollback):
        from telegram_transport import TelegramAPIError
        self.invoke(self.confirmation())
        self.invoke(self.telegram(MANAGER))
        event = self.telegram(MANAGER, label="Все счета")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(event)
        if rollback:
            # The previous rows-v1 reader only checks _gate and _admin on retries.
            def previous_reader(db):
                key = ("events", "update", event["update_id"])
                record = db.get(*key)
                record["payload"] = {name: value for name, value in record["payload"].items()
                                     if not name.startswith("_") or name in ("_gate", "_admin")}
                db.put(*key, record)
            self.store.transact(previous_reader, time.monotonic() + 10)
        self.staff_action("Управляющий")
        self.staff_action(user=MANAGER)
        self.settings.update(issuance_paused=True)
        self.switch("c"*32, self.version)
        self.invoke(event)
        reply = self.api.last(MANAGER)
        self.assertNotIn("Счёт №1", str(reply))
        self.assertNotIn("875 ₽", str(reply))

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
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №2")))
        self.assertNotIn("Обновить статус", str(self.api.last(OWNER)))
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

    def test_draft_note_visible_to_author_owner_and_reviewer_only(self):
        self.settings.update(issuance_paused=False)
        self.switch("b" * 32, self.version)
        self.staff_action(user=OTHER)
        self.invoke(self.telegram(OTHER))
        for label in ("Новый счёт", "875 ₽"):
            self.invoke(self.telegram(OTHER, label=label))
        self.assertIn("владелец и управляющие", self.api.last(OTHER)["text"])
        self.invoke(self.telegram(OTHER, text="Утро"))

        for actor, menu in ((OTHER, "Мои счета"), (OWNER, "Все счета"), (MANAGER, "Все счета")):
            with self.subTest(actor=actor):
                self.invoke(self.telegram(actor))
                self.invoke(self.telegram(actor, label=menu))
                label = self.button(actor, "Счёт №1")
                self.assertIn("Утро", label)
                self.invoke(self.telegram(actor, label=label))
                card = self.api.last(actor)
                self.assertIn("Пометка: Утро", card["text"])
                self.assertEqual("Получить ссылку" in str(card["reply_markup"]), actor == OTHER)

        self.staff_action(user=TRAINER)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Мои счета"))
        self.assertIn("Пока нет счетов", self.api.last(TRAINER)["text"])
        self.assertNotIn("Утро", str(self.api.last(TRAINER)))
        self.assertEqual(self.provider.creations, [])

    def test_open_draft_refreshes_after_another_chat_issues_and_cancels(self):
        issue = self.confirmation()
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor))
            self.invoke(self.telegram(actor, label="Все счета"))
            self.invoke(self.telegram(actor, label=self.button(actor, "Счёт №1")))
            self.assertIn("К подтверждению", self.api.last(actor)["text"])
            self.assertNotIn("Получить ссылку", str(self.api.last(actor)))
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.invoke(self.telegram(OWNER, label="Обновить статус"))
            self.assertIn("К подтверждению", self.api.last(OWNER)["text"])
            self.invoke(issue)
            self.now += 60
            self.invoke(self.telegram(OWNER, label="Обновить статус"))
            self.assertIn("Номер LIFE PAY: 1", self.api.last(OWNER)["text"])
            self.assertIn("Отменить счёт", str(self.api.last(OWNER)))
            status.assert_not_called()
        with patch.object(self.provider, "cancel", create=True) as cancel, \
                patch.object(self.provider, "status", side_effect=[{"status": 0, "number": "1"},
                                                                   {"status": 30, "number": "1"}]) as read:
            self.invoke(self.telegram(TRAINER, label="Отменить счёт"))
            self.invoke(self.telegram(TRAINER, label="Подтвердить отмену"))
            self.invoke(self.telegram(MANAGER, label="Обновить статус"))
            self.assertIn("Отменён", self.api.last(MANAGER)["text"])
            self.assertNotIn("Отменить счёт", str(self.api.last(MANAGER)))
            self.assertEqual(read.call_count, 2)
            cancel.assert_called_once_with("1")
        self.assertEqual(len(self.provider.creations), 1)

    def test_retried_draft_uses_issued_bill_buttons_on_first_click(self):
        from datetime import datetime, timezone
        from telegram_transport import TelegramAPIError
        self.now = int(datetime(2030, 11, 12, 12, tzinfo=timezone.utc).timestamp())
        issue = self.confirmation()
        for _ in range(8):
            self.invoke(self.telegram(TRAINER))
            for label in ("Новый счёт", "875 ₽", "Без пометки"):
                self.invoke(self.telegram(TRAINER, label=label))
        retries = {}
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor))
            for label in ("Все счета", "Все месяцы ▾", "Ноябрь", "Стр. 2 ›"):
                self.invoke(self.telegram(actor, label=label))
            self.invoke(self.telegram(actor, label=self.button(actor, "Счёт №1")))
            retries[actor] = self.telegram(actor, label="Обновить статус")
            self.api.failure = TelegramAPIError(503)
            with self.assertRaises(TelegramAPIError):
                self.invoke(retries[actor])

        self.invoke(issue)
        self.now += 60
        self.provider.paid.add("1")
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            for actor, event in retries.items():
                self.invoke(event)
                card = self.api.last(actor)
                self.assertIn("Номер LIFE PAY: 1", card["text"])
                self.assertNotIn(self.provider.link(1), str(card))
                self.assertEqual("Отменить счёт" in str(card), actor == OWNER)
                self.assertNotIn("Подтвердить отмену", str(card))
            status.assert_not_called()
            click = self.telegram(MANAGER, label="Обновить статус")
            self.invoke(click)
            self.invoke(click)
            status.assert_called_once_with("1")
        self.assertIn("Оплачено", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(MANAGER, label="К списку счетов"))
        listing = self.api.last(MANAGER)
        self.assertIn("9–9 из 9", listing["text"])
        self.assertIn("Ноябрь 2030 ▾", str(listing["reply_markup"]))
        self.assertEqual(len(self.provider.creations), 1)

    def test_refresh_during_issue_keeps_local_button_until_number_arrives(self):
        issue = self.confirmation()
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor))
            self.invoke(self.telegram(actor, label="Все счета"))
            self.invoke(self.telegram(actor, label=self.button(actor, "Счёт №1")))
        create = self.provider.create

        def while_issuing(body, claim):
            for actor in (OWNER, MANAGER):
                self.invoke(self.telegram(actor, label="Обновить статус"))
                card = self.api.last(actor)
                self.assertIn("Обновить статус", str(card["reply_markup"]))
                self.assertNotIn("Номер LIFE PAY", card["text"])
                self.assertNotIn("Получить ссылку", str(card))
                self.assertNotIn("Отменить счёт", str(card))
            return create(body, claim)

        with patch.object(self.provider, "create", side_effect=while_issuing), \
                patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.invoke(issue)
            self.now += 60
            for actor in (OWNER, MANAGER):
                self.invoke(self.telegram(actor, label="Обновить статус"))
                card = self.api.last(actor)
                self.assertIn("Номер LIFE PAY: 1", card["text"])
                self.assertNotIn(self.provider.link(1), str(card))
                self.assertEqual("Отменить счёт" in str(card), actor == OWNER)
            status.assert_not_called()
            self.invoke(self.telegram(OWNER, label="Обновить статус"))
            status.assert_called_once_with("1")
        self.assertEqual(len(self.provider.creations), 1)

    def test_another_issue_cannot_keep_a_timed_out_draft_refreshable(self):
        first = self.confirmation()
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        refresh = self.telegram(OWNER, label="Обновить статус")
        with patch.object(self.provider, "create", side_effect=TimeoutError) as lost:
            self.invoke(first)
            lost.assert_called_once()

        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(TRAINER, label=label))
        create = self.provider.create

        def while_issuing_another_bill(body, claim):
            self.invoke(refresh)
            card = self.api.last(OWNER)
            self.assertIn("Счёт №1", card["text"])
            self.assertIn("Нужна сверка", card["text"])
            self.assertNotIn("Обновить статус", str(card))
            self.assertNotIn("Получить ссылку", str(card))
            return create(body, claim)

        with patch.object(self.provider, "create", side_effect=while_issuing_another_bill) as second, \
                patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
            second.assert_called_once()
            status.assert_not_called()

    def test_reviewer_refreshes_another_issuers_bill_only_on_request(self):
        self.invoke(self.confirmation())
        self.now += 60
        self.provider.paid.add("1")
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.invoke(self.telegram(MANAGER))
            self.invoke(self.telegram(MANAGER, label="Все счета"))
            self.assertEqual(self.api.last(MANAGER)["text"].splitlines()[0], "Все счета")
            self.invoke(self.telegram(MANAGER, label=self.button(MANAGER, "Счёт №1")))
            card = self.api.last(MANAGER)
            self.assertIn("Обновить статус", str(card["reply_markup"]))
            self.assertNotIn("Отменить счёт", str(card))
            self.assertNotIn(self.provider.link(1), str(card))
            status.assert_not_called()
            event = self.telegram(MANAGER, label="Обновить статус")
            self.invoke(event)
            self.invoke(event)
            status.assert_called_once_with("1")
        reply = self.api.last(MANAGER)
        self.assertIn("Оплачено", reply["text"])
        self.assertNotIn("чек", str(reply).lower())
        self.assertNotIn("Обновить статус", str(reply))
        self.invoke(self.telegram(MANAGER, label="К списку счетов"))
        self.assertIn("✅", self.button(MANAGER, "Счёт №1"))

    def test_reviewer_refresh_preserves_manager_month_and_page_on_retry(self):
        from datetime import datetime, timezone
        from telegram_transport import TelegramAPIError
        self.now = int(datetime(2030, 11, 12, 12, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        for _ in range(8):
            self.invoke(self.telegram(TRAINER))
            for label in ("Новый счёт", "875 ₽", "Без пометки", "Получить ссылку"):
                self.invoke(self.telegram(TRAINER, label=label))
        self.invoke(self.telegram(MANAGER))
        for label in ("Все счета", "Все месяцы ▾", "Ноябрь", "Все менеджеры ▾", "Дарья (9)", "Стр. 2 ›"):
            self.invoke(self.telegram(MANAGER, label=label))
        self.press(MANAGER, "❓ Помощь")
        self.press(MANAGER, "К списку счетов")
        self.assertIn("Дарья ▾", str(self.api.last(MANAGER)["reply_markup"]))
        self.invoke(self.telegram(MANAGER, label=self.button(MANAGER, "Счёт №1")))
        self.assertIn("Менеджер · Дарья", self.api.last(MANAGER)["text"])
        self.press(MANAGER, "❓ Помощь")
        self.press(MANAGER, "К счёту")
        self.now += 60
        self.provider.paid.add("1")
        event = self.telegram(MANAGER, label="Обновить статус")
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.api.failure = TelegramAPIError(503)
            with self.assertRaises(TelegramAPIError):
                self.invoke(event)
            self.invoke(event)
            status.assert_called_once_with("1")
        self.assertIn("Оплачено", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(MANAGER, label="К списку счетов"))
        listing = self.api.last(MANAGER)
        self.assertIn("9–9 из 9", listing["text"])
        self.assertIn("Ноябрь 2030 ▾", str(listing["reply_markup"]))
        self.assertIn("Дарья ▾", str(listing["reply_markup"]))
        self.assertIn("✅", self.button(MANAGER, "Счёт №1"))

    def test_retried_order_lists_show_expiry_and_keep_working_buttons(self):
        from telegram_transport import TelegramAPIError
        self.settings.update(ttl_minutes=5)
        self.invoke(self.confirmation())
        self.now += 60
        self.invoke(self.telegram(TRAINER, label="Обновить статус"))
        self.now += 239
        pending = {}
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            for actor, menu in ((MANAGER, "Все счета"), (OWNER, "Все счета"), (TRAINER, "Мои счета")):
                self.invoke(self.telegram(actor))
                pending[actor] = self.telegram(actor, label=menu)
                self.api.failure = TelegramAPIError(503)
                with self.assertRaises(TelegramAPIError):
                    self.invoke(pending[actor])
                self.assertIn("🕒", self.button(actor, "Счёт №1"))
            self.now += 2
            for actor, event in pending.items():
                with self.subTest(actor=actor):
                    self.invoke(event)
                    bill = self.button(actor, "Счёт №1")
                    self.assertIn("🛑", bill)
                    self.invoke(self.telegram(actor, label=bill))
                    self.assertIn("Срок ссылки истёк", self.api.last(actor)["text"])
            status.assert_not_called()

    def test_retried_home_refreshes_recent_bills_at_expiry(self):
        from telegram_transport import TelegramAPIError
        self.settings["ttl_minutes"] = 5
        self.invoke(self.confirmation())
        self.now += 60
        self.invoke(self.telegram(TRAINER, label="Обновить статус"))
        self.now += 239
        event = self.telegram(TRAINER, label="В меню")
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            self.api.failure = TelegramAPIError(503)
            with self.assertRaises(TelegramAPIError):
                self.invoke(event)
            self.assertIn("🕒", self.button(TRAINER, "Счёт №1"))
            self.now += 1
            self.invoke(event)
            self.assertIn("Последние счета", self.api.last(TRAINER)["text"])
            self.assertEqual(self.button(TRAINER, "Мои счета"), "Мои счета")
            bill = self.button(TRAINER, "Счёт №1")
            self.assertIn("🛑", bill)
            self.invoke(self.telegram(TRAINER, label=bill))
            self.assertIn("Срок ссылки истёк", self.api.last(TRAINER)["text"])
            status.assert_not_called()

    def test_home_fallback_refreshes_recent_bills_after_failed_edit(self):
        from telegram_transport import TelegramAPIError
        self.settings["ttl_minutes"] = 5
        self.invoke(self.confirmation())
        self.now += 299
        call = self.api.call

        def fail_edit(method, params):
            if method == "editMessageText":
                self.assertIn("🕒 Счёт №1", str(params["reply_markup"]))
                self.now += 1
                raise TelegramAPIError(400)
            return call(method, params)

        with patch.object(self.api, "call", side_effect=fail_edit):
            self.invoke(self.telegram(TRAINER, label="В меню"))
        self.assertIn("🛑", self.button(TRAINER, "Счёт №1"))

    def test_link_expires_before_first_status_check(self):
        from datetime import datetime, timezone
        self.settings["ttl_minutes"] = 5
        self.now = int(datetime(2030, 11, 12, 12, tzinfo=timezone.utc).timestamp())
        self.invoke(self.confirmation())
        self.now += 299
        self.invoke(self.telegram(TRAINER))
        self.assertIn("🕒", self.button(TRAINER, "Счёт №1"))
        self.now += 1
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        bill = self.button(OWNER, "Счёт №1")
        self.assertIn("🛑", bill)
        self.invoke(self.telegram(OWNER, label=bill))
        card = self.api.last(OWNER)
        self.assertNotIn("Ожидает оплаты", card["text"])
        self.assertEqual(card["text"].count("Срок ссылки истёк"), 1)
        self.assertNotIn("Отменить счёт", str(card))
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("🛑 Счёт №1", self.api.last(MANAGER)["text"])
        with patch.object(self.provider, "status", return_value={"number": "1", "status": 20}):
            self.invoke(self.telegram(OWNER, label="Обновить статус"))
        self.assertIn("Платёж неуспешен", self.api.last(OWNER)["text"])
        self.invoke(self.telegram(TRAINER))
        self.assertIn("❌", self.button(TRAINER, "Счёт №1"))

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
        # Exercise migration of a historical mark without exposing a write command.
        with TemporaryDirectory() as directory:
            root = Path(directory)
            restore_pair(root, case.state.data)
            with connection(root / "billing.sqlite3", write=True) as db:
                db.execute("UPDATE attempts SET receipt='manual_ok' WHERE number='1'")
            case.state.data = snapshot_pair(root)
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
        self.assertEqual(self.press(OWNER, "Сотрудники")["text"].count("не назначен"), 2)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertIn("Оплачено", self.api.last(OWNER)["text"])
        self.assertNotIn("чек", str(self.api.last(OWNER)).lower())
        attempt = self.store.transact(lambda db: db.scan("attempts", 1)[0][1], time.monotonic() + 10)
        self.assertEqual(attempt["receipt"], "manual_ok")
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(OWNER)["text"])
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "rollback", "generation": self.invoke({"operation": "health"})["generation"]})

    def button(self, actor, fragment):
        return next(b["text"] for r in self.api.last(actor)["reply_markup"]["inline_keyboard"]
                    for b in r if fragment in b["text"])

    def test_replacement_issuer_receives_link_after_telegram_failure(self):
        from telegram_transport import TelegramAPIError
        self.settings["issuance_paused"] = False
        self.switch("b"*32, self.version)
        self.staff_action(user=OTHER)
        self.invoke(self.telegram(OTHER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(OTHER, label=label))
        confirm = self.telegram(OTHER, label="Получить ссылку")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(confirm)
        self.assertIn(self.provider.link(1), self.api.last(OTHER)["text"])
        self.invoke(confirm)
        self.assertIn(self.provider.link(1), self.api.last(OTHER)["text"])
        self.assertNotIn(self.provider.link(1), str(self.press(OTHER, "❓ Помощь")))
        self.assertIn(self.provider.link(1), self.press(OTHER, "К счёту")["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def assert_access_keyboard(self, reply, actor):
        self.assertEqual(reply["reply_markup"]["inline_keyboard"], [
            [{"text": "Скопировать Telegram ID", "copy_text": {"text": str(actor)}}],
            [{"text": "🔄 Проверить доступ", "callback_data": ANY}],
        ])

    def test_revoked_replacement_issuer_returns_to_initial_screen_on_pause(self):
        self.invoke(self.telegram(OTHER))
        initial = self.api.last(OTHER)
        self.assertIn(f"Ваш Telegram ID — {OTHER}", initial["text"])
        self.assert_access_keyboard(initial, OTHER)
        self.staff_action(user=OTHER)
        self.invoke(self.telegram(OTHER))
        orders = self.telegram(OTHER, label="Мои счета")
        self.invoke(self.telegram(OTHER, label="Мои счета"))
        menu = self.telegram(OTHER, label="В меню")
        self.staff_action()
        self.assertNotIn(f"ID {OTHER}", str(self.api.last(OWNER)["reply_markup"]))
        for event in (menu, orders, self.telegram(OTHER)):
            self.invoke(event)
            self.assertEqual(self.api.last(OTHER)["text"], initial["text"])
            self.assert_access_keyboard(self.api.last(OTHER), OTHER)
        self.staff_action(user=OTHER)
        self.assertIn(f"ID {OTHER}", self.api.last(OWNER)["text"])

    def test_revocation_and_pause_invalidate_confirmation(self):
        event = self.confirmation()
        self.staff_action()
        self.invoke(event)
        self.assertNotIn("Ссылка для клиента", self.api.last(TRAINER)["text"])
        self.staff_action(user=TRAINER)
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
        self.staff_action()
        self.now += 60
        with patch.object(self.provider, "status", wraps=self.provider.status) as status:
            for event in (refresh, detail, months, self.telegram(TRAINER)):
                self.invoke(event)
                reply = self.api.last(TRAINER)
                self.assertIn(f"Ваш Telegram ID — {TRAINER}", reply["text"])
                self.assertNotIn("875 ₽", reply["text"])
                self.assertNotIn(self.provider.link(1), str(reply))
                self.assert_access_keyboard(reply, TRAINER)
            status.assert_not_called()
        self.provider.paid.add("1")
        self.invoke({"messages": [{}]})
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(MANAGER)["text"])
        self.staff_action(user=TRAINER)
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Мои счета"))
        self.invoke(self.telegram(TRAINER, label=self.button(TRAINER, "Счёт №1")))
        self.assertIn("Оплачено", self.api.last(TRAINER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_revocation_after_click_commit_hides_first_edit(self):
        self.invoke(self.confirmation())
        transact = self.store.transact

        def revoke_after_commit(fn, deadline):
            nonlocal revoke
            result = transact(fn, deadline)
            if revoke:
                event, revoke = revoke, None
                self.invoke(event)
            return result

        for path in (("Мои счета",), ("Мои счета", "В меню"), ("❓ Помощь",),
                     ("❓ Помощь", "Как выставить счёт"), ("Мои счета", "❓ Помощь"),
                     ("Новый счёт", "875 ₽", "❓ Помощь"),
                     ("Мои счета", "Все месяцы ▾"), ("Мои счета", "Все месяцы ▾", "Изменить год"),
                     ("Новый счёт", "875 ₽")):
            self.invoke(self.telegram(TRAINER))
            for label in path[:-1]:
                self.invoke(self.telegram(TRAINER, label=label))
            click = self.telegram(TRAINER, label=path[-1])
            revoke = self.staff_action(pending=True)
            start = len(self.api.history)
            with patch.object(self.store, "transact", new=revoke_after_commit):
                self.invoke(click)
            with self.subTest(path=path):
                replies = [(method, p) for method, p in self.api.history[start:] if p.get("chat_id") == TRAINER]
                self.assertEqual([method for method, _ in replies], ["editMessageText"])
                reply = replies[0][1]
                self.assertIn(f"Ваш Telegram ID — {TRAINER}", reply["text"])
                self.assertNotIn("875 ₽", str(reply))
                self.assert_access_keyboard(reply, TRAINER)
            self.staff_action(user=TRAINER)
        self.assertEqual(len(self.provider.creations), 1)

    def test_revocation_during_issue_keeps_result_private_and_recoverable(self):
        event = self.confirmation()
        revoke = self.staff_action(pending=True)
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
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        self.assertIn("Номер LIFE PAY: 1", self.api.last(OWNER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_paid_bill_ignores_old_receipt_button_and_counts_in_report(self):
        self.invoke(self.confirmation())
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{}]})
        self.settings["issuance_paused"] = True
        self.switch("c"*32, self.version)
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Все счета"))
        self.invoke(self.telegram(OWNER, label=self.button(OWNER, "Счёт №1")))
        card = self.api.last(OWNER)
        # A previously delivered button can stay in Telegram after an upgrade.
        stale = self.telegram(OWNER, label="К списку счетов")
        token = stale["callback_query"]["data"]

        def old_button(db):
            row = db.get("buttons", OWNER, token)
            row["spec"] = {"action": "manual_receipt", "presented": "card-v2:",
                           "params": {"order_id": 1, "attempt_id": 1, "previous_receipt": "card-v2:pending",
                                      "result": "manual_ok"}}
            db.put("buttons", OWNER, token, row)
        self.store.transact(old_button, time.monotonic() + 10)
        stale["callback_query"]["message"]["message_id"] = 16
        self.press(OWNER, "Сверить дату платежа")
        self.api.history.clear()
        self.invoke(stale)
        self.assertEqual([method for method, _ in self.api.history], ["answerCallbackQuery"])
        self.assertIn("устарела", self.api.history[0][1]["text"])
        self.invoke(self.telegram(OWNER, text="875"))
        self.assertIn("часовым поясом", self.api.last(OWNER)["text"])
        attempt = self.store.transact(lambda db: db.scan("attempts", 1)[0][1], time.monotonic() + 10)
        self.assertEqual(attempt["receipt"], "pending")
        self.assertIn("Оплачено", card["text"])
        self.assertNotIn("чек", str(card).lower())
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
        self.assertIn("Ноябрь 2030 · Оплачено по ссылкам менеджеров — 875 ₽", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Отчёт за месяц"))
        self.assertIn("Декабрь 2030 · Оплачено по ссылкам менеджеров — 0 ₽", self.api.last(OWNER)["text"])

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
        revoke = self.staff_action(pending=True)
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
        self.staff_action()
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
                with self.assertRaises(StateBusy):
                    self.switch("b"*32, self.version)
                repeated = pool.submit(self.invoke, report)
                time.sleep(0.15)
                self.assertFalse(repeated.done())
            finally:
                resume.set()
            result.result()
            repeated.result()
        self.assertEqual([m for m, _ in self.api.history].count("editMessageText"), 1)
        self.staff_action("Управляющий")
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
        self.assertIn("Декабрь 2030 · Оплачено по ссылкам менеджеров — 875 ₽", self.api.last(OWNER)["text"])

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
        self.invoke(self.telegram(OWNER, label="Все счета"))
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
        self.update_id = 100
        self.staff_action(user=TRAINER)
        self.settings["approved_issue"] = approval
        with patch.dict(approval, expires_at=datetime.fromtimestamp(self.now+3600, timezone.utc).isoformat()):
            with self.assertRaises(StateUnavailable):
                self.invoke({"operation":"health"}, "b"*32)
        self.switch("b"*32, self.version)
        self.invoke(old_button)
        self.assertFalse(self.provider.creations)
        self.assertIn("устарела", self.api.history[-1][1]["text"])
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
        self.assertEqual(len(self.provider.creations), 1)
