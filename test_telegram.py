"""Exercise Bot API updates, persistent dialogue state, and billing offline."""
import copy
import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from billing import AMOUNTS, DESCRIPTION, MAX_DESCRIPTION_LENGTH, ApprovedIssue, Billing, Denied, InvoiceSettings, rubles
from chat import Chat
from database import connection
from staff import Staff
from telegram_bot import BUTTON_TTL, TelegramAPIError, TelegramBot, field_value, run_polling


TRAINER, OWNER, MANAGER, OTHER = 5012345678, 5012345679, 5012345680, 5012345681


class FakeTelegram:
    bot_id = "54321"

    def __init__(self):
        self.history = []
        self.failure = None

    def call(self, method, params):
        self.history.append((method, copy.deepcopy(params)))
        if method in ("sendMessage", "editMessageText") and self.failure is not None:
            error, self.failure = self.failure, None
            raise error
        return True

    def last(self, actor):
        return next(params for method, params in reversed(self.history)
                    if method in ("sendMessage", "editMessageText") and params["chat_id"] == actor)


class FakeProvider:
    def __init__(self):
        self.creations = []
        self.paid = set()

    def create(self, body, claim):
        self.creations.append((body, claim))
        return {"code": 0, "data": {"number": str(claim), "paymentUrlWeb": self.link(claim)}}

    @staticmethod
    def link(claim):
        return f"https://example.invalid/test/{claim}"

    def status(self, number):
        return {"number": number, "status": 10 if number in self.paid else 0, "interval": 1}


class TelegramTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.tg_path = self.directory / "telegram.sqlite3"
        self.db_path = self.directory / "billing.sqlite3"
        self.now = datetime(2026, 11, 28, 14, tzinfo=timezone.utc).timestamp()
        self.api, self.provider = FakeTelegram(), FakeProvider()
        self.staff = Staff(trainer=TRAINER, owner=OWNER, manager=MANAGER, admin=OWNER)
        self.restart()
        self.uid = 0

    def restart(self, **options):
        self.billing = Billing(self.db_path, clock=lambda: self.now, staff=self.staff, provider=self.provider,
                               **options)
        self.bot = TelegramBot(Chat(self.billing), self.api, self.tg_path, clock=lambda: self.now)

    def update(self, actor, *, text=None, button_key=None, chat_type="private", chat_id=None):
        self.uid += 1
        user = {"id": actor, "is_bot": False}
        message = {"message_id": 11, "chat": {"type": chat_type, "id": actor if chat_id is None else chat_id}}
        if button_key is None:
            return {"update_id": self.uid, "message": {**message, "text": text, "from": user}}
        return {"update_id": self.uid, "callback_query": {"id": str(self.uid), "from": user,
                                                          "data": button_key, "message": message}}

    def send(self, actor, text):
        event = self.update(actor, text=text)
        self.bot.process_update(event)
        return event

    def buttons(self, actor):
        return [option for row in self.api.last(actor)["reply_markup"]["inline_keyboard"] for option in row]

    def button_key(self, actor, label):
        return next(option["callback_data"] for option in self.buttons(actor)
                    if option["text"] == label and "callback_data" in option)

    def click(self, actor, label):
        event = self.update(actor, button_key=self.button_key(actor, label))
        self.bot.process_update(event)
        return event

    def menu(self, actor):
        self.send(actor, "/start")

    def bill(self, actor, amount=340):
        self.menu(actor)
        self.click(actor, "Новый счёт")
        self.click(actor, rubles(amount * 100))
        self.click(actor, "Без пометки")
        self.click(actor, "Получить ссылку")

    def test_old_price_buttons_and_forms_cannot_select_a_new_price_after_restart(self):
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        legacy = self.button_key(TRAINER, "340 ₽")
        with connection(self.tg_path, write=True) as db:
            spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (legacy,)).fetchone()[0])
            spec["action"] = "price"
            spec["params"]["variant"] = "1"
            db.execute("UPDATE telegram_buttons SET spec=? WHERE token=?", (json.dumps(spec), legacy))
        self.restart()
        self.bot.process_update(self.update(TRAINER, button_key=legacy))
        self.assertIn("Действие не выполнено", self.api.last(TRAINER)["text"])
        self.assertIsNone(self.billing.details(TRAINER, 1)[0]["amount"])

        self.staff = Staff(TRAINER, OWNER, MANAGER, OWNER, trainer_name="Учебная роль",
                           trainer_report_name="учебного тренера")
        self.restart(invoice=InvoiceSettings((11111, 22222), "Первое учебное назначение"))
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        removed = self.button_key(TRAINER, "11 111 ₽")
        with connection(self.tg_path) as db:
            spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (removed,)).fetchone()[0])
        self.assertEqual(spec["action"], "invoice_price")
        self.click(TRAINER, "22 222 ₽")

        self.restart(invoice=InvoiceSettings((33333, 44444), "Второе учебное назначение"))
        self.send(TRAINER, "Пометка из старой формы")
        self.assertIn("Действие не выполнено", self.api.last(TRAINER)["text"])
        self.bot.process_update(self.update(TRAINER, button_key=removed))
        self.assertIn("Действие не выполнено", self.api.last(TRAINER)["text"])
        self.assertEqual(self.provider.creations, [])
        with connection(self.db_path) as db:
            self.assertEqual([tuple(row) for row in db.execute("SELECT amount,description FROM orders ORDER BY id")],
                             [(None, DESCRIPTION), (None, "Первое учебное назначение")])

        self.bill(TRAINER, amount=33333)
        self.assertEqual([(body["amount"], body["description"]) for body, _ in self.provider.creations],
                         [("33333.00", "Второе учебное назначение")])
        self.assertEqual(Chat(self.billing).role_names()[TRAINER], "Учебная роль")
        self.assertIn("по ссылкам учебного тренера", self.billing.report("2026-11"))

    def test_confirmation_shows_full_purpose_and_rejects_an_oversized_draft(self):
        prefix, suffix = "Ссылка: ", " · Конец назначения"
        description = prefix + "Я" * (MAX_DESCRIPTION_LENGTH - len(prefix + suffix)) + suffix
        with self.assertRaisesRegex(ValueError, "назначение платежа"):
            InvoiceSettings((375,), description + "Я")
        self.restart(invoice=InvoiceSettings((375,), description))
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "375 ₽")
        note = "Я" * 80
        self.send(TRAINER, note)
        text = self.api.last(TRAINER)["text"]
        self.assertIn(description, text)
        self.assertLessEqual(len(text.encode("utf-16-le")) // 2, 4096)
        self.click(TRAINER, "Получить ссылку")
        self.assertEqual(self.provider.creations[0][0]["description"], description)

        self.provider.paid.add(str(self.provider.creations[0][1]))
        self.billing.sync()
        self.menu(OWNER)
        self.click(OWNER, "Все счета")
        label = next(b["text"] for b in self.buttons(OWNER) if "Счёт №1" in b["text"])
        self.assertTrue(label.startswith("✅ Счёт №1 · 375 ₽ · Я"))
        self.assertLessEqual(len(label), 80)
        self.click(OWNER, label)
        text = self.api.last(OWNER)["text"]
        self.assertIn(f"Пометка: {note}", text)
        for line in ("Оплата: Оплачено", "Номер LIFE PAY:", "Выставлен", "Чек: Требует сверки"):
            self.assertIn(line, text)
        self.click(OWNER, "Чек сверен")
        self.assertIn("Чек: Проверен администратором", self.api.last(OWNER)["text"])

        self.click(TRAINER, "В меню")
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "375 ₽")
        self.click(TRAINER, "Без пометки")
        confirmation = self.button_key(TRAINER, "Получить ссылку")
        with connection(self.db_path, write=True) as db:
            db.execute("UPDATE orders SET description=? WHERE id=2", (description + "Я",))
        self.restart(invoice=InvoiceSettings((375,), description))
        self.bot.process_update(self.update(TRAINER, button_key=confirmation))
        self.assertEqual(len(self.provider.creations), 1)
        self.assertEqual(self.billing.details(TRAINER, 2)[1], [])

    def test_legacy_confirmation_only_opens_a_fresh_card_after_restart(self):
        description = "Начало назначения " + "Я" * 1500 + " Конец назначения"
        invoice = InvoiceSettings((375,), description)
        self.restart(invoice=invoice)
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "375 ₽")
        self.click(TRAINER, "Без пометки")
        old_button = self.button_key(TRAINER, "Получить ссылку")
        with connection(self.tg_path, write=True) as db:
            spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (old_button,)).fetchone()[0])
            spec["params"]["generation"] = 0
            db.execute("UPDATE telegram_buttons SET spec=? WHERE token=?", (json.dumps(spec), old_button))

        self.restart(invoice=invoice)
        old_update = self.update(TRAINER, button_key=old_button)
        self.bot.process_update(old_update)
        self.assertEqual(self.provider.creations, [])
        self.assertIn(description, self.api.last(TRAINER)["text"])
        new_button = self.button_key(TRAINER, "Получить ссылку")
        self.assertNotEqual(new_button, old_button)
        self.click(TRAINER, "Получить ссылку")
        self.bot.process_update(old_update)
        self.assertEqual([body["description"] for body, _ in self.provider.creations], [description])

    def test_pending_invoice_card_invalidates_confirmation_when_replayed_paused(self):
        invoice = InvoiceSettings((375,), "Учебная услуга " + "Я" * 1500)
        self.restart(invoice=invoice)
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "375 ₽")
        self.api.failure = TelegramAPIError(502)
        with self.assertRaises(TelegramAPIError):
            self.click(TRAINER, "Без пометки")
        button_key = self.button_key(TRAINER, "Получить ссылку")
        self.restart(invoice=invoice, issuance_paused=True)
        self.bot.deliver_pending()
        self.assertNotIn("Получить ссылку", [option["text"] for option in self.buttons(TRAINER)])
        self.restart(invoice=invoice)
        self.bot.process_update(self.update(TRAINER, button_key=button_key))
        self.assertEqual(self.provider.creations, [])
        self.menu(TRAINER)
        self.click(TRAINER, next(option["text"] for option in self.buttons(TRAINER) if "Счёт №1" in option["text"]))
        self.assertIn(invoice.description, self.api.last(TRAINER)["text"])
        self.click(TRAINER, "Получить ссылку")
        self.assertEqual([body["description"] for body, _ in self.provider.creations], [invoice.description])

    def test_confirmation_from_failed_delivery_only_reopens_a_fresh_card(self):
        invoice = InvoiceSettings((375,), "Учебное назначение " + "Я" * 1500)
        self.restart(invoice=invoice)
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "375 ₽")
        self.api.failure = TelegramAPIError(502)
        with self.assertRaises(TelegramAPIError):
            self.click(TRAINER, "Без пометки")
        pending = self.button_key(TRAINER, "Получить ссылку")
        self.restart(invoice=invoice)
        self.bot.process_update(self.update(TRAINER, button_key=pending))
        self.assertEqual(self.provider.creations, [])
        self.assertIn(invoice.description, self.api.last(TRAINER)["text"])
        self.assertNotEqual(self.button_key(TRAINER, "Получить ссылку"), pending)
        self.click(TRAINER, "Получить ссылку")
        self.assertEqual([body["description"] for body, _ in self.provider.creations], [invoice.description])

    def test_equal_card_text_does_not_keep_confirmation_without_approval(self):
        invoice = InvoiceSettings((375,), "Оплата: К подтверждению")
        approval = ApprovedIssue("fixture-equal-text", TRAINER, 375)
        self.restart(invoice=invoice, issuance_paused=True, approved_issue=approval)
        self.menu(TRAINER)
        self.api.failure = TelegramAPIError(502)
        with self.assertRaises(TelegramAPIError):
            self.click(TRAINER, "Согласованный счёт · 375 ₽")
        button_key = self.button_key(TRAINER, "Получить ссылку")
        text = self.api.last(TRAINER)["text"]
        self.restart(invoice=invoice, issuance_paused=True)
        self.bot.deliver_pending()
        self.assertEqual(self.api.last(TRAINER)["text"], text)
        self.assertNotIn("Получить ссылку", [option["text"] for option in self.buttons(TRAINER)])
        self.restart(invoice=invoice, issuance_paused=True, approved_issue=approval)
        self.bot.process_update(self.update(TRAINER, button_key=button_key))
        self.assertEqual(self.provider.creations, [])

    def test_delivery_attestation_from_previous_release_requires_fresh_confirmation(self):
        approval = ApprovedIssue("fixture-legacy-delivery", TRAINER, 375)
        invoice = InvoiceSettings((375,), "Оплата: К подтверждению")
        self.restart(invoice=invoice, issuance_paused=True, approved_issue=approval)
        self.menu(TRAINER)
        self.click(TRAINER, "Согласованный счёт · 375 ₽")
        old_button = self.button_key(TRAINER, "Получить ссылку")
        with connection(self.tg_path, write=True) as db:
            spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (old_button,)).fetchone()[0])
            spec["presented"] = True
            db.execute("UPDATE telegram_buttons SET spec=? WHERE token=?", (json.dumps(spec), old_button))
        self.restart(invoice=invoice, issuance_paused=True, approved_issue=approval)
        self.bot.process_update(self.update(TRAINER, button_key=old_button))
        self.assertEqual(self.provider.creations, [])
        self.assertNotEqual(self.button_key(TRAINER, "Получить ссылку"), old_button)
        self.click(TRAINER, "Получить ссылку")
        self.assertEqual(len(self.provider.creations), 1)

    def test_back_from_date_reconciliation_keeps_the_selected_payment(self):
        self.bill(TRAINER)
        self.provider.paid.add(str(self.provider.creations[0][1]))
        self.billing.sync()
        with connection(self.db_path, write=True) as db:
            db.execute("""INSERT INTO attempts(order_id, active, number, state, code, confirmed_at, expires)
                          VALUES(1, 0, 'later-test', 'paid', 10, ?, ?)""",
                       (int(self.now), int(self.now) + 600))
        self.menu(OWNER)
        self.click(OWNER, "Все счета")
        self.click(OWNER, "✅ Счёт №1 · 340 ₽")
        self.click(OWNER, "Чек · 1")
        self.click(OWNER, "Сверить дату платежа")
        self.click(OWNER, "‹ Назад")
        self.assertIn("Номер LIFE PAY: 1", self.api.last(OWNER)["text"])
        self.click(OWNER, "Чек сверен")
        with connection(self.db_path) as db:
            self.assertEqual([tuple(row) for row in db.execute("SELECT number,receipt FROM attempts ORDER BY id")],
                             [("1", "manual_ok"), ("later-test", "pending")])

    def test_legacy_receipt_button_opens_paid_attempt_before_marking(self):
        invoice = InvoiceSettings((375,), "Учебная услуга " + "Я" * 1500)
        self.restart(invoice=invoice)
        self.bill(TRAINER, amount=375)
        self.provider.paid.add(str(self.provider.creations[0][1]))
        self.billing.sync()
        self.menu(OWNER)
        self.click(OWNER, "Все счета")
        self.click(OWNER, "✅ Счёт №1 · 375 ₽")
        old_button = self.button_key(OWNER, "Чек сверен")
        with connection(self.tg_path, write=True) as db:
            spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (old_button,)).fetchone()[0])
            spec["params"]["previous_receipt"] = "pending"
            db.execute("UPDATE telegram_buttons SET spec=? WHERE token=?", (json.dumps(spec), old_button))
        self.restart(invoice=invoice)
        self.bot.process_update(self.update(OWNER, button_key=old_button))
        self.assertIn("Чек: Требует сверки", self.api.last(OWNER)["text"])
        self.assertIn("Номер LIFE PAY:", self.api.last(OWNER)["text"])
        self.assertNotEqual(self.button_key(OWNER, "Чек сверен"), old_button)
        self.click(OWNER, "Чек сверен")
        self.assertIn("Чек: Проверен администратором", self.api.last(OWNER)["text"])

    def test_large_prices_reconcile_and_sum_exactly(self):
        amount = (2**63 - 1) // 100
        self.restart(invoice=InvoiceSettings((amount,), "Учебное назначение"))
        for _ in range(2):
            self.bill(TRAINER, amount=amount)
            self.provider.paid.add(str(self.provider.creations[-1][1]))
        self.billing.sync()
        self.assertEqual(field_value("amount", str(amount)), f"{amount}.00")
        self.assertIn(rubles(amount * 200), self.billing.report("2026-11"))

    def test_approved_issue_in_telegram_keeps_other_issuers_and_old_buttons_paused(self):
        self.billing.set_issuer(OWNER, OTHER, True)
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "875 ₽")
        self.click(TRAINER, "Без пометки")
        old_confirmation = self.button_key(TRAINER, "Получить ссылку")
        self.menu(OTHER)
        old_new = self.button_key(OTHER, "Новый счёт")

        approval = ApprovedIssue("first-approved", TRAINER, 875)
        options = dict(issuance_paused=True, approved_issue=approval)
        self.restart(**options)
        self.bot.process_update(self.update(TRAINER, button_key=old_confirmation))
        self.bot.process_update(self.update(OTHER, button_key=old_new))
        self.menu(OTHER)
        self.assertEqual([item["text"] for item in self.buttons(OTHER)], ["Мои счета", "❓ Помощь"])
        self.assertEqual(self.provider.creations, [])
        with self.assertRaises(Denied):
            self.bot.call_chat(OTHER, "approved_issue", {"reference": approval.reference})

        self.menu(TRAINER)
        approved_new = self.button_key(TRAINER, "Согласованный счёт · 875 ₽")
        self.bot.process_update(self.update(OTHER, button_key=approved_new))
        self.bot.process_update(self.update(TRAINER, button_key=approved_new))
        self.assertIn("875 ₽", self.api.last(TRAINER)["text"])
        self.assertIn(DESCRIPTION, self.api.last(TRAINER)["text"])
        self.assertEqual(self.order_count(), 2)
        with self.assertRaises(Denied):
            self.bot.call_chat(TRAINER, "price", {"order_id": 2, "variant": "1"})
        confirmation = self.click(TRAINER, "Получить ссылку")
        self.assertIn("Ссылка для клиента", self.api.last(TRAINER)["text"])
        self.restart(**options)
        self.bot.process_update(confirmation)
        self.menu(TRAINER)
        self.click(TRAINER, "Согласованный счёт · 875 ₽")
        self.assertNotIn("Получить ссылку", [item["text"] for item in self.buttons(TRAINER)])
        self.assertEqual([body["amount"] for body, _ in self.provider.creations], ["875.00"])
        self.assertEqual(self.order_count(), 2)
        self.restart(issuance_paused=True)
        with self.assertRaises(ValueError):
            self.bot.call_chat(TRAINER, "copy", {"order_id": 2})
        self.restart()
        self.assertEqual(self.bot.call_chat(TRAINER, "copy", {"order_id": 2})["copy"], self.provider.link(1))
        with self.assertRaises(Denied):
            self.bot.call_chat(TRAINER, "confirm", {"order_id": 2})

    def test_confirmation_opened_before_approval_expiry_is_rejected_at_the_deadline(self):
        approval = ApprovedIssue("timed-approval", TRAINER, 875, expires_at="2026-11-28T17:00:01+03:00")
        self.restart(issuance_paused=True, approved_issue=approval)
        self.menu(TRAINER)
        self.click(TRAINER, "Согласованный счёт · 875 ₽")
        confirmation = self.button_key(TRAINER, "Получить ссылку")

        self.now += 1
        self.bot.process_update(self.update(TRAINER, button_key=confirmation))
        self.assertIn("Действие недоступно", self.api.last(TRAINER)["text"])
        self.assertEqual(self.provider.creations, [])
        self.assertEqual(self.billing.details(TRAINER, 1)[1], [])
        self.menu(TRAINER)
        self.assertNotIn("Согласованный счёт · 875 ₽", [item["text"] for item in self.buttons(TRAINER)])
        card = self.bot.call_chat(TRAINER, "open", {"order_id": 1})
        self.assertIn("Срок согласованной выдачи истёк.", card["text"])
        self.assertNotIn("confirm", [option["action"] for option in card["buttons"]])

    def test_old_confirmation_cannot_use_a_changed_deadline_after_restart(self):
        opened_at = self.now
        for order_id, changed_deadline in enumerate((None, "2026-11-28T17:05:00+03:00"), start=1):
            with self.subTest(expires_at=changed_deadline):
                self.now = opened_at
                reference = f"timed-approval-{order_id}"
                approval = ApprovedIssue(reference, TRAINER, 875, expires_at="2026-11-28T17:00:01+03:00")
                self.restart(issuance_paused=True, approved_issue=approval)
                self.menu(TRAINER)
                self.click(TRAINER, "Согласованный счёт · 875 ₽")
                confirmation = self.button_key(TRAINER, "Получить ссылку")

                self.now += 2
                changed = ApprovedIssue(reference, TRAINER, 875, expires_at=changed_deadline)
                self.restart(issuance_paused=True, approved_issue=changed)
                self.bot.process_update(self.update(TRAINER, button_key=confirmation))
                self.assertIn("Действие недоступно", self.api.last(TRAINER)["text"])
                self.assertEqual(self.billing.details(TRAINER, order_id)[1], [])
                self.assertEqual(self.provider.creations, [])
                self.menu(TRAINER)
                self.assertNotIn("Согласованный счёт · 875 ₽", [item["text"] for item in self.buttons(TRAINER)])

    def order_count(self):
        with connection(self.db_path) as db:
            return db.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

    def test_trainer_ten_prices_copy_and_report_for_both_roles(self):
        for i, amount in enumerate(AMOUNTS, 1):
            with self.subTest(price=amount):
                self.menu(TRAINER)
                self.click(TRAINER, "Новый счёт")
                labels = [button["text"] for button in self.buttons(TRAINER) if button["text"].endswith("₽")]
                self.assertEqual(labels, [rubles(n * 100) for n in AMOUNTS])
                self.send(TRAINER, "1234")
                self.assertIn("Выберите сумму кнопкой.", self.api.last(TRAINER)["text"])
                self.assertEqual(self.order_count(), i)
                self.click(TRAINER, rubles(amount * 100))
                self.assertEqual(len(self.provider.creations), i - 1)
                note = "Персональная тренировка" if i == 1 else ""
                if note:
                    self.restart()
                    self.send(TRAINER, note)
                    self.assertIn(note, self.api.last(TRAINER)["text"])
                else:
                    self.click(TRAINER, "Без пометки")
                self.assertIn(rubles(amount * 100), self.api.last(TRAINER)["text"])
                self.assertIn(DESCRIPTION, self.api.last(TRAINER)["text"])
                self.click(TRAINER, "Получить ссылку")
                body, claim = self.provider.creations[-1]
                self.assertEqual(body, {"amount": f"{amount}.00", "method": "sbp", "description": DESCRIPTION,
                                        "send_sms": False, "ttl": 60})
                clipboard = next(option for option in self.buttons(TRAINER) if option["text"] == "Скопировать ссылку")
                self.assertEqual(clipboard, {"text": "Скопировать ссылку",
                                             "copy_text": {"text": self.provider.link(claim)}})
                self.assertIn(self.provider.link(claim), self.api.last(TRAINER)["text"])
                self.provider.paid.add(str(claim))
                self.billing.poll()
                self.click(TRAINER, "Обновить статус")
                self.assertIn("Оплачено", self.api.last(TRAINER)["text"])
        for actor in (OWNER, MANAGER):
            self.menu(actor)
            self.click(actor, "Отчёт за месяц")
            self.assertIn("57 715 ₽", self.api.last(actor)["text"])
            self.click(actor, "Выбрать другой месяц")
            self.assertEqual(len([row for row in self.api.last(actor)["reply_markup"]["inline_keyboard"] if len(row) == 3]), 4)
            self.click(actor, "Ноябрь")
            self.assertIn("57 715 ₽", self.api.last(actor)["text"])

    def test_report_keyboard_lists_all_pages_without_payment_links(self):
        for _ in range(11):
            self.bill(TRAINER)
        for viewer in (OWNER, MANAGER):
            self.menu(viewer)
            self.click(viewer, "Отчёт за месяц")
            first = self.api.last(viewer)["text"]
            self.assertIn("Страница 1 из 2", first)
            self.assertEqual(first.count("Счёт №"), 10)
            self.assertNotIn("Ожидает оплаты", first)
            self.assertEqual(first.count("🕒"), 10)
            self.assertNotIn("https://", first)
            self.click(viewer, "Стр. 2 ›")
            self.assertIn("Страница 2 из 2", self.api.last(viewer)["text"])
            self.assertIn("Счёт №1", self.api.last(viewer)["text"])
            self.assertNotIn("ⓘ Значки", str(self.buttons(viewer)))
            self.click(viewer, "❓ Помощь")
            self.assertIn("основного Менеджера", self.api.last(viewer)["text"])
            self.assertIn("по Москве", self.api.last(viewer)["text"])
            self.assertNotIn("📝", self.api.last(viewer)["text"])
            self.assertIn("🕒  Ожидает оплаты", self.api.last(viewer)["text"])
            self.click(viewer, "К отчёту")
            self.click(viewer, "Обновить")
            self.assertIn("Страница 2 из 2", self.api.last(viewer)["text"])
            self.click(viewer, "‹ Стр. 1")
            self.assertEqual(self.api.last(viewer)["text"], first)

    def first_bill(self, actor):
        return next(b["text"] for b in self.buttons(actor) if "Счёт №" in b["text"])

    def test_trainer_can_open_a_recent_bill_directly_from_start(self):
        for _ in range(4):
            self.bill(TRAINER)
        self.menu(TRAINER)
        self.assertIn("Последние счета", self.api.last(TRAINER)["text"])
        recent = [b["text"] for b in self.buttons(TRAINER) if "Счёт №" in b["text"]]
        self.assertEqual(len(recent), 3)
        self.assertIn("Счёт №4", recent[0])
        self.click(TRAINER, recent[0])
        self.assertIn("Ожидает оплаты", self.api.last(TRAINER)["text"])
        self.click(TRAINER, "В меню")
        self.click(TRAINER, "Мои счета")
        self.assertEqual(len([b for b in self.buttons(TRAINER) if "Счёт №" in b["text"]]), 4)

    def test_back_keeps_order_page_and_returns_to_amounts_from_note(self):
        for _ in range(10):
            self.bill(TRAINER)
        self.menu(TRAINER)
        self.click(TRAINER, "Мои счета")
        self.click(TRAINER, "Все месяцы ▾")
        self.click(TRAINER, "Ноябрь")
        self.click(TRAINER, "Стр. 2 ›")
        self.assertIn("9–10 из 10", self.api.last(TRAINER)["text"])
        wanted = self.first_bill(TRAINER)
        self.assertIn("Счёт №", wanted)
        self.assertTrue(wanted.startswith("🕒 "))
        self.assertNotIn("ⓘ Значки", str(self.buttons(TRAINER)))
        self.click(TRAINER, "❓ Помощь")
        self.assertIn("месяц выставления", self.api.last(TRAINER)["text"])
        self.assertIn("📝  Черновик", self.api.last(TRAINER)["text"])
        self.click(TRAINER, "К списку счетов")
        self.assertEqual(self.first_bill(TRAINER), wanted)
        self.assertIn("Счёт №", wanted)
        self.assertTrue(wanted.startswith("🕒 "))
        self.click(TRAINER, "❓ Помощь")
        self.click(TRAINER, "К списку счетов")
        self.assertEqual(self.first_bill(TRAINER), wanted)
        self.click(TRAINER, wanted)
        self.click(TRAINER, "К списку счетов")
        self.assertEqual(self.first_bill(TRAINER), wanted)
        self.click(TRAINER, "Ноябрь 2026 ▾")
        self.click(TRAINER, "Изменить год")
        self.click(TRAINER, "2025")
        self.click(TRAINER, "Декабрь")
        self.assertIn("За этот месяц счетов нет.", self.api.last(TRAINER)["text"])
        self.click(TRAINER, "❓ Помощь")
        self.click(TRAINER, "К списку счетов")
        self.assertIn("Декабрь 2025 ▾", str(self.buttons(TRAINER)))
        self.click(TRAINER, "Декабрь 2025 ▾")
        self.click(TRAINER, "Все месяцы")
        self.assertIn("1–8 из 10", self.api.last(TRAINER)["text"])
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "340 ₽")
        self.click(TRAINER, "‹ Назад")
        self.assertIn("875 ₽", [option["text"] for option in self.buttons(TRAINER)])

    def test_year_and_month_have_separate_keyboards_and_preserve_report(self):
        self.menu(MANAGER)
        self.click(MANAGER, "Отчёт за месяц")
        original = self.api.last(MANAGER)["text"]
        self.click(MANAGER, "Выбрать другой месяц")
        self.assertIn("Месяц отчёта · 2026", self.api.last(MANAGER)["text"])
        self.assertFalse(any(o["text"].isdigit() for o in self.buttons(MANAGER)))
        self.click(MANAGER, "Изменить год")
        self.assertIn("Год отчёта", self.api.last(MANAGER)["text"])
        self.assertNotIn("Ноябрь", [o["text"] for o in self.buttons(MANAGER)])
        self.click(MANAGER, "2025")
        self.assertIn("Месяц отчёта · 2025", self.api.last(MANAGER)["text"])
        self.click(MANAGER, "К отчёту")
        self.assertEqual(self.api.last(MANAGER)["text"], original)
        self.click(MANAGER, "Выбрать другой месяц")
        self.click(MANAGER, "Изменить год")
        self.click(MANAGER, "2025")
        self.click(MANAGER, "Декабрь")
        self.assertIn("Декабрь 2025", self.api.last(MANAGER)["text"])

    def test_year_and_month_have_separate_keyboards_and_preserve_report(self):
        self.menu(MANAGER)
        self.click(MANAGER, "Отчёт за месяц")
        original = self.api.last(MANAGER)["text"]
        self.click(MANAGER, "Выбрать другой месяц")
        self.assertIn("Месяц отчёта · 2026", self.api.last(MANAGER)["text"])
        self.assertFalse(any(o["text"].isdigit() for o in self.buttons(MANAGER)))
        self.click(MANAGER, "Изменить год")
        self.assertIn("Год отчёта", self.api.last(MANAGER)["text"])
        self.assertNotIn("Ноябрь", [o["text"] for o in self.buttons(MANAGER)])
        self.click(MANAGER, "2025")
        self.assertIn("Месяц отчёта · 2025", self.api.last(MANAGER)["text"])
        self.click(MANAGER, "К отчёту")
        self.assertEqual(self.api.last(MANAGER)["text"], original)
        self.click(MANAGER, "Выбрать другой месяц")
        self.click(MANAGER, "Изменить год")
        self.click(MANAGER, "2025")
        self.click(MANAGER, "Декабрь")
        self.assertIn("Декабрь 2025", self.api.last(MANAGER)["text"])

    def test_access_menu_keeps_roles_and_only_active_extra_ids(self):
        self.staff = Staff(TRAINER, OWNER, MANAGER, OWNER, trainer_name="Учебная роль")
        self.restart()
        for user_id in range(OTHER, OTHER + 50):
            self.billing.set_issuer(OWNER, user_id, True)
            self.billing.set_issuer(OWNER, user_id, False)
        self.billing.set_issuer(OWNER, OTHER + 50, True)
        self.menu(OWNER)
        self.click(OWNER, "Кто может выставлять ссылки")
        self.assertIn("С правом выставления ссылок: 2.", self.api.last(OWNER)["text"])
        self.assertEqual([b["text"] for b in self.buttons(OWNER)], [
            "Отключить · Менеджер", "Разрешить · Администратор / Владелец",
            "Разрешить · Управляющий", f"Отключить · ID {OTHER + 50}",
            "Разрешить по Telegram ID", "Отключить по Telegram ID", "❓ Помощь", "В меню",
        ])
        self.click(OWNER, "Отключить · Менеджер")
        self.assertIn("Разрешить · Менеджер", [b["text"] for b in self.buttons(OWNER)])
        self.assertIn("С правом выставления ссылок: 1.", self.api.last(OWNER)["text"])

    def test_private_identity_and_other_staff_access_survive_restart(self):
        self.bot.process_update(self.update(OWNER, text="/start", chat_type="group", chat_id=-1))
        self.bot.process_update(self.update(OWNER, text="/start", chat_id=MANAGER))
        self.assertEqual(self.api.history, [])
        self.menu(OTHER)
        self.assertIn(str(OTHER), self.api.last(OTHER)["text"])
        self.menu(OWNER)
        self.click(OWNER, "Кто может выставлять ссылки")
        self.assertTrue(any("Владелец" in option["text"] and "Администратор" in option["text"]
                            for option in self.buttons(OWNER)))
        button_key = self.button_key(OWNER, "Разрешить по Telegram ID")
        self.bot.process_update(self.update(MANAGER, button_key=button_key))
        self.assertIsNone(self.billing.issuer_status(OTHER))
        self.click(OWNER, "Разрешить по Telegram ID")
        self.send(OWNER, "@wrong")
        self.assertIn("только цифры", self.api.last(OWNER)["text"])
        self.restart()
        self.send(OWNER, str(OTHER))
        self.assertIs(self.billing.issuer_status(OTHER), True)
        self.menu(OTHER)
        self.click(OTHER, "Новый счёт")
        self.click(OTHER, "340 ₽")
        self.click(OTHER, "Без пометки")
        stale = self.button_key(OTHER, "Получить ссылку")
        self.click(OWNER, "Отключить по Telegram ID")
        self.send(OWNER, str(OTHER))
        self.restart()
        self.assertIs(self.billing.issuer_status(OTHER), False)
        self.bot.process_update(self.update(OTHER, button_key=stale))
        self.assertEqual(self.provider.creations, [])
        self.assertIn(f"Ваш Telegram ID — {OTHER}", self.api.last(OTHER)["text"])
        self.menu(OTHER)
        self.assertEqual([option["text"] for option in self.buttons(OTHER)],
                         ["Скопировать Telegram ID", "🔄 Проверить доступ"])
        self.click(OTHER, "🔄 Проверить доступ")
        self.assertIn("Доступ пока не предоставлен.", self.api.last(OTHER)["text"])
        self.assertNotIn(f"Разрешить · ID {OTHER}", [b["text"] for b in self.buttons(OWNER)])
        self.click(OWNER, "Разрешить по Telegram ID")
        self.send(OWNER, str(OTHER))
        self.click(OTHER, "🔄 Проверить доступ")
        self.click(OTHER, "Мои счета")
        self.assertIn("340 ₽", self.first_bill(OTHER))
        self.assertEqual(self.billing.orders(OTHER)[0]["trainer"], OTHER)

    def test_update_callback_and_ambiguous_delivery_do_not_repeat_effects(self):
        self.menu(TRAINER)
        new = self.button_key(TRAINER, "Новый счёт")
        event = self.update(TRAINER, button_key=new)
        self.api.failure = TelegramAPIError(None)
        with self.assertRaises(TelegramAPIError):
            self.bot.process_update(event)
        self.assertEqual(self.order_count(), 1)
        self.restart()
        self.bot.deliver_pending()
        self.bot.process_update(event)
        self.bot.process_update(self.update(TRAINER, button_key=new))
        self.assertEqual(self.order_count(), 1)
        self.click(TRAINER, "340 ₽")
        self.click(TRAINER, "Без пометки")
        confirm = self.button_key(TRAINER, "Получить ссылку")
        event = self.update(TRAINER, button_key=confirm)
        with patch.object(self.bot, "render", side_effect=RuntimeError("after billing commitment")):
            with self.assertRaises(RuntimeError):
                self.bot.process_update(event)
        self.restart()
        self.bot.process_update(event)
        self.bot.process_update(self.update(TRAINER, button_key=confirm))
        self.assertEqual(len(self.provider.creations), 1)

    def test_new_is_idempotent_even_if_transport_transaction_never_commits(self):
        self.menu(TRAINER)
        new = self.button_key(TRAINER, "Новый счёт")
        event = self.update(TRAINER, button_key=new)
        with patch.object(self.bot, "render", side_effect=RuntimeError("before transport commit")):
            with self.assertRaises(RuntimeError):
                self.bot.process_update(event)
        self.assertEqual(self.order_count(), 1)
        self.restart()
        self.bot.process_update(event)
        self.assertEqual(self.order_count(), 1)
        self.now += BUTTON_TTL + 1
        self.bot.process_update(self.update(TRAINER, button_key=new))
        self.assertEqual(self.order_count(), 1)

    def test_admin_reconciliation_fields_and_stale_text(self):
        self.bill(TRAINER)
        self.menu(OWNER)
        self.click(OWNER, "Все счета")
        self.click(OWNER, self.first_bill(OWNER))
        self.assertNotIn("Скопировать ссылку", [option["text"] for option in self.buttons(OWNER)])
        self.assertNotIn(self.provider.link(1), self.api.last(OWNER)["text"])
        self.provider.paid.add("1")
        self.now += 60
        self.billing.poll()
        self.menu(OWNER)
        self.click(OWNER, "Все счета")
        self.click(OWNER, self.first_bill(OWNER))
        self.assertNotIn("Скопировать ссылку", [option["text"] for option in self.buttons(OWNER)])
        self.click(OWNER, "Сверить дату платежа")
        self.send(OWNER, "340,00")
        self.assertIn("часовым поясом", self.api.last(OWNER)["text"])
        self.send(OWNER, "2026-11-28T17:00:30")
        self.assertIn("вместе с часовым поясом", self.api.last(OWNER)["text"])
        self.restart()
        self.send(OWNER, "2026-11-28 17:00:30+03:00")
        _, attempts = self.billing.details(OWNER, 1)
        self.assertEqual(attempts[0]["paid_at"], int(self.now - 30))
        self.click(OWNER, "Чек сверен")
        self.menu(TRAINER)
        self.click(TRAINER, "Мои счета")
        self.click(TRAINER, self.first_bill(TRAINER))
        self.assertIn("Чек: Проверен администратором", self.api.last(TRAINER)["text"])

    def prepare_interrupted_confirmation(self):
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "340 ₽")
        self.click(TRAINER, "Без пометки")
        self.api.failure = TelegramAPIError(None)
        with self.assertRaises(TelegramAPIError):
            self.click(TRAINER, "Получить ссылку")

    def test_ambiguous_send_message_is_not_repeated_after_restart(self):
        event = self.update(TRAINER, text="/start")
        self.api.failure = TelegramAPIError(None)
        with self.assertRaises(TelegramAPIError):
            self.bot.process_update(event)
        self.restart()
        self.bot.deliver_pending()
        self.bot.process_update(event)
        self.assertEqual(len([call for call in self.api.history if call[0] == "sendMessage"]), 1)
        self.menu(TRAINER)
        self.assertIn("Новый счёт", [button["text"] for button in self.buttons(TRAINER)])

    def test_stale_access_button_cannot_overwrite_newer_owner_decision(self):
        self.menu(OWNER)
        self.click(OWNER, "Кто может выставлять ссылки")
        old_token = next(option["callback_data"] for option in self.buttons(OWNER)
                         if option["text"].startswith("Отключить · Менеджер"))
        self.billing.set_issuer(OWNER, TRAINER, False)
        self.billing.set_issuer(OWNER, TRAINER, True)
        self.restart()
        self.bot.process_update(self.update(OWNER, button_key=old_token))
        self.assertTrue(self.billing.issuer_status(TRAINER))

    def test_cancel_invalidates_stale_confirmation_through_restart(self):
        self.menu(TRAINER)
        self.click(TRAINER, "Новый счёт")
        self.click(TRAINER, "340 ₽")
        self.click(TRAINER, "Без пометки")
        button_key = self.button_key(TRAINER, "Получить ссылку")
        self.send(TRAINER, "/cancel")
        self.restart()
        self.bot.process_update(self.update(TRAINER, button_key=button_key))
        self.assertEqual(self.provider.creations, [])
        self.click(TRAINER, "Мои счета")
        self.click(TRAINER, self.first_bill(TRAINER))
        self.click(TRAINER, "Получить ссылку")
        self.assertEqual(len(self.provider.creations), 1)

    def test_retry_confirmation_rechecks_access_and_link_is_absent_from_state(self):
        self.prepare_interrupted_confirmation()
        with connection(self.tg_path) as db:
            pending = db.execute("SELECT reply FROM telegram_updates WHERE reply IS NOT NULL").fetchone()[0]
        self.assertNotIn(self.provider.link(1), pending)
        self.billing.set_issuer(OWNER, TRAINER, False)
        self.restart()
        self.bot.deliver_pending()
        self.assertIn(f"Ваш Telegram ID — {TRAINER}", self.api.last(TRAINER)["text"])
        self.assertNotIn(self.provider.link(1), self.api.last(TRAINER)["text"])
        self.assertNotIn("Скопировать ссылку", [option["text"] for option in self.buttons(TRAINER)])
        self.assertNotIn("Ожидает оплаты", self.api.last(TRAINER)["text"])
        self.assertNotIn("Обновить статус", [option["text"] for option in self.buttons(TRAINER)])

    def test_retry_confirmation_renders_paid_status_instead_of_stale_link(self):
        self.prepare_interrupted_confirmation()
        self.provider.paid.add("1")
        self.billing.poll()
        self.restart()
        self.bot.deliver_pending()
        self.assertIn("Оплачено", self.api.last(TRAINER)["text"])
        self.assertNotIn(self.provider.link(1), self.api.last(TRAINER)["text"])
        self.assertFalse(any("copy_text" in option for option in self.buttons(TRAINER)))

    def test_open_active_own_bill_and_long_link(self):
        url = "https://example.invalid/" + "a" * 260
        with patch.object(self.provider, "link", return_value=url):
            self.bill(TRAINER)
        self.click(TRAINER, "К списку счетов")
        self.click(TRAINER, self.first_bill(TRAINER))
        self.assertIn(url, self.api.last(TRAINER)["text"])
        self.assertFalse(any("copy_text" in option for option in self.buttons(TRAINER)))
        self.click(TRAINER, "❓ Помощь")
        self.assertIn("из текста", self.api.last(TRAINER)["text"])
        self.assertNotIn(url, self.api.last(TRAINER)["text"])
        self.click(TRAINER, "К счёту")
        self.assertIn(url, self.api.last(TRAINER)["text"])

    def test_pending_field_back_never_prompts_for_a_replaced_form(self):
        self.menu(OWNER)
        for label in ("Кто может выставлять ссылки", "Отключить по Telegram ID", "❓ Помощь"):
            self.click(OWNER, label)
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.click(OWNER, "‹ Назад")
        self.menu(OWNER)
        self.click(OWNER, "Кто может выставлять ссылки")
        self.click(OWNER, "Разрешить по Telegram ID")
        self.restart()
        self.bot.deliver_pending()
        self.assertIn("Разрешить выставлять ссылки", self.api.last(OWNER)["text"])

    def test_retry_of_admin_list_after_role_change_does_not_disclose_orders(self):
        self.bill(TRAINER)
        self.billing.set_issuer(OWNER, OWNER, True)
        self.menu(OWNER)
        event = self.update(OWNER, button_key=self.button_key(OWNER, "Все счета"))
        self.api.failure = TelegramAPIError(None)
        with self.assertRaises(TelegramAPIError):
            self.bot.process_update(event)
        self.staff = Staff(trainer=TRAINER, owner=OWNER, manager=MANAGER, admin=MANAGER)
        self.restart()
        self.bot.deliver_pending()
        self.assertIn("недоступно", self.api.last(OWNER)["text"])
        self.assertFalse(self.buttons(OWNER))

    def test_poller_acknowledges_processed_update_and_accepts_new_epoch(self):
        class PollingTelegram(FakeTelegram):
            def __init__(self, first, second):
                super().__init__()
                self.batches = iter(([first], [], [second]))

            def call(self, method, params):
                if method == "getUpdates":
                    super().call(method, params)
                    try:
                        return next(self.batches)
                    except StopIteration:
                        raise KeyboardInterrupt from None
                return super().call(method, params)

        first = self.update(TRAINER, text="/start")
        first["update_id"] = 700
        second = self.update(OWNER, text="/start")
        api = PollingTelegram(first, second)
        run_polling(self.bot.chat, api, self.tg_path)
        polls = [params for method, params in api.history if method == "getUpdates"]
        self.assertEqual([p.get("offset") for p in polls], [None, 701, None, second["update_id"] + 1])
        self.assertIn("Кто может выставлять ссылки", str(api.last(OWNER)))


if __name__ == "__main__":
    unittest.main()
