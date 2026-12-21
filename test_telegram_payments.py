"""Acceptance through actual Telegram keyboards and the documented LIFE PAY wire schema."""
import json
import tempfile
import unittest
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from unittest.mock import patch

from billing import Billing, Denied, SECOND, SIM
from chat import Chat
from lifepay import LifePay
from pilot import main
from simulator import payment_time
from staff import Staff
from telegram_bot import TelegramBot


class TelegramKeyboard:
    bot_id = "12345"

    def __init__(self):
        self.next_id = 0
        self.messages = {}

    def call(self, method, params):
        if method == "answerCallbackQuery":
            return True
        if method not in ("sendMessage", "editMessageText"):
            raise AssertionError(method)
        message_id = params.get("message_id", self.next_id + 1)
        self.next_id = max(message_id, self.next_id)
        self.messages[params["chat_id"]] = dict(params, message_id=message_id)
        return {"message_id": message_id}


class ClubAcceptance(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.now = payment_time("2026-11-28T10:00:00+03:00")
        self.prices, self.statuses = [], {}
        self.staff = Staff(11001, 11002, 11003, 11002)
        self.api = TelegramKeyboard()
        self.update = 0
        self.trainer = self.staff.trainer

    def bank(self, method, path, body):
        if (method,path) == ("POST","/v1/bill"):
            self.prices.append(body["amount"])
            number = str(82000000 + len(self.prices))
            self.statuses[number] = 15
            self.assertEqual(body["method"],"sbp")
            self.assertIs(body["send_sms"],False)
            self.assertNotIn("customer_email",body)
            return {"code":0,"data":{"number":int(number),"status":15,"interval":2,
                                      "paymentUrlWeb":"https://web.qr.nspk.ru/"+number}}
        self.assertEqual((method,urlsplit(path).path),("GET","/v1/bill/status"))
        number = parse_qs(urlsplit(path).query)["number"][0]
        return {"code":0,"data":{number:{"status":self.statuses[number],"msg":"fixture"}}}

    def emit(self, actor, action, *, click=False):
        self.update += 1
        who = {"id":actor,"is_bot":False,"first_name":"Тест"}
        message = {"chat":{"id":actor,"type":"private"},"message_id":self.update,
                   "date":self.now,"from":who}
        if click:
            message["message_id"] = self.api.messages[actor]["message_id"]
            event = {"callback_query":{"id":str(self.update),"from":who,"message":message,"data":action}}
        else:
            event = {"message":dict(message,text=action)}
        self.bot.process_update(dict(event, update_id=self.update))
        return self.api.messages[actor]

    def press(self, actor, label):
        rows = self.api.messages[actor]["reply_markup"]["inline_keyboard"]
        button = next((b for row in rows for b in row if b["text"] == label), None)
        self.assertIsNotNone(button, str(rows))
        return self.emit(actor,button["callback_data"],click=True)

    def test_ten_telegram_invoices_reach_both_monthly_reports(self):
        self.billing = Billing(self.base/"b.sqlite3", provider=LifePay("fixture", "fixture", transport=self.bank),
                               staff=self.staff, clock=lambda:self.now)
        self.bot = TelegramBot(Chat(self.billing), self.api, self.base/"t.sqlite3", clock=lambda:self.now)
        prices = [340,875,1475,2640,3790,5285,6870,8245,11730,16465]
        with patch("socket.socket.connect",side_effect=AssertionError("No network in acceptance")):
            for price in prices:
                self.emit(self.trainer,"/start")
                self.press(self.trainer,"Новый счёт")
                self.press(self.trainer,f"{price:,} ₽".replace(","," "))
                self.press(self.trainer,"Без пометки")
                msg = self.press(self.trainer,"Получить ссылку")
                url = "https://web.qr.nspk.ru/"+str(82000000+len(self.prices))
                copy = [b for row in msg["reply_markup"]["inline_keyboard"]
                        for b in row if b["text"] == "Скопировать ссылку"]
                self.assertEqual(copy,[{"text":"Скопировать ссылку","copy_text":{"text":url}}])
                self.assertIn(url,msg["text"])
            self.assertEqual(self.prices,[f"{p}.00" for p in prices])
            for n in self.statuses:
                self.statuses[n] = 10
            self.now += 4
            self.billing.poll()
            for actor in (self.staff.owner,self.staff.manager):
                self.emit(actor,"/start")
                msg = self.press(actor,"Отчёт за месяц")
                self.assertIn("Ноябрь 2026 · Оплачено по ссылкам тренера — 57 715 ₽",msg["text"])

    def test_rehearsal_two_equal_invoices_survive_restart_and_count_each_payment(self):
        config = self.base / "config.json"
        config.write_text(json.dumps(dict(trainer_id=self.trainer, owner_id=self.staff.owner,
                                          manager_id=self.staff.manager, data_dir="runtime")))
        owner, manager = self.staff.owner, self.staff.manager
        links = []
        pay_token = None

        def buttons(actor):
            return [b for row in self.api.messages[actor]["reply_markup"]["inline_keyboard"] for b in row]

        def check_totals(total, marks):
            for actor in (owner, manager):
                self.emit(actor, "/start")
                self.press(actor, "Отчёт за месяц")
                report = self.press(actor, "Обновить")["text"]
                self.assertIn("Учебный режим", report)
                self.assertIn(f"Оплачено по ссылкам тренера — {total} ₽", report)
                for count, mark in enumerate(marks, 1):
                    self.assertIn(f"{mark} Счёт №{count} · 875 ₽", report)

        def exercise(chat, transport, state, *, on_poll):
            nonlocal pay_token
            self.assertEqual(state, self.base / "runtime/rehearsal/telegram.sqlite3")
            self.assertEqual(transport.bot_id, self.api.bot_id)
            self.assertTrue(chat.b.rehearsal)
            self.bot = TelegramBot(chat, self.api, state)
            if pay_token is None:
                for note in ("Утро", "Вечер"):
                    self.emit(self.trainer, "/start")
                    self.press(self.trainer, "Новый счёт")
                    self.press(self.trainer, "875 ₽")
                    self.emit(self.trainer, note)
                    card = self.press(self.trainer, "Получить ссылку")
                    self.assertIn("Учебный режим", card["text"])
                    self.assertIn("Учебная ссылка", card["text"])
                    link = next(b["copy_text"]["text"] for b in buttons(self.trainer) if "copy_text" in b)
                    self.assertTrue(link.startswith("https://pay.example.invalid/bill/"))
                    links.append(link)
                self.assertNotEqual(*links)
                check_totals("0", ("🕒", "🕒"))
                self.emit(owner, "/start")
                self.press(owner, "Все счета")
                card = self.press(owner, "🕒 Счёт №1 · 875 ₽ · Утро")
                self.assertIn("Пометка: Утро", card["text"])
                pay_token = next(b["callback_data"] for b in buttons(owner) if b["text"] == "Имитировать оплату")
                return

            self.emit(self.trainer, pay_token, click=True)
            self.assertEqual(chat.b.details(self.trainer, 1)[1][0]["state"], "waiting")
            self.assertIn("Оплата: Оплачено", self.emit(owner, pay_token, click=True)["text"])
            self.emit(owner, pay_token, click=True)
            self.emit(self.trainer, "/start")
            self.press(self.trainer, "✅ Счёт №1 · 875 ₽ · Утро")
            self.assertFalse(any("copy_text" in b for b in buttons(self.trainer)))
            self.emit(self.trainer, "/start")
            self.press(self.trainer, "🕒 Счёт №2 · 875 ₽ · Вечер")
            self.assertIn(links[1],self.api.messages[self.trainer]["text"])
            check_totals("875", ("✅", "🕒"))
            for actor in (self.trainer, manager):
                with self.assertRaises(Denied):
                    self.bot.call_chat(actor, "simulate_paid", {"order_id": 2, "number": links[1].split("/")[-1]})
            for actor in (SIM, SECOND):
                with self.assertRaises(Denied):
                    self.bot.call_chat(actor, "home")
            with self.assertRaises(ValueError):
                self.bot.call_chat(owner, "simulate_paid", {"order_id": 2, "number": links[0].split("/")[-1]})
            self.assertEqual(chat.b.details(self.trainer, 2)[1][0]["state"], "waiting")
            self.emit(owner, "/start")
            self.press(owner, "Все счета")
            self.press(owner, "🕒 Счёт №2 · 875 ₽ · Вечер")
            self.press(owner, "Имитировать оплату")
            check_totals("1 750", ("✅", "✅"))

        with patch.dict("os.environ", {"ZVENFIT_TELEGRAM_BOT_TOKEN": "12345:fixture"}, clear=True), \
                patch("lifepay.LifePay", side_effect=AssertionError("Live provider constructed")), \
                patch("socket.socket.connect", side_effect=AssertionError("Unexpected network")), \
                patch("pilot.bot_lock_directory", return_value=self.base / "locks"), \
                patch("pilot.signal.signal"), patch("pilot.os.umask"), \
                patch("telegram_bot.run_polling", side_effect=exercise):
            for _ in range(2):
                self.assertEqual(main(["rehearse","--config",str(config)]), 0)
        self.assertFalse((self.base / "runtime/billing.sqlite3").exists())
