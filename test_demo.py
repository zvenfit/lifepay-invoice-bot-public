"""Acceptance tests use the same private-chat event handler as the HTTP demo."""
import json
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from billing import ADMIN, DESCRIPTION, MANAGER, OWNER, SECOND, SIM, TRAINER, Billing, Denied
from chat import Chat
from database import connection
from simulator import payment_time

BUTTONS = (340, 875, 1475, 2640, 3790, 5285, 6870, 8245, 11730, 16465)


class Clock:
    def __init__(self):
        self.now = payment_time("2026-11-28T12:00:00+03:00")

    def __call__(self):
        return self.now


class DemoAcceptance(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name)/"state.sqlite3"
        self.clock = Clock()
        self.restart()

    def restart(self):
        self.billing = Billing(self.path, clock=self.clock)
        self.chat = Chat(self.billing)

    def act(self, actor, action, **params):
        return self.chat.handle({"chat_type":"private","chat_id":actor,"user_id":actor,
                                 "action":action,"params":params})

    def press(self, actor, button, **fields):
        return self.act(actor,button["action"],**{**button["params"],**fields})

    def quote(self, actor=TRAINER, price=340, note=""):
        menu = self.act(actor,"new")
        variant = menu["buttons"][BUTTONS.index(price)]
        return self.press(actor,variant,note=note)

    def invoice(self, actor=TRAINER, price=340, note=""):
        quote = self.quote(actor,price,note)
        return self.press(actor,quote["buttons"][0])["order"]

    def status(self, order, code, date=None, notify=True):
        self.act(SIM,"status",number=order["number"],code=code,paid_at=date,notify=notify)

    def tick(self, seconds=3):
        self.clock.now += seconds
        self.billing.poll()

    def rows(self, sql):
        with connection(self.path) as db:
            return [dict(r) for r in db.execute(sql)]

    def test_all_ten_prices_and_gross_report(self):
        invoices = []
        for index, price in enumerate(BUTTONS):
            menu = self.act(TRAINER,"new")
            self.assertEqual([b["label"] for b in menu["buttons"]],
                             [f"{r:,} ₽".replace(",", " ") for r in BUTTONS])
            quote = self.press(TRAINER,menu["buttons"][index],note=f"Занятие {index+1}")
            self.assertEqual(quote["order"]["amount_kopecks"],price*100)
            self.assertIn(menu["buttons"][index]["label"],quote["title"])
            self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),index)
            invoice = self.press(TRAINER,quote["buttons"][0])["order"]
            self.assertEqual(invoice["id"],quote["order"]["id"])
            invoices.append(invoice)
            payload = json.loads(self.rows("SELECT body FROM sim_requests ORDER BY id DESC")[0]["body"])
            self.assertEqual(payload,{"amount":f"{price}.00","method":"sbp","description":DESCRIPTION,
                                      "ttl":60,"send_sms":False})
            self.status(invoice,10,"2026-11-28T12:00:00+03:00")
        self.status(invoices[0],10,"2026-12-01T12:00:00+03:00")
        self.act(SIM,"webhook",number=invoices[0]["number"])
        self.invoice()
        self.act(OWNER,"set_issuer",user_id=SECOND,enabled=True)
        self.status(self.invoice(SECOND),10,"2026-11-28T12:00:00+03:00")
        self.restart()
        for viewer in (OWNER, MANAGER):
            menu = self.act(viewer, "home")["buttons"]
            report = next(b for b in menu if b["action"] == "report")
            first = self.press(viewer, report, month="2026-11")
            self.assertEqual(first["text"][0], "Ноябрь 2026 · Оплачено по ссылкам тренера — 57 715 ₽")
            self.assertEqual(first["text"][1], "Счетов в списке: 11 · Страница 1 из 2")
            more = next(b for b in first["buttons"] if b["label"] == "Стр. 2 ›")
            second = self.press(viewer, more)
            rows = first["text"][2:] + second["text"][2:]
            self.assertEqual(len(set(rows)), 11)
            self.assertEqual(sum(line.startswith("✅ ") for line in rows), 10)
            self.assertTrue(any(line.startswith("🕒 ") for line in rows))
            self.assertFalse(any("http" in line or "Занятие" in line for line in rows))

    def test_monthly_list_shows_each_outcome_and_keeps_other_months_out_of_total(self):
        self.clock.now = payment_time("2026-11-30T20:00:00+03:00")
        paid, pending, failed, canceled, future = [self.invoice(price=price) for price in BUTTONS[:5]]
        self.clock.now = payment_time("2026-11-30T23:59:59+03:00")
        self.status(paid, 10, "2026-11-30T23:59:59+03:00")
        self.status(pending, 15)
        self.status(failed, 20)
        self.status(canceled, 30)
        self.clock.now = payment_time("2026-12-01T00:01:00+03:00")
        self.status(future, 10, "2026-12-01T00:00:00+03:00")
        self.tick()
        self.quote(price=16465)  # A draft has no invoice yet.
        nov = self.act(OWNER, "report", month="2026-11")
        self.assertEqual(nov["report"], "Ноябрь 2026 · Оплачено по ссылкам тренера — 340 ₽")
        self.assertEqual(nov["text"][1], "Счетов в списке: 5")
        joined = "\n".join(nov["text"][2:])
        for status in ("Выставлен 30.11.2026 · Оплата 30.11.2026", "🛑 Счёт №2", "❌ Счёт №3",
                       "🚫 Счёт №4", "Оплата 01.12.2026 · В итоге за декабрь"):
            self.assertIn(status, joined)
        for row in nov["text"][2:]:
            self.assertIn("Выставлен 30.11.2026", row)
            if not row.startswith("✅ "):
                self.assertNotIn("Оплата ", row)
                self.assertNotIn("Дата оплаты", row)
        dec = self.act(MANAGER, "report", month="2026-12")
        self.assertTrue(dec["report"].endswith("3 790 ₽"))
        self.assertEqual(dec["text"][2:], ["✅ Счёт №5 · 3 790 ₽\nВыставлен 30.11.2026 · Оплата 01.12.2026"])
        self.assertEqual(self.act(OWNER, "report", month="2027-04")["text"][1:], ["Счетов за месяц нет."])

    def test_delayed_notification_sets_payment_day_after_status_and_restart(self):
        self.clock.now = payment_time("2026-11-30T23:50:00+03:00")
        nov, dec = self.invoice(), self.invoice()
        self.clock.now = payment_time("2026-11-30T23:59:59+03:00")
        self.status(nov, 10, "2026-11-30T20:59:59Z", notify=False)
        self.clock.now = payment_time("2026-12-01T00:04:00+03:00")
        self.status(dec, 10, "2026-11-30T21:00:00Z", notify=False)
        self.billing.poll()
        self.assertNotIn("paid_at", self.billing.provider.status(nov["number"]))
        for month in ("2026-11", "2026-12"):
            pending = self.act(OWNER, "report", month=month)
            self.assertIn("Итог неполный", pending["report"])
            self.assertEqual(sum("Дата оплаты уточняется" in s for s in pending["text"]), 2)
        self.restart()
        for order in (dec, nov):
            view = self.act(SIM, "sim_bill", number=order["number"])
            deliver = next(b for b in view["buttons"] if b["label"] == "Доставить уведомление")
            self.press(SIM, deliver)
            self.press(SIM, deliver)
        self.restart()
        for actor in (OWNER, MANAGER):
            november = self.act(actor, "report", month="2026-11")
            december = self.act(actor, "report", month="2026-12")
            self.assertTrue(november["report"].endswith("340 ₽"))
            self.assertTrue(december["report"].endswith("340 ₽"))
            self.assertIn("Оплата 30.11.2026", november["text"][3])
            self.assertIn("01.12.2026 · В итоге за декабрь", november["text"][2])
            self.assertEqual(len(december["text"][2:]), 1)
            self.assertIn("Оплата 01.12.2026", december["text"][2])
        self.assertEqual(self.rows("SELECT receipt FROM attempts"), [{"receipt":"pending"}]*2)

    def test_notice_before_status_survives_outage_and_restart(self):
        order = self.invoice()
        number = order["number"]
        self.act(SIM, "network", number=number, offline=True)
        self.status(order, 10, "2026-11-28T12:00")
        row = self.rows("SELECT state,notice_paid_at,paid_at FROM attempts")[0]
        self.assertEqual((row["notice_paid_at"], row["paid_at"]), (self.clock.now, None))
        self.assertNotEqual(row["state"], "paid")
        self.restart()
        self.act(SIM, "network", number=number, offline=False)
        self.tick(300)
        self.assertEqual(self.rows("SELECT paid_at FROM attempts")[0]["paid_at"], row["notice_paid_at"])
        self.assertTrue(self.billing.report("2026-11").endswith("340 ₽"))

    def test_date_requires_matching_successful_event_with_plausible_timestamp(self):
        order = self.invoice()
        number = order["number"]
        self.status(order, 10, "2026-11-28T12:00", notify=False)
        self.tick()
        event = self.billing.provider.notification(number)
        for changes in ({"type":"refund"}, {"status":"fail"}, {"amount":None}, {"amount":"9999.99"},
                        {"number":"missing"}, {"created":None}, {"created":"2026-11-28T12:00:00"},
                        {"created":"2026-11-28T11:59:59+03:00"}, {"created":"2026-12-01T12:00:00Z"}):
            with self.subTest(changes=changes):
                self.act(SIM, "webhook", **{**event, **changes})
                self.assertIsNone(self.rows("SELECT paid_at FROM attempts")[0]["paid_at"])
        self.billing.payment_webhook(number, "payment", "340.00")
        self.assertIsNone(self.rows("SELECT paid_at FROM attempts")[0]["paid_at"])
        self.act(SIM, "webhook", **event)
        self.act(SIM, "webhook", **{**event, "created":"2026-11-28T12:00:01+03:00"})
        self.assertEqual(self.rows("SELECT paid_at FROM attempts")[0]["paid_at"], self.clock.now-3)

    def test_without_notifications_history_restores_exact_days_and_totals(self):
        self.clock.now = payment_time("2026-11-30T23:00:00+03:00")
        first, second = self.invoice(), self.invoice(price=875)
        self.clock.now = payment_time("2026-12-01T00:05:00+03:00")
        self.status(first, 10, "2026-11-30T20:58:00Z", notify=False)
        self.status(second, 10, "2026-11-30T21:02:00Z", notify=False)
        with patch.object(self.billing.provider, "notification", side_effect=AssertionError):
            self.billing.sync()
            self.billing.sync()
        self.restart()
        self.billing.sync()
        self.assertEqual(self.rows("SELECT notice_paid_at FROM attempts"), [{"notice_paid_at":None}]*2)
        for actor in (MANAGER,OWNER):
            nov = self.act(actor, "report", month="2026-11")
            dec = self.act(actor, "report", month="2026-12")
            self.assertTrue(nov["report"].endswith("340 ₽"))
            self.assertTrue(dec["report"].endswith("875 ₽"))
            self.assertIn("Оплата 30.11.2026", nov["text"][3])
            self.assertIn("Оплата 01.12.2026", dec["text"][2])

    def test_missing_journal_keeps_uncertain_month_until_later_match(self):
        self.clock.now = payment_time("2026-11-30T23:55:00+03:00")
        order = self.invoice()
        self.clock.now = payment_time("2026-12-01T00:05:00+03:00")
        self.status(order, 10, "2026-11-30T23:58:00+03:00", notify=False)
        with patch.object(self.billing.provider, "transactions", side_effect=ConnectionError):
            self.billing.sync()
        for month in ("2026-11","2026-12"):
            r = self.act(OWNER, "report", month=month)
            self.assertIn("0 ₽. Итог неполный.", r["report"])
            self.assertIn("✅", r["text"][2])
            self.assertIn("Дата оплаты уточняется", r["text"][2])
        self.clock.now += 65
        event = self.billing.provider.transactions("2026-11-30",0,10)[0]
        bad = [{**event, **override} for override in (
            {"number":"different"}, {"amount":"1"}, {"status":"fail"}, {"type":"refund"},
            {"created":"2026-11-01T00:00:00Z"}, {"created":"2026-12-03T00:00:00Z"},
            {"created":"2026-11-30T23:58"})]
        with patch.object(self.billing.provider, "transactions", return_value=bad):
            self.billing.sync()
        self.assertIsNone(self.rows("SELECT paid_at FROM attempts")[0]["paid_at"])
        self.restart()
        self.clock.now += 61
        self.billing.sync()
        self.assertTrue(self.billing.report("2026-11").endswith("340 ₽"))
        self.assertTrue(self.billing.report("2026-12").endswith("0 ₽"))

    def test_missing_notifications_find_both_midnight_payments_on_history_page_three(self):
        self.clock.now = payment_time("2026-11-30T23:50:00+03:00")
        november = self.invoice(price=875)
        december = self.invoice(price=340)
        self.act(OWNER, "set_issuer", user_id=SECOND, enabled=True)
        others = [self.invoice(SECOND, price=875) for _ in range(20)]

        self.clock.now = payment_time("2026-12-01T00:08:00+03:00")
        for i, other in enumerate(others):
            self.status(other, 10, f"2026-12-01T00:04:{i:02d}+03:00")
        before_midnight = "2026-11-30T23:58:00+03:00"
        after_midnight = "2026-12-01T00:02:00+03:00"
        self.status(november, 10, before_midnight, notify=False)
        self.status(december, 10, after_midnight, notify=False)

        provider = type(self.billing.provider)
        read_page = provider.transactions
        pages = []

        def trace_page(instance, day, offset, limit):
            rows = read_page(instance, day, offset, limit)
            pages.append((day, offset, limit, [r["number"] for r in rows]))
            return rows

        with patch.object(provider, "transactions", trace_page), patch.object(
                provider, "notification", side_effect=AssertionError("Unexpected notification")):
            # Each cycle checks one bill and one journal page for date recovery.
            for offset in (0, 10):
                self.billing.sync()
                self.billing.sync()
                for bill in (november, december):
                    row = self.billing.details(TRAINER, bill["id"])[1][0]
                    self.assertEqual((row["code"], row["paid_at"], row["notice_paid_at"],
                                      row["history_offset"]), (10, None, None, offset + 10))
                for month in ("2026-11", "2026-12"):
                    report = self.act(OWNER, "report", month=month)
                    self.assertIn("— 0 ₽. Итог неполный.", report["report"])
                    self.assertEqual(sum("Дата оплаты уточняется" in line for line in report["text"]), 2)
                self.clock.now += 2

            self.restart()
            self.billing.sync()
            self.billing.sync()
            self.clock.now += 60
            self.billing.sync()

        self.assertEqual([(day, offset, limit) for day, offset, limit, _ in pages],
                         [("2026-11-30", offset, 10) for offset in (0, 0, 10, 10, 20, 20)])
        self.assertEqual(set(pages[0][3] + pages[2][3]), {o["number"] for o in others})
        self.assertEqual(pages[4][3], [december["number"], november["number"]])
        self.assertEqual(pages[5][3], pages[4][3])
        for bill, stamp in ((november, before_midnight), (december, after_midnight)):
            row = self.billing.details(TRAINER, bill["id"])[1][0]
            self.assertEqual((row["notice_paid_at"], row["paid_at"]), (None, payment_time(stamp)))

        for viewer in (OWNER, MANAGER):
            nov = self.act(viewer, "report", month="2026-11")
            dec = self.act(viewer, "report", month="2026-12")
            self.assertEqual(nov["report"], "Ноябрь 2026 · Оплачено по ссылкам тренера — 875 ₽")
            self.assertEqual(dec["report"], "Декабрь 2026 · Оплачено по ссылкам тренера — 340 ₽")
            self.assertEqual(nov["text"][2:], [
                "✅ Счёт №2 · 340 ₽\nВыставлен 30.11.2026 · Оплата 01.12.2026 · В итоге за декабрь",
                "✅ Счёт №1 · 875 ₽\nВыставлен 30.11.2026 · Оплата 30.11.2026"])
            self.assertEqual(dec["text"][2:], [
                "✅ Счёт №2 · 340 ₽\nВыставлен 30.11.2026 · Оплата 01.12.2026"])

    def test_history_uses_previous_utc_day_and_continues_after_page_ten(self):
        self.clock.now = payment_time("2026-11-30T20:00:00Z")
        target = self.invoice()
        self.clock.now = payment_time("2026-12-01T03:03:00Z")
        self.status(target,10,"2026-11-30T20:58:00Z",notify=False)
        for _ in range(10):
            # Other ledger entries on the same UTC day precede our target.
            order = self.invoice()
            self.status(order,10,"2026-11-30T23:59:00Z",notify=False)
        self.billing.poll(target["number"])
        def page():
            self.billing.recover_payment_date()
            self.clock.now += 2
        page()  # 1 December UTC, empty.
        page()  # First page of 30 November UTC.
        self.restart()
        page()  # Second page of 30 November UTC, matching number.
        row = self.billing.details(TRAINER,target["id"])[1][0]
        self.assertEqual(row["paid_at"], payment_time("2026-11-30T23:58:00+03:00"))

    def test_order_list_uses_report_marks_and_links_to_one_card_per_order(self):
        settled = self.invoice(note="Вечер")
        self.status(settled, 10, "2026-11-28T12:00")
        pending, processing, failed, canceled = [self.invoice() for _ in range(4)]
        self.status(processing, 15)
        self.status(failed, 20)
        self.status(canceled, 30)
        draft = self.quote()["order"]
        listing = self.act(TRAINER, "orders")
        entries = [b for b in listing["buttons"] if b["action"] == "open"]
        self.assertEqual(len(entries), 6)
        icons = {b["params"]["order_id"]:b["order_row"]["icon"] for b in entries}
        self.assertEqual([icons[o["id"]] for o in (settled,pending,processing,failed,canceled,draft)],
                         ["✅", "🕒", "🔄", "❌", "🚫", "📝"])
        first = next(b for b in entries if b["params"]["order_id"] == settled["id"])
        self.assertEqual(first["label"], "✅ Счёт №1 · 340 ₽ · Вечер")
        self.assertEqual(first["order_row"]["dates"], ["Выставлен 28.11.2026","Оплата 28.11.2026"])
        self.assertTrue(self.press(TRAINER, first)["title"].startswith("Счёт №1 ·"))
        self.assertTrue(all("Вечер" not in str(b) for b in self.act(ADMIN, "orders")["buttons"]))
        self.tick(3601)
        expired = next(b for b in self.act(TRAINER,"orders")["buttons"]
                       if b["params"].get("order_id")==processing["id"])
        self.assertEqual(expired["order_row"]["icon"], "🛑")
        legend = self.press(TRAINER, next(b for b in listing["buttons"] if b["params"].get("legend")))
        self.assertTrue(self.press(TRAINER, legend["buttons"][0])["order_list"])

    def test_order_list_uses_report_marks_and_links_to_one_card_per_order(self):
        settled = self.invoice(note="Вечер")
        self.status(settled, 10, "2026-11-28T12:00")
        pending, processing, failed, canceled = [self.invoice() for _ in range(4)]
        self.status(processing, 15)
        self.status(failed, 20)
        self.status(canceled, 30)
        draft = self.quote()["order"]
        listing = self.act(TRAINER, "orders")
        entries = [b for b in listing["buttons"] if b["action"] == "open"]
        self.assertEqual(len(entries), 6)
        icons = {b["params"]["order_id"]:b["order_row"]["icon"] for b in entries}
        self.assertEqual([icons[o["id"]] for o in (settled,pending,processing,failed,canceled,draft)],
                         ["✅", "🕒", "🔄", "❌", "🚫", "📝"])
        first = next(b for b in entries if b["params"]["order_id"] == settled["id"])
        self.assertEqual(first["label"], "✅ Счёт №1 · 340 ₽ · Вечер")
        self.assertEqual(first["order_row"]["dates"], ["Выставлен 28.11.2026","Оплата 28.11.2026"])
        self.assertTrue(self.press(TRAINER, first)["title"].startswith("Счёт №1 ·"))
        self.assertTrue(all("Вечер" not in str(b) for b in self.act(ADMIN, "orders")["buttons"]))
        self.tick(3601)
        expired = next(b for b in self.act(TRAINER,"orders")["buttons"]
                       if b["params"].get("order_id")==processing["id"])
        self.assertEqual(expired["order_row"]["icon"], "🛑")
        legend = self.press(TRAINER, next(b for b in listing["buttons"] if b["params"].get("legend")))
        self.assertTrue(self.press(TRAINER, legend["buttons"][0])["order_list"])

    def test_home_shows_three_latest_own_orders_and_a_first_use_hint(self):
        self.assertIn("первую ссылку", self.act(TRAINER, "home")["text"][0])
        self.act(OWNER, "set_issuer", user_id=SECOND, enabled=True)
        self.invoice()
        paid = self.invoice(note="Вечер")
        self.status(paid, 10, "2026-11-28T12:00")
        waiting = self.invoice()
        draft = self.quote()["order"]
        self.invoice(SECOND, note="Чужая пометка")
        home = self.act(TRAINER, "home")
        self.assertEqual(home["text"], ["Последние счета"])
        self.assertEqual([b["action"] for b in home["buttons"]], ["new", "open", "open", "open", "orders"])
        recent = [b for b in home["buttons"] if b["action"] == "open"]
        self.assertEqual([b["order_row"]["icon"] for b in recent], ["📝", "🕒", "✅"])
        self.assertEqual([b["params"]["order_id"] for b in recent], [draft["id"], waiting["id"], paid["id"]])
        self.assertNotIn("Чужая пометка", str(home))
        self.assertEqual(self.press(TRAINER, recent[-1])["order"]["id"], paid["id"])
        self.assertTrue(self.press(TRAINER, home["buttons"][-1])["order_list"])
        for viewer in (OWNER, MANAGER, ADMIN):
            self.assertFalse(any(b.get("order_row") for b in self.act(viewer, "home")["buttons"]))

    def test_order_month_uses_moscow_issue_date_and_paginates_only_own_bills(self):
        self.clock.now = payment_time("2026-12-31T20:59:59Z")
        december = self.invoice()
        draft = self.quote()["order"]
        legacy = self.quote()["order"]
        with connection(self.path, write=True) as db:
            db.execute("UPDATE orders SET drafted_at=NULL WHERE id=?", (legacy["id"],))
        self.act(OWNER, "set_issuer", user_id=SECOND, enabled=True)
        self.invoice(SECOND)
        self.clock.now += 1
        self.status(december, 10, "2026-12-31T21:00:00Z")
        january = [self.invoice()["id"] for _ in range(19)]
        self.restart()

        def ids(screen):
            return [b["params"]["order_id"] for b in screen["buttons"] if b["action"] == "open"]

        def click(screen, label):
            return self.press(TRAINER, next(b for b in screen["buttons"] if b["label"] == label))

        december_list = self.act(TRAINER, "orders", month="2026-12")
        self.assertEqual(ids(december_list), [draft["id"], december["id"]])
        page1 = self.act(TRAINER, "orders", month="2027-01")
        page2 = click(page1, "Стр. 2 ›")
        page3 = click(page2, "Стр. 3 ›")
        self.assertEqual([len(ids(p)) for p in (page1, page2, page3)], [8, 8, 3])
        self.assertEqual(ids(page1) + ids(page2) + ids(page3), january[::-1])
        self.assertEqual(click(page3, "‹ Стр. 2"), page2)
        self.assertEqual(self.act(TRAINER, "orders", month="2027-01", page=900), page3)
        card = self.press(TRAINER, next(b for b in page3["buttons"] if b["action"] == "open"))
        refreshed = click(card, "Обновить статус")
        self.assertEqual(click(refreshed, "К списку счетов"), page3)
        self.assertIn(legacy["id"], ids(self.act(TRAINER, "orders", page=2)))
        self.assertEqual(ids(self.act(TRAINER, "orders", month="2027-02")), [])
        for bad_params in ({"page": -1}, {"page": True}, {"month": "2027-13"}):
            with self.assertRaises(ValueError):
                self.act(TRAINER, "orders", **bad_params)
        with self.assertRaises(Denied):
            self.act(TRAINER, "report", month="2027-01", scope="orders")

    def test_invalid_price_and_short_note(self):
        menu = self.act(TRAINER,"new")
        ref = menu["order"]["id"]
        for action,params in (("price",{"variant":"12001"}),("text",{"text":"340"})):
            screen = self.act(TRAINER,action,order_id=ref,**params)
            self.assertEqual(len(screen["buttons"]),10)
        with self.assertRaises(ValueError):
            self.act(TRAINER,"confirm",order_id=ref)
        self.assertFalse(self.rows("SELECT id FROM sim_requests"))
        first = self.press(TRAINER,menu["buttons"][0],note="Утро")
        repeat = self.press(TRAINER,menu["buttons"][0],note="Другое")
        self.assertEqual(first["order"],repeat["order"])
        with self.assertRaises(ValueError):
            self.press(TRAINER,menu["buttons"][1])
        self.assertIn("Пометка: Утро",self.act(TRAINER,"open",order_id=ref)["text"])

    def test_report_uses_payment_date_in_moscow_not_creation_or_notification(self):
        self.clock.now = payment_time("2026-12-01T09:00:00+03:00")
        december, january = self.invoice(), self.invoice(price=875)
        self.clock.now = payment_time("2027-02-03T15:00:00+03:00")
        self.status(december,10,"2026-12-31T20:59:59Z")
        self.status(january,10,"2026-12-31T21:00:00Z",notify=False)
        self.tick()
        self.act(SIM, "webhook", number=january["number"])
        for month,amount in (("2026-12","340 ₽"),("2027-01","875 ₽"),("2027-02","0 ₽")):
            self.assertTrue(self.act(OWNER,"report",month=month)["report"].endswith(amount))
        self.assertIn("В итоге за январь 2027", "\n".join(self.act(OWNER, "report", month="2026-12")["text"]))
        self.assertNotIn("В итоге за", "\n".join(self.act(OWNER, "report", month="2027-01")["text"]))
        for actor in (TRAINER, SECOND, ADMIN, SIM):
            with self.assertRaises(Denied):
                self.act(actor,"report",month="2026-11")

    def test_permissions_and_personal_chat(self):
        self.act(OWNER,"set_issuer",user_id=SECOND,enabled=True)
        other = self.invoice(SECOND)
        mine = self.invoice()
        for action in ("open","confirm","copy","price","choices"):
            with self.assertRaises(Denied):
                self.act(TRAINER,action,order_id=other["id"],variant="1")
        labels = [b["label"] for b in self.act(TRAINER,"orders")["buttons"]]
        self.assertFalse(any("Счёт №1" in s for s in labels))
        for action in ("manual_receipt","attach","release","mock_email","status","manual_paid"):
            with self.assertRaises(Denied):
                self.act(TRAINER,action,order_id=mine["id"])
        for chat_id,chat_type,actor in ((TRAINER,"group",TRAINER),(SECOND,"private",TRAINER),
                                         (999,"private",999)):
            with self.assertRaises(Denied):
                self.chat.handle({"chat_type":chat_type,"user_id":actor,"chat_id":chat_id,"action":"home"})

    def test_owner_selects_issuers_independently_of_report_access(self):
        self.assertEqual(self.billing.issuers(), {TRAINER: True})
        for actor in (TRAINER, SECOND, ADMIN, MANAGER, SIM):
            with self.assertRaises(Denied):
                self.act(actor, "set_issuer", user_id=actor, enabled=True)
        for actor in (MANAGER, SECOND):
            with self.assertRaises(Denied):
                self.act(actor, "new")
        controls = self.act(OWNER, "issuer_access")["buttons"]
        add = next(b for b in controls if b.get("fields"))
        self.press(OWNER, add, user_id="555123")
        self.assertEqual(self.invoice(555123)["state"], "waiting")
        with self.assertRaises(Denied):
            self.act(555123, "report", month="2026-11")
        self.act(OWNER, "set_issuer", user_id=MANAGER, enabled=True)
        self.assertIn("new", [b["action"] for b in self.act(MANAGER,"home")["buttons"]])
        order = self.invoice(MANAGER)
        self.assertEqual(order["state"], "waiting")
        self.act(OWNER, "set_issuer", user_id=MANAGER, enabled=False)
        self.assertTrue(self.act(MANAGER,"report",month="2026-11")["report"].endswith("0 ₽"))
        self.assertEqual([b["action"] for b in self.act(MANAGER, "home")["buttons"]], ["report"])
        for action, params in (("new", {}), ("orders", {}), ("pick_month", {"scope": "orders"}),
                               ("open", {"order_id": order["id"]})):
            with self.assertRaises(Denied):
                self.act(MANAGER, action, **params)

    def test_revoke_blocks_old_buttons_and_survives_restart(self):
        pending = self.invoice()
        draft = self.quote()
        controls = self.act(OWNER, "issuer_access")["buttons"]
        disable = next(b for b in controls if b["params"].get("user_id")==TRAINER)
        self.press(OWNER, disable)
        with self.assertRaises(ValueError):
            self.press(OWNER, disable)
        self.restart()
        for action, args in (("new",{}),("orders",{}),("open",{"order_id":pending["id"]}),
                             ("confirm",{"order_id":draft["order"]["id"]}),
                             ("copy",{"order_id":pending["id"]})):
            with self.assertRaises(Denied):
                self.act(TRAINER,action,**args)
        self.assertEqual(len(self.rows("SELECT id FROM sim_requests")), 1)
        self.assertEqual(self.act(TRAINER, "home")["buttons"], [])
        self.status(pending, 10, "2026-11-25T12:00:00+03:00")
        self.assertTrue(self.act(OWNER,"report",month="2026-11")["report"].endswith("340 ₽"))
        self.act(OWNER,"set_issuer",user_id=TRAINER,enabled=True)
        self.assertEqual(self.press(TRAINER,draft["buttons"][0])["order"]["state"], "waiting")

    def test_concurrent_confirm_restart_and_copy(self):
        quote = self.quote()
        button = quote["buttons"][0]
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _:self.press(TRAINER,button)["order"],range(12)))
        self.assertEqual(len({r["number"] for r in results}),1)
        self.restart()
        self.assertEqual(self.press(TRAINER,button)["order"],results[0])
        self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),1)
        for _ in range(2):
            reply = self.act(TRAINER,"copy",order_id=results[0]["id"])
            self.assertEqual(reply["copy"],results[0]["url"])
            self.assertEqual(reply["order"]["delivery"],"manual")

    def test_equal_prices_are_independent_and_lost_webhook_recovers(self):
        a,b = self.invoice(note="Утро"),self.invoice(note="Вечер")
        self.assertNotEqual(a["id"],b["id"])
        self.assertNotEqual(a["number"],b["number"])
        self.assertNotEqual(a["url"],b["url"])
        self.status(b,10,"2026-11-28T12:00",notify=False)
        self.restart()
        self.tick()
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],"waiting")
        paid = self.act(TRAINER,"open",order_id=b["id"])
        self.assertIn("Оплата: Оплачено",paid["text"])
        self.assertIn("Чек: Требует сверки",paid["text"])
        self.status(b,15,notify=False)
        self.act(SIM,"webhook",number=b["number"])
        self.tick()
        self.assertEqual(self.act(TRAINER,"open",order_id=b["id"])["order"]["state"],"paid")
        fresh = self.invoice()
        self.act(SIM,"webhook",number=fresh["number"],type="refund",status=10)
        self.act(SIM,"webhook",number=fresh["number"],type="payment",status=10)
        self.assertEqual(self.act(TRAINER,"open",order_id=fresh["id"])["order"]["state"],"waiting")

    def test_webhook_triggers_authoritative_poll_only_for_matching_payment(self):
        a = self.invoice()
        self.status(a,10,"2026-11-28T12:00",notify=False)
        for operation,amount in (("refund","340.00"),("payment","9999.00"),("payment","NaN")):
            self.act(SIM,"webhook",number=a["number"],type=operation,amount=amount,status=10)
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],"waiting")
        self.act(SIM,"webhook",number=a["number"],type="payment",amount="340",status=0)
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],"paid")

    def test_ambiguous_result_reconciled_by_exact_evidence(self):
        other = self.invoice()
        for fault in ("no_number","timeout"):
            self.act(SIM,"set_fault",fault=fault)
            quote = self.quote()
            pending = self.press(TRAINER,quote["buttons"][0])["order"]
            self.assertEqual((pending["state"],pending["number"]),("review",None))
            count = len(self.rows("SELECT id FROM sim_requests"))
            self.restart()
            self.press(TRAINER,quote["buttons"][0])
            self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),count)
            with self.assertRaises(ValueError):
                self.act(ADMIN,"release",order_id=pending["id"])
            with self.assertRaises(ValueError):
                self.act(ADMIN,"attach",order_id=pending["id"],number=other["number"])
            exact = self.act(SIM,"home")["buttons"][0]["params"]["number"]
            found = self.act(ADMIN,"attach",order_id=pending["id"],number=exact)["order"]
            self.assertEqual(found["number"],exact)
            self.assertTrue(found["url"])

    def test_process_crash_after_provider_creation(self):
        quote = self.quote()
        order_id = quote["order"]["id"]
        child = """
import os, sys
from billing import Billing, TRAINER
from chat import Chat
b = Billing(sys.argv[1])
create = b.provider.create
def interrupted_create(payload, attempt_id):
    create(payload, attempt_id)
    os._exit(7)
b.provider.create = interrupted_create
Chat(b).handle({"user_id": TRAINER, "chat_id": TRAINER, "chat_type": "private", "action": "confirm",
                "params": {"order_id": int(sys.argv[2])}})
"""
        crashed = subprocess.run([sys.executable,"-B","-c",child,str(self.path),str(order_id)],
                                 cwd=Path(__file__).parent,timeout=10)
        self.assertEqual(crashed.returncode,7)
        self.restart()
        self.assertEqual(self.press(TRAINER,quote["buttons"][0])["order"]["state"],"review")
        self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),1)
        number = self.act(SIM,"home")["buttons"][0]["params"]["number"]
        self.act(ADMIN,"attach",order_id=order_id,number=number)
        self.assertEqual(self.act(TRAINER,"open",order_id=order_id)["order"]["number"],number)

    def test_expiry_missing_link_and_replacement(self):
        self.act(SIM,"set_fault",fault="no_link")
        a = self.invoice()
        self.assertEqual(a["state"],"review")
        self.assertTrue(a["number"])
        self.assertIsNone(a["url"])
        self.tick(61*60)
        with self.assertRaises(ValueError):
            self.act(ADMIN,"release",order_id=a["id"])
        self.status(a,10,"2026-11-28T12:20")
        self.tick()
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],"paid")
        self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),1)
        self.act(SIM,"set_fault",fault="before_create")
        quote = self.quote()
        initial = self.press(TRAINER,quote["buttons"][0])["order"]
        self.act(ADMIN,"release",order_id=initial["id"])
        self.press(TRAINER,quote["buttons"][0]) # stale first confirmation
        self.assertEqual(len(self.rows("SELECT id FROM sim_requests")),2)
        renewed = self.act(TRAINER,"open",order_id=initial["id"])
        result = self.press(TRAINER,renewed["buttons"][0])["order"]
        self.assertTrue(result["number"])
        self.assertEqual(len(self.rows("SELECT id FROM attempts")),3)

    def test_status_codes_poll_limits_and_network_backoff(self):
        a = self.invoice()
        for code,label in ((15,"waiting"),(20,"failed"),(30,"canceled"),(99,"unknown")):
            self.status(a,code,notify=False)
            self.tick()
            self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],label)
        self.act(SIM,"network",number=a["number"],offline=True)
        self.tick()
        first = self.rows("SELECT delay,next_poll FROM attempts")[0]
        self.assertGreater(first["delay"],2)
        for _ in range(3):
            self.act(SIM,"webhook",number=a["number"])
        self.assertEqual(first,self.rows("SELECT delay,next_poll FROM attempts")[0])
        self.tick(10)
        self.assertGreater(self.rows("SELECT delay FROM attempts")[0]["delay"],first["delay"])
        self.act(SIM,"network",number=a["number"],offline=False)
        self.status(a,10,"2026-11-28T12:30",notify=False)
        self.tick(360)
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["state"],"paid")

    def test_receipts_manual_and_verified_synthetic_events(self):
        a,b = self.invoice(),self.invoice()
        self.status(a,10,"2026-11-28T12:30")
        ref, number = a["id"],a["number"]
        valid = {"number":number,"lifepay_transaction":{"number":number},"status":"printed",
                 "type":"payment","command":"fiscalPrint","purchase_amount":"340.00",
                 "verified":True,"fiscal_data":{"fnSn":"100","fdNum":"200","fdValue":"300"}}
        for patch in ({"status":"waiting_for_retry"},{"verified":False},{"purchase_amount":"9999.99"},
                      {"type":"refund"},{"command":"zReport"},{"fiscal_data":{"fnSn":"100","fdNum":""}},
                      {"lifepay_transaction":{"number":b["number"]}},{"number":None,"lifepay_transaction":{}}):
            self.act(SIM,"receipt_event",**{**valid,**patch})
            self.assertEqual(self.act(TRAINER,"open",order_id=ref)["order"]["receipt"],"pending")
        self.act(SIM,"receipt_event",**{**valid,"status":"fail","fiscal_data":None})
        self.assertEqual(self.act(TRAINER,"open",order_id=ref)["order"]["receipt"],"problem")
        self.assertTrue(self.act(OWNER,"report")["report"].endswith("340 ₽"))
        self.act(ADMIN,"manual_receipt",order_id=ref,result="manual_ok")
        self.assertEqual(self.act(TRAINER,"open",order_id=ref)["order"]["receipt"],"manual_ok")

        self.act(SIM,"receipt_event",**{k:v for k,v in valid.items() if k != "number"})
        self.act(SIM,"receipt_event",**valid)
        self.act(SIM,"receipt_event",**{**valid,"status":"fail"})
        self.assertEqual(self.act(TRAINER,"open",order_id=ref)["order"]["receipt"],"printed")
        self.assertEqual(self.act(TRAINER,"open",order_id=b["id"])["order"]["receipt"],"pending")

        second = b["number"]
        second_event = {**valid,"number":second,"lifepay_transaction":{"number":second}}
        self.act(SIM,"receipt_event",**second_event)
        self.assertEqual(self.act(TRAINER,"open",order_id=b["id"])["order"]["receipt"],"pending")
        self.restart()
        self.status(b,10,"2026-11-28T12:30")
        self.assertEqual(self.act(TRAINER,"open",order_id=b["id"])["order"]["receipt"],"pending")

        c = self.invoice()
        third = c["number"]
        self.act(SIM,"receipt_event",**{**valid,"number":third,"lifepay_transaction":{"number":third},
                 "fiscal_data":{"fnSn":"100","fdNum":"201","fdValue":"301"}})
        self.restart()
        self.status(c,10,"2026-11-28T12:30")
        self.assertEqual(self.act(TRAINER,"open",order_id=c["id"])["order"]["receipt"],"printed")

    def test_each_of_two_paid_attempts_has_its_own_manual_receipt(self):
        first = self.invoice()
        self.status(first, 30, notify=False)
        self.tick()
        self.act(ADMIN, "release", order_id=first["id"])
        draft = self.act(TRAINER, "open", order_id=first["id"])
        second = self.press(TRAINER, draft["buttons"][0])["order"]
        self.status(first, 10, "2026-11-28T12:30")
        self.status(second, 10, "2026-11-28T12:31")
        self.tick()

        latest = self.act(ADMIN, "open", order_id=first["id"])
        self.assertEqual(latest["order"]["number"], second["number"])
        earlier = self.press(ADMIN, next(b for b in latest["buttons"] if b["label"] == f"Чек · {first['number']}"))
        self.assertEqual(earlier["order"]["number"], first["number"])
        marked = self.press(ADMIN, next(b for b in earlier["buttons"] if b["label"] == "Чек сверен"))
        self.assertEqual(marked["order"]["receipt"], "manual_ok")
        latest = self.act(ADMIN, "open", order_id=first["id"])
        self.assertEqual(latest["order"]["receipt"], "pending")
        marked = self.press(ADMIN, next(b for b in latest["buttons"] if b["label"] == "Ошибка в чеке"))
        self.assertEqual(marked["order"]["receipt"], "problem")
        self.assertTrue(self.act(OWNER, "report")["report"].endswith("680 ₽"))

    def test_simulated_email_separate_from_manual_delivery(self):
        a = self.invoice()
        self.act(SIM,"delivered",number=a["number"])
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["delivery"],"manual")
        for _ in range(2):
            self.act(ADMIN,"mock_email",order_id=a["id"])
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["delivery"],"queued")
        self.act(SIM,"delivered",number=a["number"])
        self.act(ADMIN,"mock_email",order_id=a["id"])
        self.assertEqual(self.act(TRAINER,"open",order_id=a["id"])["order"]["delivery"],"delivered")


if __name__ == "__main__":
    unittest.main(verbosity=2)
