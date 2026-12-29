"""Offline provider contract, recovery, and accounting boundaries."""
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qs, urlsplit

from billing import AMOUNTS, ApprovedIssue, Billing, Denied
from database import connection
from lifepay import LifePay, ProviderError
from simulator import payment_time
from staff import Staff


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "pilot.sqlite3"
        self.now = payment_time("2026-11-30T23:00:00+03:00")
        self.staff = Staff(trainer=8001, owner=8002, manager=8003, admin=8002)
        self.sequence = 120000
        self.create_data = {"interval": 7, "paymentUrlWeb": "https://web.qr.nspk.ru/test"}
        self.status_data = {"status": 10, "msg": "Успешно"}
        self.calls = []
        self.provider = LifePay("fixture-login", "fixture-key", transport=self.exchange)
        self.restart()

    def restart(self):
        self.b = Billing(self.path, provider=self.provider, clock=lambda: self.now, staff=self.staff)

    def exchange(self, method, path, payload):
        self.calls.append((method, path, payload))
        if method == "POST":
            self.sequence += 1
            return {"code": 0, "data": {"number": self.sequence, **self.create_data}}
        number = parse_qs(urlsplit(path).query)["number"][0]
        return {"code": 0, "data": {number: self.status_data}}

    def test_bill_cancellation_uses_one_exact_number_and_does_not_retry(self):
        exchange = MagicMock(return_value={"code": 0, "data": {}})
        provider = LifePay("fixture-login", "fixture-key", transport=exchange)
        for invalid in ("", "123,456", 123, None):
            with self.assertRaises(ProviderError):
                provider.cancel(invalid)
        exchange.assert_not_called()
        provider.cancel("120001")
        exchange.assert_called_once_with("POST", "/v1/bill/cancellation", {
            "login": "fixture-login", "apikey": "fixture-key", "number": "120001"})
        exchange.side_effect = [{"code": 1, "data": {}}, TimeoutError()]
        with self.assertRaises(ProviderError):
            provider.cancel("120001")
        with self.assertRaises(TimeoutError):
            provider.cancel("120001")
        self.assertEqual(exchange.call_count, 3)

    def invoice(self, trainer=None):
        trainer = trainer or self.staff.trainer
        order = self.b.draft(trainer)
        self.b.choose(trainer, order, f"rubles-{AMOUNTS[0]}", "Личная пометка")
        self.b.confirm(trainer, order)
        return order

    def test_approved_issue_consumes_the_attempt_before_a_lost_provider_response(self):
        trainer = self.staff.trainer
        approval = ApprovedIssue("one-attempt", trainer, 875)

        def reopen(current=approval):
            return Billing(self.path, provider=self.provider, clock=lambda: self.now, staff=self.staff,
                           issuance_paused=True, approved_issue=current)

        first, second = reopen(), reopen()
        self.b.set_issuer(self.staff.owner, trainer, False)
        with self.assertRaises(Denied):
            first.approved_order(trainer, approval.reference)
        self.b.set_issuer(self.staff.owner, trainer, True)
        self.b.set_issuer(self.staff.owner, self.staff.manager, True)
        with self.assertRaises(Denied):
            second.approved_order(self.staff.manager, approval.reference)
        with ThreadPoolExecutor(max_workers=2) as pool:
            orders = list(pool.map(lambda item: item.approved_order(trainer, approval.reference), (first, second)))
        self.assertEqual(orders[0], orders[1])
        order = orders[0]

        with self.assertRaises(sqlite3.IntegrityError), connection(self.path, write=True) as db:
            # The previously released binary inserts claims without an approval reference.
            db.execute("INSERT INTO attempts(order_id,created_at,expires) VALUES(?,?,?)",
                       (order, self.now, self.now + 3600))
        with patch.object(self.provider, "create", side_effect=TimeoutError) as create:
            with ThreadPoolExecutor(max_workers=2) as pool:
                list(pool.map(lambda item: item.confirm(trainer, order), (first, second)))
            restarted = reopen()
            self.assertEqual(restarted.approved_order(trainer, approval.reference), order)
            restarted.confirm(trainer, order)
            attempt = self.last(order)
            self.assertEqual(attempt["state"], "review")
            with connection(self.path, write=True) as db:
                db.execute("UPDATE attempts SET active=0 WHERE id=?", (attempt["id"],))
            restarted.confirm(trainer, order, generation=attempt["id"])
            self.assertEqual(create.call_count, 1)
            self.assertEqual(create.call_args.args[0]["amount"], "875.00")

        changed = reopen(ApprovedIssue(approval.reference, self.staff.manager, 875))
        with self.assertRaises(Denied):
            changed.approved_order(self.staff.manager, approval.reference)
        changed = reopen(ApprovedIssue(approval.reference, trainer, 340))
        with self.assertRaises(Denied):
            changed.approved_order(trainer, approval.reference)
        changed = reopen(ApprovedIssue("next-approval", trainer, 875))
        with self.assertRaises(Denied):
            changed.confirm(trainer, order)
        with self.assertRaises(Denied):
            self.b.confirm(trainer, order)

    def test_approved_issue_checks_deadline_when_recording_the_attempt(self):
        trainer = self.staff.trainer
        deadline = "2026-11-30T23:00:01+03:00"

        def billing(reference):
            approval = ApprovedIssue(reference, trainer, 875, expires_at=deadline)
            return Billing(self.path, provider=self.provider, clock=lambda: self.now, staff=self.staff,
                           issuance_paused=True, approved_issue=approval)

        before = billing("issued-before-deadline")
        existing = before.approved_order(trainer, "issued-before-deadline")
        before.confirm(trainer, existing)
        pending = billing("expired-approval")
        draft = pending.approved_order(trainer, "expired-approval")

        self.now += 1
        with self.assertRaisesRegex(Denied, "Срок согласованной выдачи истёк"):
            pending.confirm(trainer, draft)
        restarted = billing("expired-approval")
        self.now += 1
        with self.assertRaises(Denied):
            restarted.confirm(trainer, draft)
        with self.assertRaises(Denied):
            billing("unused-approval").approved_order(trainer, "unused-approval")
        before.confirm(trainer, existing)
        self.assertEqual(pending.details(trainer, draft)[1], [])
        self.assertEqual([method for method, _, _ in self.calls], ["POST"])
        self.assertEqual(self.last(existing)["created_at"], self.now - 2)

    def last(self, order):
        return self.b.details(self.staff.admin, order)[1][0]

    def test_documented_post_and_keyed_get_with_no_invented_settlement_date(self):
        key_field = "apikey"
        order = self.invoice()
        method, path, body = self.calls[0]
        self.assertEqual((method, path), ("POST", "/v1/bill"))
        self.assertEqual(body, {"amount": "340.00", "method": "sbp", "ttl": 60,
                                "description": "Учебный счёт за занятие",
                                "send_sms": False, "login": "fixture-login", key_field: "fixture-key"})
        self.assertEqual(self.last(order)["number"], str(self.sequence))
        self.b.poll()
        self.assertEqual(len(self.calls), 1)
        self.now += 7
        self.b.poll()
        method, path, body = self.calls[1]
        self.assertEqual((method, urlsplit(path).path, body), ("GET", "/v1/bill/status", None))
        self.assertEqual(parse_qs(urlsplit(path).query), {
            "number": [str(self.sequence)], "login": ["fixture-login"], key_field: ["fixture-key"]})
        row = self.last(order)
        self.assertEqual((row["state"], row["paid_at"], row["created_at"], row["confirmed_at"]),
                         ("paid", None, self.now - 7, self.now))
        lines = self.b.monthly_report("2026-11")["lines"]
        self.assertEqual(len(lines), 1)
        self.assertIn("✅ Счёт №1 · 340 ₽\nВыставлен 30.11.2026 (по боту) · Дата оплаты уточняется", lines[0])
        self.assertTrue(self.b.report("2026-11").endswith("340 ₽"))
        self.b.poll()
        self.restart()
        self.b.confirm(self.staff.trainer, order)
        self.assertEqual(len(self.calls), 2)

    def test_poll_distinguishes_an_idle_cycle_from_failed_status_requests(self):
        order = self.invoice()
        self.assertIsNone(self.b.sync())
        self.now += 7
        self.status_data = {"status": None}
        with self.assertLogs(level="WARNING"):
            self.assertIs(self.b.sync(), False)
        self.assertIsNone(self.b.sync())
        self.now = int(self.last(order)["next_poll"])
        self.status_data = {"status": 15, "number": str(self.sequence + 1)}
        with self.assertLogs(level="WARNING"):
            self.assertIs(self.b.sync(), False)
        self.now = int(self.last(order)["next_poll"])
        self.status_data = {"status": 15, "number": str(self.sequence)}
        self.assertIs(self.b.sync(), True)

    def test_history_adapter_reads_utc_page_and_rejects_invalid_response(self):
        page = [{"type":"payment", "number":120001, "created":"2026-11-30T20:58:00Z"}]
        transport = MagicMock(return_value={"code":0,"data":{"transactions":page}})
        provider = LifePay("fixture-login","fixture-key",transport=transport)
        self.assertEqual(provider.transactions("2026-11-30",10,10), page)
        method, url, payload = transport.call_args.args
        self.assertEqual((method,urlsplit(url).path,payload), ("GET","/v1/transactions",None))
        query = parse_qs(urlsplit(url).query)
        self.assertEqual([query[k] for k in ("date","offset","limit")], [["2026-11-30"],["10"],["10"]])
        transport.return_value = {"code":0,"data":{"transactions":None}}
        with self.assertRaises(ProviderError):
            provider.transactions("2026-11-30",0,10)

    def test_status_adapter_preserves_explicit_conflicts(self):
        order = self.invoice()
        for extra in ({"type":"refund"}, {"amount":"9999.99"},
                      {"number":self.sequence + 1, "amount":"340.00", "type":"payment"}):
            with self.subTest(extra=extra):
                self.status_data = {"status":10, **extra}
                self.now = int(self.last(order)["next_poll"])
                self.b.poll()
                self.assertEqual(self.last(order)["state"], "review")
                self.assertIn(" 0 ₽", self.b.report("2026-11"))
        self.restart()
        self.status_data = {"status":10}
        self.now = int(self.last(order)["next_poll"])
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "review")
        self.status_data = {"status":10, "number":self.sequence}
        self.now = int(self.last(order)["next_poll"])
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "review")
        self.status_data = {"status":10, "number":self.sequence, "type":"payment", "amount":"340.00"}
        self.now = int(self.last(order)["next_poll"])
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "paid")

    def test_conflicting_creation_is_quarantined_with_number_and_no_retry(self):
        self.create_data["amount"] = "9999.99"
        order = self.invoice()
        self.restart()
        self.b.confirm(self.staff.trainer, order)
        self.now += 60
        self.b.poll()
        row = self.last(order)
        self.assertEqual((row["number"], row["url"], row["state"]), (str(self.sequence), None, "review"))
        self.assertEqual([method for method, path, payload in self.calls], ["POST"])
        self.assertIn(" 0 ₽", self.b.report("2026-11"))

    def test_pilot_rejects_simulator_notifications(self):
        with self.assertRaises(Denied):
            self.b.record_sim_notification({"type": "payment", "status": "success"})

    def test_provider_issue_day_wins_at_moscow_midnight(self):
        self.now = payment_time("2026-11-30T23:59:59+03:00")
        self.create_data["created"] = self.now + 1
        order = self.invoice()
        self.now += 10
        self.b.poll()
        self.restart()
        self.assertEqual(self.last(order)["issued_at"], self.create_data["created"])
        self.assertFalse(self.b.monthly_report("2026-11")["lines"])
        dec = self.b.monthly_report("2026-12")
        self.assertTrue(dec["summary"].endswith("340 ₽"))
        self.assertIn("Выставлен 01.12.2026 · Дата оплаты уточняется", dec["lines"][0])
        self.b.reconcile_payment(self.staff.admin, self.last(order)["number"], "340.00",
                                 "2026-11-30T21:00:02Z")
        row = self.b.monthly_report("2026-12")["lines"][0]
        self.assertIn("Выставлен 01.12.2026 · Оплата 01.12.2026", row)

    def test_unusable_provider_issue_date_keeps_the_bill(self):
        for value in ("bad", True, 253402300799, self.now - 86400, -1):
            with self.subTest(created=value):
                self.create_data["created"] = value
                order = self.invoice()
                self.assertIsNone(self.last(order)["issued_at"])
                row = self.b.monthly_report("2026-11")["lines"][0]
                self.assertTrue(row.startswith("🕒 "))
                self.assertIn("Выставлен 30.11.2026 (по боту)", row)

    def test_cross_month_report_then_statement_reconciliation(self):
        order = self.invoice()
        self.now = payment_time("2026-12-01T00:00:05+03:00")
        self.b.poll()
        number = self.last(order)["number"]
        for month in ("2026-11", "2026-12"):
            self.assertIn("Оплат с неуточнённым месяцем: 1", self.b.report(month))
            self.assertIn("месяц на сверке", self.b.monthly_report(month)["lines"][0])
        for month in ("2026-10", "2027-01"):
            self.assertTrue(self.b.report(month).endswith("0 ₽"))
        with self.assertRaises(Denied):
            self.b.reconcile_payment(self.staff.trainer, number, "340.00", "2026-11-30T21:00:00Z")
        for wrong, amount, stamp in (("123", "340.00", "2026-11-30T21:00:00Z"),
                                     (number, "10001", "2026-11-30T21:00:00Z"),
                                     (number, "340.00", "2026-12-01T00:00:00")):
            with self.assertRaises(ValueError):
                self.b.reconcile_payment(self.staff.admin, wrong, amount, stamp)
        for _ in range(2):
            self.b.reconcile_payment(self.staff.admin, number, "340.00", "2026-11-30T21:00:00Z")
        self.restart()
        self.assertTrue(self.b.report("2026-11").endswith("0 ₽"))
        self.assertTrue(self.b.report("2026-12").endswith("340 ₽"))
        with self.assertRaises(ValueError):
            self.b.reconcile_payment(self.staff.admin, number, "340.00", "2026-11-30T20:59:59Z")

    def test_legacy_paid_without_lower_bound_and_excludes_other_issuers(self):
        self.b.set_issuer(self.staff.owner, self.staff.manager, True)
        self.invoice(self.staff.manager)
        self.now += 8
        self.b.poll()
        self.assertTrue(self.b.report("2026-11").endswith("0 ₽"))
        order = self.invoice()
        self.now += 8
        self.b.poll()
        with connection(self.path, write=True) as db:
            db.execute("UPDATE attempts SET created_at=NULL WHERE order_id=?", (order,))
        for month in ("2026-10", "2026-11"):
            self.assertIn("Итог неполный", self.b.report(month))
        self.assertTrue(self.b.report("2026-12").endswith("0 ₽"))

    def test_mixed_sbp_links_keep_number_for_status_but_are_not_offered(self):
        for web, direct in (("A"*32, "B"*32), ("A"*32, "A"*32 + "?sum=34000"),
                            ("A"*32 + "?sum=100&cur=RUB",)*2):
            with self.subTest(direct=direct):
                self.create_data.update(paymentUrlWeb="https://web.qr.nspk.ru/" + web,
                                        paymentUrl="https://qr.nspk.ru/" + direct)
                attempt = self.last(self.invoice())
                self.assertEqual((attempt["state"], attempt["number"], attempt["url"]),
                                 ("review", str(self.sequence), None))
        self.now += 8
        self.b.poll()
        self.assertEqual(self.last(attempt["order_id"])["state"], "paid")

    def test_missing_web_link_fallback_missing_number_and_duplicate_number(self):
        self.create_data.update(paymentUrlWeb=None, paymentUrl="https://qr.nspk.ru/fallback")
        first = self.invoice()
        self.assertEqual(self.last(first)["url"], "https://qr.nspk.ru/fallback")
        self.create_data.update(number=int(self.last(first)["number"]))
        second = self.invoice()
        self.assertEqual((self.last(second)["state"], self.last(second)["number"]), ("review", None))
        self.create_data["number"] = None
        third = self.invoice()
        self.restart()
        self.b.confirm(self.staff.trainer, second)
        self.b.confirm(self.staff.trainer, third)
        self.assertEqual(len(self.calls), 3)
        self.assertIn("Спорных попыток: 2", self.b.report("2026-11"))
        with self.assertRaises(Denied):
            self.b.reconcile(second, "release")
        with self.assertRaises(Denied):
            self.b.receipt_event(str(self.sequence), {})

    def test_unrecognised_link_preserves_number_and_status(self):
        self.create_data["paymentUrlWeb"] = "https://example.test/payment"
        order = self.invoice()
        attempt = self.last(order)
        self.assertEqual((attempt["state"], attempt["number"], attempt["url"]),
                         ("review", str(self.sequence), None))
        self.now += 8
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "paid")

    def test_unmatched_status_number_missing_result_and_timeout_recover(self):
        order = self.invoice()
        self.now += 8
        self.provider._transport = lambda *args: {"code": 0, "data": {"120000": {"status": 10}}}
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "review")
        self.assertIsNone(self.last(order)["confirmed_at"])
        self.now += 600
        self.status_data = {"status": None, "msg": "Не найден"}
        self.provider._transport = self.exchange
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "review")
        self.now += 600
        self.status_data = {"status": 10}
        self.b.poll()
        self.assertEqual(self.last(order)["state"], "paid")

    def test_ambiguous_transport_error_does_not_repost(self):
        self.provider._transport = MagicMock(side_effect=TimeoutError())
        order = self.invoice()
        self.assertEqual(self.last(order)["state"], "review")
        self.restart()
        self.b.confirm(self.staff.trainer, order)
        self.provider._transport.assert_called_once()

    def test_draft_key_retry_across_workers_and_restart(self):
        def deliver(_):
            return self.b.draft(self.staff.trainer, request_key="telegram-42")
        with ThreadPoolExecutor(max_workers=6) as pool:
            ids = list(pool.map(deliver, range(12)))
        self.assertEqual(len(set(ids)), 1)
        self.restart()
        self.assertEqual(deliver(None), ids[0])
        self.assertNotEqual(self.b.draft(self.staff.trainer, "telegram-43"), ids[0])
        self.b.set_issuer(self.staff.owner, self.staff.trainer, False)
        with self.assertRaises(Denied):
            deliver(None)

    def test_overlapping_observations_cannot_undo_newer_payment(self):
        order = self.invoice()
        self.now += 8
        first_request = Event()
        resumed = Event()
        number = self.last(order)["number"]

        def slow_status(_number):
            if not first_request.is_set():
                first_request.set()
                if not resumed.wait(timeout=3):
                    raise AssertionError("Опрос не завершился")
                return {"number": number, "status": 15}
            return {"number": number, "status": 10}

        self.provider.status = slow_status
        with ThreadPoolExecutor(max_workers=2) as pool:
            older = pool.submit(self.b.poll)
            try:
                self.assertTrue(first_request.wait(timeout=3))
                self.now += 31
                self.b.poll()
            finally:
                resumed.set()
            older.result(timeout=3)
        self.assertEqual(self.last(order)["state"], "paid")

    def test_mismatched_amount_or_nonpayment_status_cannot_confirm(self):
        order = self.invoice()
        number = self.last(order)["number"]
        for entry in ({"amount": "9999.99"}, {"type": "refund"}, {"status": True}):
            self.provider.status = lambda _, override=entry: {"number": number, "status": 10, **override}
            self.now += 600
            self.b.poll()
            self.assertEqual(self.last(order)["state"], "review")

    def test_current_unpaid_status_after_ttl_keeps_full_report_and_polls_slowly(self):
        for amount in AMOUNTS:
            order = self.b.draft(self.staff.trainer)
            self.b.choose(self.staff.trainer, order, f"rubles-{amount}", "")
            self.b.confirm(self.staff.trainer, order)
        self.now += 8
        self.b.poll()
        self.assertTrue(self.b.report("2026-11").endswith("57 715 ₽"))
        unpaid = self.invoice()
        self.now += 3700
        self.status_data = {"status": 15}
        self.b.poll()
        attempt = self.last(unpaid)
        self.assertEqual((attempt["state"], attempt["code"]), ("review", 15))
        self.assertGreaterEqual(attempt["delay"], 300)
        self.assertTrue(self.b.report("2026-11").endswith("57 715 ₽"))
        self.assertTrue(self.b.report("2026-12").endswith("0 ₽"))
        self.now += 3700
        self.status_data = {"status": 10}
        self.b.poll()
        self.assertEqual(self.last(unpaid)["state"], "paid")
        self.assertIn("Итог неполный", self.b.report("2026-11"))

    def test_stop_releases_unstarted_polls(self):
        a, b = self.invoice(), self.invoice()
        self.now += 8
        self.b.poll(stop_requested=lambda: len(self.calls) >= 3)
        self.assertEqual([self.last(x)["state"] for x in (a, b)], ["paid", "waiting"])
        self.b.poll()
        self.assertEqual(self.last(b)["state"], "paid")

    def test_invoice_purpose_is_snapshotted_before_confirmation(self):
        order = self.b.draft(self.staff.trainer)
        self.b.choose(self.staff.trainer, order, f"rubles-{AMOUNTS[0]}", "")
        with patch("billing.DESCRIPTION", "Будущая услуга"):
            self.b.confirm(self.staff.trainer, order)
        self.assertEqual(self.calls[0][2]["description"], "Учебный счёт за занятие")

    def test_stale_release_cannot_unlock_a_newer_ambiguous_attempt(self):
        from billing import TRAINER
        demo = Billing(Path(self.tmp.name) / "demo.sqlite3")
        order = demo.draft(TRAINER)
        demo.choose(TRAINER, order, f"rubles-{AMOUNTS[0]}", "")
        generation = 0
        for _ in range(2):
            with connection(demo.path, write=True) as db:
                db.execute("UPDATE sim_settings SET fault='before_create'")
            demo.confirm(TRAINER, order, generation)
            attempt = demo.details(TRAINER, order)[1][0]["id"]
            if not generation:
                demo.reconcile(order, "release", expected_attempt_id=attempt)
                generation = attempt
        for old in (None, generation):
            with self.assertRaises(ValueError):
                demo.reconcile(order, "release", expected_attempt_id=old)
        self.assertTrue(demo.details(TRAINER, order)[1][0]["active"])
        demo.reconcile(order, "release", expected_attempt_id=attempt)

    def test_https_failures_are_sanitized_and_never_retried(self):
        live = LifePay("fixture-login", "fixture-key")
        for code, body in ((307, b""), (200, b"{}" * 33000), (200, b"invalid")):
            with patch("lifepay.http.client.HTTPSConnection") as factory:
                conn = factory.return_value
                response = conn.getresponse.return_value
                response.status, response.read.return_value = code, body
                with self.assertRaises(ProviderError) as error:
                    live.status("120000")
                factory.assert_called_once_with("api.life-pay.ru", timeout=10)
                conn.request.assert_called_once()
                conn.close.assert_called_once()
                self.assertNotIn("fixture", str(error.exception))
                self.assertIsNone(error.exception.__context__)


if __name__ == "__main__":
    unittest.main()
