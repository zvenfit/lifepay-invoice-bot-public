"""Cloud invocation, durability boundaries and release packaging with synthetic data."""
from base64 import b64encode
from concurrent.futures import TimeoutError as AttachTimeout
from concurrent.futures import wait
from contextlib import contextmanager, nullcontext, redirect_stderr, redirect_stdout
from datetime import datetime, timedelta, timezone
from email.utils import formatdate
from hashlib import sha256
from io import BytesIO, StringIO
import json
from pathlib import Path
from socket import timeout as SocketTimeout
from tempfile import TemporaryDirectory
from threading import Event, Lock, Timer
from types import SimpleNamespace
import unittest
from unittest.mock import ANY, Mock, call, patch
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit
from zipfile import ZipFile

from billing import AMOUNTS, DESCRIPTION, Billing
from cloud_function import TIMER, classify, handler, run
from cloud_state import StateBusy, StateUnavailable, YdbState, query_session_pool, restore_pair, snapshot_pair
from database import connection
from ops import backup
from scripts.cloud_package import MODULES, package, prepare_import, verify_version
from scripts.deploy_cloud import (CREATE_VERSION_METADATA, DeploymentError, FUNCTIONS, exchange, publish, request,
                                  select_candidate, version_creation_key)
from telegram_bot import BUTTON_TTL
from telegram_transport import TelegramAPI, TelegramAPIError, TelegramNotSent
from test_telegram import FakeProvider, FakeTelegram, OWNER, MANAGER, TRAINER


class MemoryState:
    def __init__(self):
        self.data = b""
        self.holder = None
        self.fail_save = False

    def create_schema(self, *, deadline=None):
        pass

    def retryable(self, error):
        return isinstance(error, (ConnectionError, TimeoutError))

    @contextmanager
    def lease(self, *, initialize=False, retry_busy=False, acquire_deadline=None, release_deadline=None):
        if self.holder is not None or (not initialize and not self.data):
            raise StateUnavailable("State unavailable")
        holder = self.holder = object()
        try:
            yield holder, self.data
        finally:
            self.holder = None

    def save(self, holder, data, *, deadline=None):
        if self.fail_save or holder is not self.holder:
            raise StateUnavailable("Checkpoint unavailable")
        self.data = data


class CloudTest(unittest.TestCase):
    def setUp(self):
        self.state = MemoryState()
        self.api = FakeTelegram()
        self.provider = FakeProvider()
        self.login = "synthetic"
        self.settings = {"trainer_id": TRAINER, "owner_id": OWNER, "manager_id": MANAGER, "issuance_paused": True,
                         "invoice": {"prices_rubles": list(AMOUNTS), "description": DESCRIPTION}}
        self.update_id = 0
        self.now = 1795948800

    def invoke(self, event):
        return run(event, classify(event), self.state, self.settings, self.api, self.provider,
                   login=self.login, clock=lambda: self.now)

    def telegram(self, actor, *, text="/start", label=None):
        self.update_id += 1
        user = {"id": actor, "is_bot": False}
        message = {"message_id": 17, "chat": {"id": actor, "type": "private"}}
        if label is None:
            event = {"update_id": self.update_id, "message": {**message, "from": user, "text": text}}
        else:
            keyboard = self.api.last(actor)["reply_markup"]["inline_keyboard"]
            token = next(button["callback_data"] for row in keyboard for button in row if button["text"] == label)
            event = {"update_id": self.update_id, "callback_query": {
                "id": str(self.update_id), "from": user, "data": token, "message": message,
            }}
        return event

    def invoice_confirmation(self):
        self.invoke({"operation": "initialize"})
        self.settings["issuance_paused"] = False
        self.invoke(self.telegram(TRAINER))
        for label in ("Новый счёт", "875 ₽", "Без пометки"):
            self.invoke(self.telegram(TRAINER, label=label))
        return self.telegram(TRAINER, label="Получить ссылку")

    def stored_attempts(self):
        with TemporaryDirectory() as directory:
            restore_pair(Path(directory), self.state.data)
            with connection(Path(directory) / "billing.sqlite3") as db:
                return [tuple(row) for row in db.execute("SELECT state,number,receipt FROM attempts ORDER BY id")]

    def test_paused_initialization_and_health_without_sending_messages(self):
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"})
        self.invoke({"operation": "initialize"})
        original = self.state.data
        self.invoke({"operation": "health"})
        self.invoke({"operation": "initialize"})
        self.assertEqual(self.state.data, original)
        self.assertEqual(self.api.history, [])
        self.assertEqual(self.provider.creations, [])
        update = self.telegram(TRAINER)
        self.invoke(update)
        self.invoke(update)
        replies = [params for action, params in self.api.history if action == "sendMessage"]
        self.assertEqual(len(replies), 1)
        self.assertIn("приостановлено", replies[0]["text"])

    def test_report_retries_only_the_busy_state_acquisition(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        self.api.history.clear()
        state = YdbState(None, Mock())
        elapsed = 0
        attempts = []

        def wait_for_lease(seconds):
            nonlocal elapsed
            elapsed += seconds

        def acquire_after_start(holder, *, initialize, deadline, note_possible_commit):
            attempts.append(elapsed)
            self.assertEqual(self.api.history, [])
            if elapsed < 1.5:
                raise StateBusy()
            note_possible_commit()
            return self.state.data

        with patch.object(state, "acquire", side_effect=acquire_after_start) as acquire, \
                patch.object(state, "save"), patch.object(state, "release") as release, \
                patch("cloud_state.time.sleep", side_effect=wait_for_lease), \
                patch("cloud_state.time.monotonic", side_effect=lambda: elapsed):
            run(report, "telegram", state, self.settings, self.api, self.provider,
                login=self.login, clock=lambda: self.now, deadline=38)

        holder = acquire.call_args.args[0]
        self.assertEqual(attempts, [0, 0.25, 0.75, 1.75])
        self.assertEqual(acquire.call_args_list, [call(holder, initialize=False, deadline=38,
                                                      note_possible_commit=ANY)] * len(attempts))
        release.assert_called_once_with(holder, deadline=59)
        self.assertEqual([method for method, _ in self.api.history], ["editMessageText", "answerCallbackQuery"])

    def test_home_report_uses_moscow_month_at_click_and_pins_explicit_selection(self):
        self.now = datetime(2026, 12, 31, 20, 59, tzinfo=timezone.utc).timestamp()
        self.invoke({"operation": "initialize"})
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor))
        self.now += 120  # 00:01 in Moscow, still December in UTC.
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor, label="Отчёт за месяц"))
            self.assertIn("Январь 2027", self.api.last(actor)["text"])
            for label in ("Выбрать другой месяц", "Изменить год", "2026", "Декабрь", "Обновить"):
                self.invoke(self.telegram(actor, label=label))
            self.assertIn("Декабрь 2026", self.api.last(actor)["text"])

    def test_legacy_report_shortcut_and_calendar_use_their_own_keyboards(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        menu = self.telegram(OWNER, label="Отчёт за месяц")
        menu["callback_query"]["message"]["reply_markup"] = self.api.last(OWNER)["reply_markup"]
        # Older home buttons stored the same month parameter as calendar buttons.
        with TemporaryDirectory() as directory:
            root = Path(directory)
            restore_pair(root, self.state.data)
            with connection(root / "telegram.sqlite3", write=True) as db:
                token = menu["callback_query"]["data"]
                spec = json.loads(db.execute("SELECT spec FROM telegram_buttons WHERE token=?", (token,)).fetchone()[0])
                spec["params"] = {"month": "2026-11"}
                db.execute("UPDATE telegram_buttons SET spec=? WHERE token=?", (json.dumps(spec), token))
            self.state.data = snapshot_pair(root)
        self.now += 4 * 86400
        self.invoke(menu)
        self.assertIn("Декабрь 2026", self.api.last(OWNER)["text"])
        self.invoke(self.telegram(OWNER, label="Выбрать другой месяц"))
        november = self.telegram(OWNER, label="Ноябрь")
        november["callback_query"]["message"]["reply_markup"] = self.api.last(OWNER)["reply_markup"]
        self.invoke(november)
        self.assertIn("Ноябрь 2026", self.api.last(OWNER)["text"])

    def test_pending_report_rechecks_payment_and_keeps_original_month(self):
        self.now = datetime(2026, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp()
        self.invoke(self.invoice_confirmation())
        self.settings["issuance_paused"] = True
        self.invoke(self.telegram(MANAGER))
        report = self.telegram(MANAGER, label="Отчёт за месяц")
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(report)
        self.assertIn("— 0 ₽", self.api.last(MANAGER)["text"])
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
        self.now += 120
        self.invoke(report)
        self.assertIn("Ноябрь 2026 · Оплачено по ссылкам тренера — 875 ₽", self.api.last(MANAGER)["text"])
        self.invoke(self.telegram(MANAGER, label="Обновить"))
        self.assertIn("Ноябрь 2026", self.api.last(MANAGER)["text"])
        self.assertEqual(len(self.provider.creations), 1)

    def test_lost_report_response_cannot_overwrite_refresh_or_month_change(self):
        self.invoke(self.invoice_confirmation())
        self.settings["issuance_paused"] = True
        for actor in (OWNER, MANAGER):
            self.invoke(self.telegram(actor))
        pending = []
        for actor in (OWNER, MANAGER):
            report = self.telegram(actor, label="Отчёт за месяц")
            self.api.failure = TelegramAPIError(None)  # Edit visible, response lost.
            with self.assertRaises(TelegramAPIError):
                self.invoke(report)
            pending.append(report)
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
        self.invoke(self.telegram(OWNER, label="Обновить"))
        self.assertIn("— 875 ₽", self.api.last(OWNER)["text"])
        for label in ("Выбрать другой месяц", "Октябрь"):
            self.invoke(self.telegram(MANAGER, label=label))
        self.assertIn("Октябрь 2026", self.api.last(MANAGER)["text"])
        self.api.history.clear()
        for report in pending:
            self.invoke(report)
        self.assertEqual([method for method, _ in self.api.history], ["answerCallbackQuery"] * 2)

    def test_report_retry_is_independent_of_other_chats_and_messages(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(MANAGER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        other = self.telegram(OWNER, label="Отчёт за месяц")
        other["callback_query"]["message"]["message_id"] += 1
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(report)
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.invoke(other)
        self.api.history.clear()
        self.invoke(report)
        self.assertEqual(self.api.last(OWNER)["message_id"], report["callback_query"]["message"]["message_id"])

    def test_slow_callback_ack_does_not_delay_report_or_hold_lease(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        original_call = self.api.call
        elapsed = 0
        observed = []

        def telegram_call(method, params):
            nonlocal elapsed
            observed.append((method, elapsed, self.state.holder is not None))
            if method == "answerCallbackQuery":
                elapsed += 5
                raise TelegramAPIError(None)
            return original_call(method, params)

        with patch.object(self.api, "call", side_effect=telegram_call) as transport, \
                patch("cloud_function.time.monotonic", side_effect=lambda: elapsed):
            self.assertTrue(self.invoke(report)["ok"])
        transport.assert_called_with("answerCallbackQuery", {"callback_query_id": report["callback_query"]["id"]})
        self.assertEqual(observed, [("editMessageText", 0, True), ("answerCallbackQuery", 0, False)])
        self.assertIn("Отчёт за месяц", self.api.last(OWNER)["text"])
        self.assertEqual(self.provider.creations, [])

    def test_report_ack_is_attempted_after_failure_outside_the_lease(self):
        self.invoke({"operation": "initialize"})
        send, save, lease = self.api.call, self.state.save, self.state.lease
        for stage in ("delivery", "checkpoint", "release"):
            with self.subTest(stage=stage):
                self.invoke(self.telegram(OWNER))
                report = self.telegram(OWNER, label="Отчёт за месяц")
                primary_error = TelegramAPIError(503) if stage == "delivery" else StateUnavailable(stage)
                calls = []

                def telegram_call(method, params):
                    calls.append((method, self.state.holder is not None))
                    if method == "answerCallbackQuery":
                        raise TelegramAPIError(400)
                    result = send(method, params)
                    if stage == "delivery":
                        raise primary_error  # Telegram may have delivered the edit before the reply was lost.
                    return result

                def save_state(*args, **kwargs):
                    if stage == "checkpoint" and calls:
                        raise primary_error
                    return save(*args, **kwargs)

                @contextmanager
                def release_state(**kwargs):
                    with lease(**kwargs) as held:
                        yield held
                    if stage == "release":
                        raise primary_error

                with patch.object(self.api, "call", side_effect=telegram_call) as transport, \
                        patch.object(self.state, "save", side_effect=save_state), \
                        patch.object(self.state, "lease", release_state), self.assertRaises(type(primary_error)) as failed:
                    self.invoke(report)
                self.assertIs(failed.exception, primary_error)
                transport.assert_called_with("answerCallbackQuery", {"callback_query_id": report["callback_query"]["id"]})
                self.assertEqual(calls, [("editMessageText", True), ("answerCallbackQuery", False)])

    def test_malformed_callback_response_preserves_report_result(self):
        self.invoke({"operation": "initialize"})
        send = self.api.call

        def telegram_call(method, params):
            if method == "answerCallbackQuery":
                # urllib can raise ValueError while parsing a malformed redirect.
                raise ValueError("private response details")
            return send(method, params)

        for failure in (None, TelegramAPIError(503)):
            with self.subTest(failure=failure):
                self.invoke(self.telegram(OWNER))
                report = self.telegram(OWNER, label="Отчёт за месяц")
                self.api.failure = failure
                with patch.object(self.api, "call", side_effect=telegram_call), self.assertLogs(level="WARNING") as logs:
                    if failure is None:
                        self.assertTrue(self.invoke(report)["ok"])
                    else:
                        with self.assertRaises(TelegramAPIError) as failed:
                            self.invoke(report)
                        self.assertIs(failed.exception, failure)
                self.assertIn("ValueError", logs.output[0])
                self.assertNotIn("private response details", logs.output[0])

    def test_pending_report_survives_button_expiry_and_malformed_ack(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        new_click = self.telegram(OWNER, label="Отчёт за месяц")
        self.now += BUTTON_TTL - 30
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(report)
        original = self.api.last(OWNER)
        self.now += 60
        self.api.history.clear()
        self.invoke(new_click)
        self.assertEqual([method for method, _ in self.api.history], ["answerCallbackQuery"])
        self.assertIn("устарела", self.api.history[0][1]["text"])

        calls = []
        send = self.api.call

        def malformed_ack(method, params):
            calls.append((method, self.state.holder is not None))
            if method == "answerCallbackQuery":
                raise ValueError("Invalid IPv6 URL")
            return send(method, params)

        with patch.object(self.api, "call", side_effect=malformed_ack) as transport, self.assertLogs(level="WARNING"):
            self.assertTrue(self.invoke(report)["ok"])
        self.assertEqual(calls, [("editMessageText", True), ("answerCallbackQuery", False)])
        transport.assert_called_with("answerCallbackQuery", {"callback_query_id": report["callback_query"]["id"]})
        self.assertEqual(self.api.last(OWNER), original)
        self.invoke(report)
        self.assertEqual(sum(method == "editMessageText" for method, _ in self.api.history), 1)

    def test_delivered_report_retry_after_expiry_only_acknowledges_outside_lease(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        fresh_click = self.telegram(OWNER, label="Отчёт за месяц")
        self.now += BUTTON_TTL - 30
        self.invoke(report)
        self.now += 60
        self.invoke(fresh_click)
        self.assertIn("устарела", self.api.history[-1][1]["text"])

        holders = []

        def malformed_ack(method, params):
            holders.append(self.state.holder)
            raise ValueError("Invalid IPv6 URL")

        with patch.object(self.api, "call", side_effect=malformed_ack) as transport, self.assertLogs(level="WARNING"):
            self.assertTrue(self.invoke(report)["ok"])
        self.assertEqual(holders, [None])
        transport.assert_called_once_with("answerCallbackQuery", {"callback_query_id": report["callback_query"]["id"]})

    def test_expired_button_retry_preserves_start_hint_after_lost_ack(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        expired = self.telegram(OWNER, label="Отчёт за месяц")
        self.now += BUTTON_TTL + 1
        lease = self.state.lease

        @contextmanager
        def lost_release(**kwargs):
            with lease(**kwargs) as held:
                yield held
            raise StateUnavailable("Release response lost")

        with patch.object(self.api, "call", side_effect=TelegramNotSent()) as first, \
                patch.object(self.state, "lease", lost_release), self.assertRaises(StateUnavailable):
            self.invoke(expired)
        ack = {"callback_query_id": expired["callback_query"]["id"],
               "text": "Кнопка уже использована или устарела. Откройте /start."}
        first.assert_called_once_with("answerCallbackQuery", ack)

        retries = []

        def record_retry(method, params):
            retries.append((method, params, self.state.holder))

        with patch.object(self.api, "call", side_effect=record_retry):
            self.assertTrue(self.invoke(expired)["ok"])
            self.assertTrue(self.invoke({**expired, "update_id": self.update_id + 1})["ok"])
        self.assertEqual(retries, [("answerCallbackQuery", ack, None)] * 2)
        self.assertEqual(self.provider.creations, [])

    def test_incomplete_edit_error_retries_report_without_sending_a_copy(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        self.api.history.clear()
        self.api.failure = TelegramAPIError(None)  # The edit may already be visible.
        with self.assertRaises(TelegramAPIError):
            self.invoke(report)
        original = self.api.last(OWNER)
        api = TelegramAPI("54321:fixture")
        send = self.api.call

        def retry(method, params):
            if method == "editMessageText":
                self.assertEqual(params, original)
                return api.call(method, params)
            return send(method, params)

        def bad_request(body):
            return HTTPError("https://example.invalid", 400, "Bad Request", {}, body)

        stalled = BytesIO()
        stalled.read = Mock(side_effect=SocketTimeout())
        unchanged = BytesIO(b'{"ok":false,"error_code":400,"description":"Bad Request: message is not modified"}')
        with patch.object(self.api, "call", side_effect=retry) as calls, \
                patch.object(api._opener, "open", side_effect=[bad_request(stalled), bad_request(unchanged)]):
            with self.assertRaises(TelegramAPIError) as failed:
                self.invoke(report)
            self.assertTrue(failed.exception.retryable)
            self.assertTrue(self.invoke(report)["ok"])
            self.assertTrue(self.invoke(report)["ok"])
        methods = [args[0] for args, _ in calls.call_args_list]
        self.assertEqual(methods.count("editMessageText"), 2)
        self.assertNotIn("sendMessage", methods)

    def test_report_ack_is_skipped_when_release_reaches_telegram_deadline(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        self.api.history.clear()
        elapsed = 34
        lease = self.state.lease

        @contextmanager
        def delayed_release(**kwargs):
            nonlocal elapsed
            with lease(**kwargs) as held:
                yield held
            elapsed = 50

        with patch.object(self.state, "lease", delayed_release), \
                patch("cloud_function.time.monotonic", side_effect=lambda: elapsed):
            self.assertTrue(run(report, "telegram", self.state, self.settings, self.api, self.provider,
                                login=self.login, clock=lambda: self.now, deadline=38)["ok"])
        self.assertEqual([method for method, _ in self.api.history], ["editMessageText"])

    def test_timed_lease_retries_busy_only_for_telegram_within_the_acquire_deadline(self):
        state = YdbState(None, Mock())
        for error, retry_busy, expected in ((StateBusy, True, [0, 0.25, 0.75, 1.75]),
                                            (StateBusy, False, [0]), (StateUnavailable, True, [0])):
            with self.subTest(error=error, retry_busy=retry_busy):
                elapsed = 0
                attempts = []

                def wait_for_lease(seconds):
                    nonlocal elapsed
                    elapsed += seconds

                def occupied(*args, **kwargs):
                    attempts.append(elapsed)
                    raise error()

                with patch.object(state, "acquire", side_effect=occupied), patch.object(state, "release") as release, \
                        patch("cloud_state.time.sleep", side_effect=wait_for_lease), \
                        patch("cloud_state.time.monotonic", side_effect=lambda: elapsed), self.assertRaises(error):
                    with state.lease(retry_busy=retry_busy, acquire_deadline=2, release_deadline=5):
                        self.fail("No lease should reach the handler")
                self.assertEqual(attempts, expected)
                self.assertLess(elapsed, 2)
                release.assert_not_called()

    def test_route_probe_time_counts_towards_report_deadline(self):
        self.invoke({"operation": "initialize"})
        self.invoke(self.telegram(OWNER))
        report = self.telegram(OWNER, label="Отчёт за месяц")
        self.api.history.clear()
        elapsed = 0
        env = {"ZVENFIT_CLOUD_CONFIG": json.dumps(self.settings), "ZVENFIT_ISSUANCE_MODE": "paused",
               "ZVENFIT_TELEGRAM_BOT_TOKEN": "1234:fixture", "ZVENFIT_TELEGRAM_API_FALLBACK_IPV4": "192.0.2.1",
               "ZVENFIT_LIFEPAY_LOGIN": self.login, "ZVENFIT_LIFEPAY_API_KEY": "fixture"}

        def prepare_route():
            nonlocal elapsed
            elapsed += 18

        monthly_report = Billing.monthly_report
        report_delay = 22

        def calculate_report(billing, month, page=0):
            nonlocal elapsed, report_delay
            elapsed += report_delay
            report_delay = 0
            return monthly_report(billing, month, page)

        with patch.dict("os.environ", env, clear=True), patch("cloud_function.time.monotonic", side_effect=lambda: elapsed), \
                patch("cloud_function.TelegramAPI", return_value=self.api), \
                patch.object(self.api, "prepare_route", create=True, side_effect=prepare_route), \
                patch.object(Billing, "monthly_report", calculate_report), \
                patch("cloud_function.ydb_state", return_value=self.state), \
                patch("cloud_function.LifePay", return_value=self.provider), self.assertLogs(level="ERROR"):
            with self.assertRaisesRegex(RuntimeError, "Облачный вызов не завершён"):
                handler(report, None)
        self.assertEqual(self.api.history, [("answerCallbackQuery", {"callback_query_id": report["callback_query"]["id"]})])

    def test_start_keeps_the_reply_when_the_checkpoint_crosses_the_deadline(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        elapsed = 36
        save = self.state.save

        def slow_checkpoint(holder, data, *, deadline=None):
            nonlocal elapsed
            save(holder, data)
            elapsed = 39

        with patch("cloud_function.time.monotonic", side_effect=lambda: elapsed), \
                patch.object(self.state, "save", side_effect=slow_checkpoint), self.assertRaises(TelegramNotSent):
            run(update, "telegram", self.state, self.settings, self.api, self.provider,
                login=self.login, clock=lambda: self.now, deadline=38)

        self.assertEqual(self.api.history, [])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])

    def test_start_keeps_the_reply_when_the_claim_checkpoint_response_is_lost(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        save = self.state.save
        saved = []

        def lose_first_response(holder, data, *, deadline=None):
            save(holder, data)
            saved.append(data)
            if len(saved) == 1:
                raise StateUnavailable("Synthetic lost checkpoint response")

        with patch.object(self.state, "save", side_effect=lose_first_response), self.assertRaises(TelegramNotSent):
            self.invoke(update)

        self.assertEqual(len(saved), 2)
        self.assertEqual(self.api.history, [])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])

    def test_start_retries_the_recovery_checkpoint_after_a_short_outage(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        elapsed = 36
        save = self.state.save
        attempts = []
        deadlines = []

        def short_outage(holder, data, *, deadline=None):
            nonlocal elapsed
            attempts.append((holder, data))
            deadlines.append(deadline)
            if len(attempts) > 1 and elapsed < 39.6:
                raise ConnectionError("Synthetic failed recovery checkpoint")
            save(holder, data)
            if len(attempts) == 1:
                elapsed = 39

        def wait(seconds):
            nonlocal elapsed
            elapsed += seconds

        with patch("cloud_function.time.monotonic", side_effect=lambda: elapsed), \
                patch("cloud_state.time.sleep", side_effect=wait) as sleep, \
                patch.object(self.state, "save", side_effect=short_outage), self.assertRaises(TelegramNotSent):
            run(update, "telegram", self.state, self.settings, self.api, self.provider,
                login=self.login, clock=lambda: self.now, deadline=38)

        self.assertEqual(attempts[1:], [attempts[1]] * 3)
        self.assertEqual(sleep.call_args_list, [call(0.25), call(0.5)])
        self.assertEqual(deadlines, [38, 55, 55, 55])
        self.assertEqual(self.api.history, [])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])

    def test_slow_reply_recovery_can_use_the_time_left_after_a_fast_failure(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        elapsed = 10
        save = self.state.save
        deadlines = []

        def unsent_at_deadline(method, params):
            nonlocal elapsed
            elapsed = 50
            raise TelegramNotSent()

        def recover(holder, data, *, deadline=None):
            nonlocal elapsed
            deadlines.append(deadline)
            if len(deadlines) == 2:
                raise ConnectionError("Synthetic stale session")
            if len(deadlines) > 2:
                if elapsed + 3 > deadline:
                    elapsed = deadline
                    raise TimeoutError("Synthetic checkpoint needs three seconds")
                elapsed += 3
            save(holder, data)

        def wait(seconds):
            nonlocal elapsed
            elapsed += seconds

        with patch("cloud_state.time.monotonic", side_effect=lambda: elapsed), \
                patch("cloud_state.time.sleep", side_effect=wait), patch.object(self.api, "call", side_effect=unsent_at_deadline), \
                patch.object(self.state, "save", side_effect=recover), self.assertRaises(TelegramNotSent):
            run(update, "telegram", self.state, self.settings, self.api, self.provider,
                login=self.login, clock=lambda: self.now, deadline=38)

        self.assertEqual(deadlines, [38, 55, 55])
        self.assertEqual(elapsed, 53.25)
        self.assertEqual(self.api.history, [])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])

    def test_slow_final_telegram_checkpoint_leaves_time_to_release(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        elapsed = 10
        state = YdbState(None, Mock())
        send = self.api.call

        def send_at_end_of_budget(method, params):
            nonlocal elapsed
            result = send(method, params)
            elapsed = 49.5
            return result

        def slow_final_save(holder, data, *, deadline=None):
            nonlocal elapsed
            if elapsed >= 49.5:
                if deadline is not None and elapsed + 9.7 > deadline:
                    elapsed = deadline
                    raise TimeoutError("Synthetic final checkpoint reached the deadline")
                elapsed += 9.7

        def release_promptly(holder, *, deadline=None):
            nonlocal elapsed
            elapsed += 0.4
            self.assertLess(elapsed, deadline)

        with patch("cloud_state.time.monotonic", side_effect=lambda: elapsed), \
                patch.object(state, "acquire", return_value=self.state.data) as acquire, \
                patch.object(self.api, "call", side_effect=send_at_end_of_budget), \
                patch.object(state, "save", side_effect=slow_final_save), \
                patch.object(state, "release", side_effect=release_promptly) as release, self.assertRaises(TimeoutError):
            run(update, "telegram", state, self.settings, self.api, self.provider,
                login=self.login, clock=lambda: self.now, deadline=38)

        release.assert_called_once_with(acquire.call_args.args[0], deadline=59)
        self.assertEqual(elapsed, 55.4)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])

    def test_telegram_rate_limit_uses_the_recovery_checkpoint(self):
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        self.api.failure = TelegramAPIError(429, retry_after=1)
        save = self.state.save
        attempts = []

        def fail_first_recovery(holder, data, *, deadline=None):
            attempts.append((holder, data))
            if len(attempts) == 2:
                raise ConnectionError("Synthetic failed recovery checkpoint")
            save(holder, data)

        with patch("cloud_state.time.sleep") as sleep, \
                patch.object(self.state, "save", side_effect=fail_first_recovery), self.assertRaises(TelegramAPIError) as failed:
            self.invoke(update)

        self.assertEqual(failed.exception.code, 429)
        self.assertEqual(attempts[1:], [attempts[1]] * 2)
        sleep.assert_called_once_with(0.25)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"] * 2)

    def test_reply_recovery_retries_a_busy_ydb_session(self):
        class YdbError(Exception):
            pass

        class SessionBusy(YdbError):
            pass

        sdk = Mock()
        sdk.issues = SimpleNamespace(Error=YdbError, Timeout=TimeoutError, DeadlineExceed=TimeoutError,
                                     Cancelled=TimeoutError, SessionBusy=SessionBusy)
        sdk._errors.check_retriable_error.return_value = SimpleNamespace(is_retriable=False)
        classifier = YdbState(None, sdk)
        self.invoke({"operation": "initialize"})
        update = self.telegram(OWNER)
        self.api.failure = TelegramNotSent()
        save = self.state.save
        attempts = []

        def busy_once_during_recovery(holder, snapshot, *, deadline=None):
            attempts.append((holder, snapshot))
            if len(attempts) == 2:
                raise SessionBusy()
            save(holder, snapshot)

        with patch.object(self.state, "retryable", side_effect=classifier.retryable), \
                patch.object(self.state, "save", side_effect=busy_once_during_recovery), \
                patch("cloud_state.time.sleep") as sleep, self.assertRaises(TelegramNotSent):
            self.invoke(update)

        sleep.assert_called_once_with(0.25)
        self.assertEqual(attempts[1:], [attempts[1]] * 2)
        self.assertFalse(classifier.retryable(StateBusy()))
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"])
        self.invoke(update)
        self.invoke(update)
        self.assertEqual([method for method, _ in self.api.history], ["sendMessage"] * 2)

    def test_session_attach_uses_the_time_left_after_creation(self):
        elapsed = 10
        timeouts = []
        closed = Event()

        class Session:
            def __init__(self, driver, *, settings):
                self.is_active = False

            def create(self, *, settings):
                nonlocal elapsed
                timeouts.append(settings.timeout)
                elapsed += 0.75
                return self._attach()

            def _attach(self, first_resp_timeout=600):
                timeouts.append(first_resp_timeout)
                raise AttachTimeout

            def _close_session(self, *, invalidate):
                if invalidate:
                    self.is_active = False
                    closed.set()

        class Pool:
            def __init__(self, driver, *, size):
                self._driver = driver
                self._query_client_settings = None
                self._metrics = Mock()
                self._metrics.measure_create.return_value = nullcontext()

            def _create_new_session(self, timeout):
                return Session(self._driver, settings=self._query_client_settings).create(
                    settings=request_settings().with_timeout(timeout))

        def request_settings():
            return SimpleNamespace(with_timeout=lambda value: SimpleNamespace(timeout=value))

        class BadSession(Exception):
            pass

        sdk = SimpleNamespace(QuerySessionPool=Pool, QuerySession=Session, BaseRequestSettings=request_settings,
                              issues=SimpleNamespace(Timeout=TimeoutError, BadSession=BadSession))
        with patch("cloud_state.time.monotonic", side_effect=lambda: elapsed), self.assertRaises(TimeoutError):
            query_session_pool(sdk, None)._create_new_session(2)
        self.assertEqual(timeouts, [2, 1.25])

        started = Event()
        unblock = Event()

        def delayed_create(session, *, settings):
            started.set()
            unblock.wait(2)
            return session

        with patch.object(Session, "create", delayed_create):
            try:
                with self.assertRaises(TimeoutError):
                    query_session_pool(sdk, None)._create_new_session(0.1)
                self.assertTrue(started.wait(1))
                self.assertFalse(closed.is_set())
            finally:
                unblock.set()
                self.assertTrue(closed.wait(1))

        def healthy_create(session, *, settings):
            nonlocal elapsed
            timeouts.append(settings.timeout)
            elapsed += 3
            return session._attach()

        def healthy_attach(session, first_resp_timeout=600):
            nonlocal elapsed
            timeouts.append(first_resp_timeout)
            if first_resp_timeout < 3:
                raise AttachTimeout
            elapsed += 3
            session.is_active = True
            return session

        with patch.object(Session, "create", healthy_create), patch.object(Session, "_attach", healthy_attach), \
                patch("cloud_state.time.monotonic", side_effect=lambda: elapsed):
            for checkout_timeout, phases in ((None, [None, 600]), (10, [10, 7])):
                with self.subTest(checkout_timeout=checkout_timeout):
                    elapsed = 0
                    timeouts.clear()
                    query_session_pool(sdk, None)._create_new_session(checkout_timeout)
                    self.assertEqual(timeouts, phases)
                    self.assertEqual(elapsed, 6)

        with patch.object(Session, "create", return_value=None), self.assertRaises(BadSession):
            query_session_pool(sdk, None)._create_new_session(1)

    def test_timed_checkout_selects_a_ready_session_if_either_opening_stalls(self):
        class Pool:
            def __init__(self, driver, *, size):
                self._driver = driver
                self._query_client_settings = None
                self._metrics = Mock()
                self._metrics.measure_create.return_value = nullcontext()

        def request_settings():
            return SimpleNamespace(with_timeout=lambda value: SimpleNamespace(timeout=value))

        for winner, spare_inactive in ((0, False), (1, False), (0, True)):
            with self.subTest(winner=winner, spare_inactive=spare_inactive):
                opened = []
                both_started = Event()
                spare_checked = Event()
                unblock = Event()
                closed = Event()

                class Session:
                    def __init__(self, driver, *, settings):
                        self.active = False

                    @property
                    def is_active(self):
                        if spare_inactive and self is opened[1]:
                            spare_checked.set()
                        return self.active

                    def create(self, *, settings):
                        index = len(opened)
                        opened.append(self)
                        if index == 1:
                            both_started.set()
                        if spare_inactive and index != 0:
                            return self
                        gate = both_started if index == winner else unblock
                        if spare_inactive:
                            gate = spare_checked
                        gate.wait(2)
                        self.active = True
                        return self

                    def _close_session(self, *, invalidate):
                        if invalidate:
                            self.active = False
                            closed.set()

                sdk = SimpleNamespace(QuerySessionPool=Pool, QuerySession=Session, BaseRequestSettings=request_settings,
                                      issues=SimpleNamespace(Timeout=TimeoutError, BadSession=RuntimeError))
                try:
                    ready = query_session_pool(sdk, None)._create_new_session(0.5)
                    self.assertTrue(both_started.is_set())
                    self.assertIs(ready, opened[winner])
                    self.assertTrue(ready.is_active)
                    self.assertEqual(closed.is_set(), spare_inactive)
                finally:
                    unblock.set()
                self.assertTrue(closed.wait(1))

    def test_timed_checkout_reuses_slot_after_inactive_and_expired_spares(self):
        sessions = []
        opening = 0
        peak_opening = 0
        lock = Lock()
        unblock_primary = Event()
        primary_closed = Event()

        class YdbError(Exception):
            pass

        class BadSession(YdbError):
            pass

        class SessionExpired(YdbError):
            pass

        class Session:
            def __init__(self, driver, *, settings):
                self.is_active = False

            def create(self, *, settings):
                nonlocal opening, peak_opening
                with lock:
                    self.index = len(sessions)
                    sessions.append(self)
                    opening += 1
                    peak_opening = max(peak_opening, opening)
                try:
                    if self.index == 0:
                        unblock_primary.wait(3)
                    if self.index == 2:
                        raise SessionExpired()
                    self.is_active = self.index in (0, 3)
                    return self
                finally:
                    with lock:
                        opening -= 1

            def _close_session(self, *, invalidate):
                self.is_active = False
                if self.index == 0:
                    primary_closed.set()

        class Pool:
            def __init__(self, driver, *, size):
                self._driver = driver
                self._query_client_settings = None
                self._metrics = Mock()
                self._metrics.measure_create.return_value = nullcontext()

        def request_settings():
            return SimpleNamespace(with_timeout=lambda value: SimpleNamespace(timeout=value))

        issues = SimpleNamespace(Error=YdbError, Timeout=TimeoutError, BadSession=BadSession,
                                 SessionExpired=SessionExpired, DeadlineExceed=TimeoutError,
                                 Cancelled=TimeoutError, SessionBusy=TimeoutError)
        sdk = SimpleNamespace(QuerySessionPool=Pool, QuerySession=Session, BaseRequestSettings=request_settings,
                              issues=issues, RetrySettings=Mock(), _errors=Mock())
        sdk._errors.check_retriable_error.side_effect = (
            lambda error, settings, attempt: SimpleNamespace(is_retriable=isinstance(error, SessionExpired)))
        try:
            ready = query_session_pool(sdk, None)._create_new_session(1.5)
            self.assertIs(ready, sessions[3])
            self.assertTrue(ready.is_active)
            self.assertEqual(len(sessions), 4)
            self.assertEqual(peak_opening, 2)
            self.assertEqual({session.attach_deadline for session in sessions}, {ready.attach_deadline})
            self.assertFalse(primary_closed.is_set())
        finally:
            unblock_primary.set()
        self.assertTrue(primary_closed.wait(1))

    def test_timed_checkout_wakes_when_previous_opening_releases_a_slot(self):
        phase = 0
        sessions = [[], []]
        extra_started = Event()
        release_extra = Event()
        extra_closed = Event()
        unblock_primary = Event()

        class Session:
            def __init__(self, driver, *, settings):
                self.phase = phase
                self.is_active = False

            def create(self, *, settings):
                opened = sessions[self.phase]
                self.index = len(opened)
                opened.append(self)
                if self.phase == 0:
                    if self.index == 0:
                        extra_started.wait(3)
                    elif self.index == 1:
                        return self
                    else:
                        extra_started.set()
                        release_extra.wait(3)
                elif self.index == 0:
                    unblock_primary.wait(3)
                self.is_active = True
                return self

            def _close_session(self, *, invalidate=True):
                self.is_active = False
                if self.phase == 0 and self.index == 2:
                    extra_closed.set()

        class Pool:
            def __init__(self, driver, *, size):
                self._driver = driver
                self._query_client_settings = None
                self._metrics = Mock()
                self._metrics.measure_create.return_value = nullcontext()

        def request_settings():
            return SimpleNamespace(with_timeout=lambda value: SimpleNamespace(timeout=value))

        sdk = SimpleNamespace(QuerySessionPool=Pool, QuerySession=Session, BaseRequestSettings=request_settings,
                              issues=SimpleNamespace(Timeout=TimeoutError, BadSession=RuntimeError))
        pool = query_session_pool(sdk, None)
        timer = Timer(0.65, release_extra.set)
        try:
            previous = pool._create_new_session(1.8)
            self.assertIs(previous, sessions[0][0])
            self.assertTrue(extra_started.is_set())
            previous._close_session()
            phase = 1
            timer.start()
            ready = pool._create_new_session(0.9)
            self.assertIs(ready, sessions[1][1])
            self.assertTrue(release_extra.is_set())
            self.assertTrue(ready.is_active)
            self.assertTrue(extra_closed.wait(1))
        finally:
            timer.cancel()
            release_extra.set()
            unblock_primary.set()

    def test_timed_checkout_waits_when_both_slots_are_initially_occupied(self):
        sessions = []
        release = [Event(), Event()]
        closed = [Event(), Event()]

        class Session:
            def __init__(self, driver, *, settings):
                self.is_active = False

            def create(self, *, settings):
                self.index = len(sessions)
                sessions.append(self)
                if self.index < len(release):
                    release[self.index].wait(2)
                self.is_active = True
                return self

            def _close_session(self, *, invalidate=True):
                self.is_active = False
                if self.index < len(closed):
                    closed[self.index].set()

        class Pool:
            def __init__(self, driver, *, size):
                self._driver = driver
                self._query_client_settings = None
                self._metrics = Mock()
                self._metrics.measure_create.return_value = nullcontext()

        def request_settings():
            return SimpleNamespace(with_timeout=lambda value: SimpleNamespace(timeout=value))

        sdk = SimpleNamespace(QuerySessionPool=Pool, QuerySession=Session, BaseRequestSettings=request_settings,
                              issues=SimpleNamespace(Timeout=TimeoutError, BadSession=RuntimeError))
        pool = query_session_pool(sdk, None)
        timer = Timer(0.045, release[0].set)
        timer_started = False

        def release_one_slot_after_wait_starts(futures, **kwargs):
            nonlocal timer_started
            if not timer_started:
                self.assertEqual(len(futures), 2)
                timer.start()
                timer_started = True
            return wait(futures, **kwargs)

        try:
            with self.assertRaises(TimeoutError):
                pool._create_new_session(0.25)
            self.assertEqual(len(sessions), 2)
            with patch("cloud_state.wait", side_effect=release_one_slot_after_wait_starts):
                ready = pool._create_new_session(0.2)
            self.assertIs(ready, sessions[2])
            self.assertTrue(ready.is_active)
            self.assertTrue(closed[0].wait(1))
            self.assertFalse(closed[1].is_set())
        finally:
            timer.cancel()
            for gate in release:
                gate.set()
        self.assertTrue(closed[1].wait(1))

    def test_all_cloud_operations_bound_schema_checkout_checkpoints_and_release(self):
        with patch("cloud_state.time.monotonic", return_value=0), \
                patch.object(self.state, "create_schema", wraps=self.state.create_schema) as schema, \
                patch.object(self.state, "lease", wraps=self.state.lease) as lease, \
                patch.object(self.state, "save", wraps=self.state.save) as save:
            self.invoke({"operation": "initialize"})
            self.invoke({"operation": "health"})
            self.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
        schema.assert_called_once_with(deadline=55)
        self.assertEqual(lease.call_args_list, [
            call(initialize=True, retry_busy=False, acquire_deadline=55, release_deadline=59),
            call(initialize=False, retry_busy=False, acquire_deadline=55, release_deadline=59),
            call(initialize=False, retry_busy=False, acquire_deadline=38, release_deadline=59),
        ])
        self.assertEqual([attempt.kwargs["deadline"] for attempt in save.call_args_list], [55, 55])

    def test_timed_state_change_gives_session_checkout_the_operation_budget(self):
        sdk = Mock()
        state = YdbState(Mock(), sdk)
        with patch("cloud_state.time.monotonic", return_value=10):
            state.change(Mock(), deadline=27)
        sdk.RetrySettings.assert_called_once_with(max_retries=0, max_session_acquire_timeout=17)

    def test_definitive_acquisition_rejection_skips_retry_and_release(self):
        class YdbError(Exception):
            pass

        class Unauthorized(YdbError):
            pass

        class SchemeError(YdbError):
            pass

        class SessionBusy(YdbError):
            pass

        sdk = Mock()
        sdk.issues = SimpleNamespace(Error=YdbError, Timeout=TimeoutError, DeadlineExceed=TimeoutError,
                                     Cancelled=TimeoutError, SessionBusy=SessionBusy)
        sdk._errors.check_retriable_error.return_value = SimpleNamespace(is_retriable=False)
        state = YdbState(None, sdk)
        for error in (Unauthorized, SchemeError):
            with self.subTest(error=error), patch("cloud_state.time.monotonic", return_value=0), \
                    patch("cloud_state.time.sleep") as sleep, patch.object(state, "release") as release, \
                    patch.object(state, "acquire", side_effect=error) as acquire, self.assertRaises(error):
                with state.lease(acquire_deadline=38, release_deadline=59):
                    self.fail("A definitive acquisition failure must not create a lease")
            acquire.assert_called_once()
            release.assert_not_called()
            sleep.assert_not_called()

    def test_uncertain_acquisition_releases_the_same_holder(self):
        state = YdbState(None, Mock())
        row = SimpleNamespace(leased_until=0, holder="", snapshot=b"fixture")
        with patch("cloud_state.time.monotonic", return_value=0), \
                patch.object(state, "change", side_effect=lambda callback, *args, **kwargs: callback(None, row)), \
                patch.object(state, "commit", side_effect=TimeoutError) as commit, \
                patch.object(state, "release") as release, self.assertRaises(TimeoutError):
            with state.lease(acquire_deadline=0.2, release_deadline=59):
                self.fail("The lease must be confirmed before it can be used")
        holder = commit.call_args.args[2]["$holder"]
        release.assert_called_once_with(holder, deadline=59)

    def test_lease_retries_busy_once_and_other_failures_never(self):
        state = YdbState(None, Mock())
        for error, retry_busy, attempts in ((StateBusy, True, 2), (StateBusy, False, 1),
                                           (StateUnavailable, True, 1)):
            with self.subTest(error=error, retry_busy=retry_busy), \
                    patch.object(state, "acquire", side_effect=error) as acquire, \
                    patch.object(state, "release") as release, patch("cloud_state.time.sleep") as sleep:
                with self.assertRaises(error), state.lease(retry_busy=retry_busy):
                    self.fail("No lease should reach the handler")
                self.assertEqual(acquire.call_count, attempts)
                self.assertEqual(sleep.call_count, attempts - 1)
                release.assert_not_called()

    def test_partial_existing_state_fails_health_and_timer_without_saving(self):
        self.invoke({"operation": "initialize"})
        initialized = self.state.data
        for name, file, statement in (
            ("permissions", "billing.sqlite3", "DROP TABLE issuers"),
            ("account", "billing.sqlite3", "ALTER TABLE pilot_account RENAME COLUMN fingerprint TO lost"),
            ("updates", "telegram.sqlite3", "DROP TABLE telegram_updates"),
            ("forms", "telegram.sqlite3", "DROP TABLE telegram_forms"),
        ):
            with self.subTest(name=name), TemporaryDirectory() as directory:
                root = Path(directory)
                restore_pair(root, initialized)
                with connection(root / file, write=True) as db:
                    db.execute(statement)
                incomplete = self.state.data = snapshot_pair(root)
                with patch.object(self.state, "save", wraps=self.state.save) as save:
                    with self.assertRaises(ValueError):
                        self.invoke({"operation": "health"})
                    with self.assertRaises(ValueError):
                        self.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
                save.assert_not_called()
                self.assertEqual(self.state.data, incomplete)
        self.assertEqual(self.api.history, [])
        self.assertEqual(self.provider.creations, [])

    def test_existing_orphaned_attempt_fails_health_without_saving(self):
        self.invoke(self.invoice_confirmation())
        with TemporaryDirectory() as directory:
            root = Path(directory)
            restore_pair(root, self.state.data)
            with connection(root / "billing.sqlite3") as db:
                db.execute("PRAGMA foreign_keys=OFF")
                db.execute("DELETE FROM orders")
            incomplete = self.state.data = snapshot_pair(root)
        with self.assertRaisesRegex(ValueError, "попытки выставления без заказов"):
            self.invoke({"operation": "health"})
        self.assertEqual(self.state.data, incomplete)

    def test_handler_checks_release_modes_and_preserves_one_time_issuance(self):
        self.invoke({"operation": "initialize"})
        original = self.state.data
        now = datetime.now(timezone.utc)
        approval = {"reference": "fixture-approval", "issuer_id": TRAINER, "amount_rubles": 875,
                    "expires_at": (now + timedelta(hours=1)).isoformat(timespec="seconds")}
        paused = {**self.settings, "approved_issue": approval}
        open_settings = {**self.settings, "issuance_paused": False}
        expired = {**paused, "approved_issue": {**approval, "expires_at": "2000-01-01T00:00:00Z"}}
        unauthorized = {**paused, "approved_issue": {**approval, "reference": "fixture-denied", "issuer_id": MANAGER}}
        changed_amount = {**paused, "approved_issue": {**approval, "amount_rubles": 1475}}
        changed_deadline = {**paused, "approved_issue": {
            **approval, "expires_at": (now + timedelta(hours=2)).isoformat(timespec="seconds")}}
        env = {"ZVENFIT_RELEASE_REF": "fixture-ref", "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture",
               "ZVENFIT_LIFEPAY_LOGIN": self.login, "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        version = SimpleNamespace(function_version="fixture-version")
        probe = {"operation": "health", "expected_version": version.function_version}

        with patch("cloud_function.ydb_state", return_value=self.state), \
                patch("cloud_function.TelegramAPI", return_value=self.api), \
                patch("cloud_function.LifePay", return_value=self.provider):
            persisted = original
            for mode, settings in ((None, open_settings), ("one-time", paused), ("open", open_settings)):
                with self.subTest(mode=mode):
                    mode_env = {"ZVENFIT_ISSUANCE_MODE": mode} if mode is not None else {}
                    with patch.dict("os.environ", {**env, **mode_env, "ZVENFIT_CLOUD_CONFIG": json.dumps(settings)},
                                    clear=True):
                        if mode == "one-time":
                            self.state.fail_save = True
                            with self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "Облачный вызов"):
                                handler(probe, version)
                            self.state.fail_save = False
                            self.assertEqual(self.state.data, original)
                        result = handler(probe, version)
                        if mode == "one-time":
                            persisted = self.state.data
                            self.assertNotEqual(persisted, original)
                            with patch.object(self.state, "save", side_effect=AssertionError("Approval already saved")):
                                self.assertTrue(handler(probe, version)["ok"])
                    self.assertEqual(result["issuance_mode"], mode or "paused")
                    self.assertEqual(result["release_ref"], "fixture-ref")
                    self.assertEqual(result["function_version"], version.function_version)
                    self.assertEqual(self.state.data, persisted)

            invalid = (("one-time", self.settings, "health"), ("one-time", expired, "health"),
                       ("one-time", unauthorized, "health"),
                       ("one-time", changed_amount, "health"), ("one-time", changed_deadline, "health"),
                       ("open", self.settings, "health"), ("open", open_settings, "initialize"))
            for mode, settings, operation in invalid:
                with self.subTest(mode=mode, operation=operation), \
                        patch.dict("os.environ", {**env, "ZVENFIT_ISSUANCE_MODE": mode,
                                                  "ZVENFIT_CLOUD_CONFIG": json.dumps(settings)}, clear=True), \
                        self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "Облачный вызов"):
                    handler({**probe, "operation": operation}, version)
            self.assertEqual(self.state.data, persisted)
            self.assertEqual(self.api.history, [])
            self.assertEqual(self.provider.creations, [])

            with patch.dict("os.environ", {**env, "ZVENFIT_CLOUD_CONFIG": json.dumps(open_settings)}, clear=True):
                handler(self.telegram(TRAINER), None)
                self.assertIn("приостановлено", self.api.last(TRAINER)["text"])
            with patch.dict("os.environ", {**env, "ZVENFIT_ISSUANCE_MODE": "one-time",
                                          "ZVENFIT_CLOUD_CONFIG": json.dumps(paused)}, clear=True):
                handler(self.telegram(TRAINER), None)
                handler(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"), None)
                confirmation = self.telegram(TRAINER, label="Получить ссылку")
                handler(confirmation, None)
                handler({**confirmation, "update_id": confirmation["update_id"] + 1}, None)
            self.assertEqual(len(self.provider.creations), 1)
            self.assertEqual(self.stored_attempts(), [("waiting", "1", "pending")])

    def test_probe_rejects_an_unexpected_version_before_opening_state(self):
        context = SimpleNamespace(function_version="current-version")
        env = {"ZVENFIT_CLOUD_CONFIG": json.dumps(self.settings), "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture",
               "ZVENFIT_LIFEPAY_LOGIN": self.login, "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
        with patch("cloud_function.ydb_state") as state, patch("cloud_function.TelegramAPI") as telegram, \
                patch("cloud_function.LifePay"), patch.dict("os.environ", env, clear=True):
            for operation in ("initialize", "health"):
                for fields in ({}, {"expected_version": "other-version"}):
                    with self.subTest(operation=operation, fields=fields), \
                            self.assertLogs(level="ERROR"), self.assertRaisesRegex(RuntimeError, "Облачный вызов"):
                        handler({"operation": operation, **fields}, context)
            state.assert_not_called()
            telegram.assert_not_called()

    def test_cloud_candidate_requires_private_invoice_settings(self):
        context = SimpleNamespace(function_version="fixture-version")
        settings = {key: value for key, value in self.settings.items() if key != "invoice"}
        env = {"ZVENFIT_CLOUD_CONFIG": json.dumps(settings), "ZVENFIT_ISSUANCE_MODE": "paused"}
        with patch.dict("os.environ", env, clear=True), patch("cloud_function.ydb_state") as state, \
                patch("cloud_function.TelegramAPI") as telegram, self.assertLogs(level="ERROR"), \
                self.assertRaisesRegex(RuntimeError, "Облачный вызов"):
            handler({"operation": "health", "expected_version": context.function_version}, context)
        state.assert_not_called()
        telegram.assert_not_called()

    def test_one_time_health_rechecks_expiry_after_checkpoint(self):
        self.invoke({"operation": "initialize"})
        expires_at = self.now + 1
        self.settings["approved_issue"] = {
            "reference": "fixture-boundary", "issuer_id": TRAINER, "amount_rubles": 875,
            "expires_at": datetime.fromtimestamp(expires_at, timezone.utc).isoformat(),
        }
        save = self.state.save

        def save_at_deadline(holder, data, *, deadline=None):
            save(holder, data)
            self.now = expires_at

        with patch.object(self.state, "save", side_effect=save_at_deadline), \
                self.assertRaisesRegex(ValueError, "Срок согласованной выдачи истёк"):
            self.invoke({"operation": "health"})
        self.assertEqual(self.now, expires_at)
        self.assertEqual(self.stored_attempts(), [])
        self.assertEqual(self.provider.creations, [])
        self.assertEqual(self.api.history, [])

    def test_failed_checkpoint_prevents_creation_and_saved_claim_survives_retry(self):
        confirmation = self.invoice_confirmation()
        self.state.fail_save = True
        with self.assertRaises(StateUnavailable):
            self.invoke(confirmation)
        self.assertEqual(self.provider.creations, [])
        self.assertEqual(self.stored_attempts(), [])
        self.state.fail_save = False

        def lost_process(body, claim):
            self.assertEqual(self.stored_attempts(), [("review", None, "pending")])
            self.provider.creations.append((body, claim))
            raise RuntimeError("Synthetic interruption after the payment request")

        with patch.object(self.provider, "create", side_effect=lost_process):
            with self.assertRaises(RuntimeError):
                self.invoke(confirmation)
            self.invoke(confirmation)
        self.assertEqual(len(self.provider.creations), 1)
        self.assertEqual(self.stored_attempts(), [("review", None, "pending")])

    def test_timer_reads_status_and_admin_marks_receipt_manually(self):
        self.invoke(self.invoice_confirmation())
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
        self.assertEqual(self.stored_attempts(), [("paid", "1", "pending")])
        self.settings["issuance_paused"] = True
        self.invoke(self.telegram(OWNER))
        self.invoke(self.telegram(OWNER, label="Счета на сверку"))
        keyboard = self.api.last(OWNER)["reply_markup"]["inline_keyboard"]
        paid = next(button["text"] for row in keyboard for button in row if "Счёт №1" in button["text"])
        self.invoke(self.telegram(OWNER, label=paid))
        self.invoke(self.telegram(OWNER, label="Чек сверен"))
        self.assertEqual(self.stored_attempts(), [("paid", "1", "manual_ok")])
        self.invoke(self.telegram(MANAGER))
        self.invoke(self.telegram(MANAGER, label="Отчёт за месяц"))
        self.assertIn("875 ₽", self.api.last(MANAGER)["text"])

    def test_one_time_approval_expiring_during_checkpoint_never_reaches_life_pay(self):
        self.invoke({"operation": "initialize"})
        expires_at = self.now + 1
        self.settings["approved_issue"] = {
            "reference": "one-approved", "issuer_id": TRAINER, "amount_rubles": 875,
            "expires_at": datetime.fromtimestamp(expires_at, timezone.utc).isoformat(),
        }
        self.invoke(self.telegram(TRAINER))
        self.invoke(self.telegram(TRAINER, label="Согласованный счёт · 875 ₽"))
        save = self.state.save

        def slow_checkpoint(holder, snapshot, *, deadline=None):
            save(holder, snapshot)
            self.now = expires_at

        with patch.object(self.state, "save", side_effect=slow_checkpoint):
            self.invoke(self.telegram(TRAINER, label="Получить ссылку"))
        self.assertEqual(self.provider.creations, [])
        self.assertEqual(self.stored_attempts(), [("review", None, "pending")])

    def test_import_can_seed_an_empty_store_and_cannot_overwrite_live_data(self):
        self.invoke(self.invoice_confirmation())
        self.settings["issuance_paused"] = True
        encoded = b64encode(self.state.data).decode()
        self.state = MemoryState()
        event = {"operation": "initialize", "snapshot": encoded}
        self.invoke(event)
        self.assertEqual(self.stored_attempts(), [("waiting", "1", "pending")])
        with self.assertRaisesRegex(StateUnavailable, "уже инициализировано"):
            self.invoke(event)
        self.login = "unrelated-account"
        with self.assertRaisesRegex(ValueError, "одному экземпляру, боту и кабинету"):
            self.invoke({"operation": "health"})

    def test_imported_confirmation_cannot_issue_again_after_cutover(self):
        confirmation = self.invoice_confirmation()
        with TemporaryDirectory() as directory:
            base = Path(directory)
            source = base / "source"
            source.mkdir()
            restore_pair(source, self.state.data)
            saved = base / "snapshot"
            backup(source, saved, "pilot")
            self.invoke(confirmation)
            self.assertEqual(len(self.provider.creations), 1)

            payload = base / "payload.json"
            version = SimpleNamespace(function_version="import-version")
            reference = "a" * 32
            proof = f"{reference}." + sha256(f"{reference}:{version.function_version}".encode()).hexdigest()
            with self.assertRaisesRegex(ValueError, "ID версии не совпадает"):
                prepare_import(base / "unread-snapshot", payload, expected_version="retagged-version", version_proof=proof)
            self.assertFalse(payload.exists())
            prepare_import(saved, payload, expected_version=version.function_version, version_proof=proof)
            event = json.loads(payload.read_text())
            self.assertEqual(event["expected_version"], version.function_version)
            self.state = MemoryState()
            env = {"ZVENFIT_CLOUD_CONFIG": json.dumps(self.settings), "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture",
                   "ZVENFIT_LIFEPAY_LOGIN": self.login, "ZVENFIT_LIFEPAY_API_KEY": "fixture"}
            with patch("cloud_function.ydb_state", return_value=self.state), \
                    patch("cloud_function.TelegramAPI", return_value=self.api), \
                    patch("cloud_function.LifePay", return_value=self.provider), \
                    patch.dict("os.environ", env, clear=True):
                self.assertTrue(handler(event, version)["ok"])
                migrated = base / "migrated"
                migrated.mkdir()
                restore_pair(migrated, self.state.data)
                with connection(migrated / "telegram.sqlite3") as db:
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM telegram_buttons").fetchone()[0], 0)
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM telegram_forms").fetchone()[0], 0)
                    self.assertGreater(db.execute("SELECT COUNT(*) FROM telegram_updates").fetchone()[0], 0)
                    self.assertEqual(db.execute("SELECT COUNT(reply) FROM telegram_updates").fetchone()[0], 0)
                with patch.dict("os.environ", {"ZVENFIT_ISSUANCE_MODE": "open"}):
                    handler(confirmation, version)
            self.assertEqual(len(self.provider.creations), 1)
            self.assertEqual(self.stored_attempts(), [])

    def test_artifact_contains_only_release_sources_and_dependencies(self):
        with TemporaryDirectory() as directory:
            first, second = (Path(directory) / name for name in ("one.zip", "two.zip"))
            package(first)
            package(second)
            self.assertEqual(first.read_bytes(), second.read_bytes())
            with ZipFile(first) as archive:
                self.assertEqual(set(archive.namelist()), {"requirements.txt", *(m + ".py" for m in MODULES)})
                self.assertIn(b"ydb", archive.read("requirements.txt"))

    def test_oidc_rate_limits_use_retry_after_without_logging_tokens(self):
        env = {"ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/fixture-auth",
               "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "fixture-request-token", "GITHUB_REPOSITORY_OWNER": "fixture"}
        jwt = BytesIO(b'{"value":"fixture-jwt"}')
        iam = BytesIO(b'{"access_token":"fixture-iam-token"}')
        jwt.headers = iam.headers = {}
        clock = 1700000000
        errors = [HTTPError("https://example.invalid", 429, "fixture-error", headers, BytesIO())
                  for headers in ({"Retry-After": "7"}, {"Retry-After": formatdate(clock + 11, usegmt=True)})]
        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.build_opener") as build, \
                patch("scripts.deploy_cloud.time.sleep") as sleep, patch("scripts.deploy_cloud.time.time", return_value=clock), \
                redirect_stderr(StringIO()) as output:
            opener = build.return_value
            opener.open.side_effect = [errors[0], jwt, errors[1], iam]
            self.assertEqual(exchange("fixture-deploy-account"), "fixture-iam-token")
        self.assertEqual(sleep.call_args_list, [call(7), call(11)])
        self.assertEqual([args[0].get_method() for args, _ in opener.open.call_args_list], ["GET", "GET", "POST", "POST"])
        self.assertIn("Получение GitHub OIDC: HTTP 429", output.getvalue())
        self.assertIn("Обмен OIDC на Yandex IAM: HTTP 429", output.getvalue())
        for secret in (env["ACTIONS_ID_TOKEN_REQUEST_URL"], env["ACTIONS_ID_TOKEN_REQUEST_TOKEN"],
                       "fixture-jwt", "fixture-iam-token", "fixture-deploy-account", "fixture-error"):
            self.assertNotIn(secret, output.getvalue())

    def test_oidc_exchange_retries_timeouts_with_the_same_token(self):
        env = {"ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/fixture-auth",
               "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "fixture-request-token", "GITHUB_REPOSITORY_OWNER": "fixture"}
        jwt = BytesIO(b'{"value":"fixture-jwt"}')
        iam = BytesIO(b'{"access_token":"fixture-iam-token"}')
        jwt.headers = iam.headers = {}
        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.build_opener") as build, \
                patch("scripts.deploy_cloud.time.sleep") as sleep, redirect_stderr(StringIO()) as output:
            opener = build.return_value
            opener.open.side_effect = [jwt, URLError(SocketTimeout("fixture-connect-error")),
                                       TimeoutError("fixture-read-error"), iam]
            self.assertEqual(exchange("fixture-deploy-account"), "fixture-iam-token")
        self.assertEqual(sleep.call_args_list, [call(2), call(5)])
        requests = [args[0] for args, _ in opener.open.call_args_list]
        self.assertEqual([item.get_method() for item in requests], ["GET", "POST", "POST", "POST"])
        self.assertEqual([item.data for item in requests[2:]], [requests[1].data] * 2)
        self.assertEqual(output.getvalue().count("Обмен OIDC на Yandex IAM: тайм-аут"), 2)
        for secret in ("fixture-jwt", "fixture-iam-token", "fixture-connect-error", "fixture-read-error"):
            self.assertNotIn(secret, output.getvalue())

    def test_token_exchange_retry_limits_and_error_details(self):
        token_exchange = {"form": {"fixture": "data"}, "retry_token_exchange": True}
        timeout = TimeoutError("fixture-read-error")
        for error, options, expected, delays in (
            (timeout, token_exchange, "тайм-аут ожидания ответа API", [call(2), call(5)]),
            (timeout, {"payload": {"fixture": "data"}}, "не удалось получить корректный ответ API", []),
            (URLError("fixture-network-error"), token_exchange,
             "не удалось получить корректный ответ API (URLError)", []),
            (URLError(ConnectionResetError("fixture-reset")), token_exchange,
             "не удалось получить корректный ответ API (ConnectionResetError)", []),
            (json.JSONDecodeError("fixture-decode-error", "fixture-response-body", 0), token_exchange,
             "не удалось получить корректный ответ API (JSONDecodeError)", []),
        ):
            with self.subTest(error=error, options=options), patch("scripts.deploy_cloud.build_opener") as build, \
                    patch("scripts.deploy_cloud.time.sleep") as sleep, redirect_stderr(StringIO()):
                opener = build.return_value
                opener.open.side_effect = error
                with self.assertRaises(DeploymentError) as failure:
                    request("https://example.invalid", stage="fixture-stage", **options)
                self.assertEqual(str(failure.exception), f"fixture-stage: {expected}")
                self.assertEqual(opener.open.call_count, 1 + len(delays))
                self.assertEqual(sleep.call_args_list, delays)

    def test_rate_limit_retries_are_bounded_and_stop_for_long_server_wait(self):
        for retry_after, attempts, delays in (("", 3, [call(2), call(5)]), ("120", 1, [])):
            with self.subTest(retry_after=retry_after), patch("scripts.deploy_cloud.build_opener") as build, \
                    patch("scripts.deploy_cloud.time.sleep") as sleep, redirect_stderr(StringIO()):
                opener = build.return_value
                opener.open.side_effect = [HTTPError("https://example.invalid", 429, "fixture-error",
                                                     {"Retry-After": retry_after}, BytesIO()) for _ in range(attempts)]
                with self.assertRaisesRegex(DeploymentError, "Чтение списка функций.*HTTP 429"):
                    request("https://example.invalid", stage="Чтение списка функций")
                self.assertEqual(opener.open.call_count, attempts)
                self.assertEqual(sleep.call_args_list, delays)

    def test_rate_limited_writes_and_function_invocations_are_not_replayed(self):
        for stage in ("Создание функции", "Создание версии", "Инициализация YDB", "Проверка health"):
            with self.subTest(stage=stage), patch("scripts.deploy_cloud.build_opener") as build, \
                    patch("scripts.deploy_cloud.time.sleep") as sleep:
                opener = build.return_value
                opener.open.side_effect = HTTPError("https://example.invalid", 429, "fixture-error",
                                                    {"Retry-After": "1"}, BytesIO())
                with self.assertRaisesRegex(DeploymentError, f"{stage}.*HTTP 429"):
                    request("https://example.invalid", stage=stage, payload={"fixture": "data"})
                self.assertEqual(opener.open.call_count, 1)
                sleep.assert_not_called()

    def test_recovery_of_version_creation_uses_same_key_and_checks_actual_settings(self):
        sha, reference = "a" * 40, "b" * 32
        env = {"ZVENFIT_CLOUD_CONFIG": "fixture-config", "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture-bot",
               "ZVENFIT_LIFEPAY_LOGIN": "fixture-login", "ZVENFIT_LIFEPAY_API_KEY": "fixture-api-key",
               "YC_FOLDER_ID": "fixture-folder", "YC_DEPLOY_SA_ID": "fixture-deploy", "YC_RUNTIME_SA_ID": "fixture-sa",
               "YC_YDB_ENDPOINT": "grpcs://example.invalid:2135", "YC_YDB_DATABASE": "/fixture"}
        operations, probes, attempted_keys = {}, [], []

        def api(url, *, payload=None, idempotency_key=None, **options):
            if "/operations?" in url:
                return {"operations": []}
            if url == f"{FUNCTIONS}/versions":
                attempted_keys.append(idempotency_key)
                if idempotency_key not in operations:
                    version = {key: payload[key] for key in ("description", "environment", "functionId")}
                    version.update(id="fixture-version", status="ACTIVE")
                    operations[idempotency_key] = {"done": True, "response": version}
                    raise DeploymentError("Создание версии: API отклонил запрос (HTTP 429)")
                return operations[idempotency_key]
            if url.startswith(f"{FUNCTIONS}/versions:byTag?"):
                return next(iter(operations.values()))["response"]
            self.assertTrue(url.startswith("https://functions.yandexcloud.net/fixture-function?"))
            probes.append(payload)
            return {"ok": True, "release": sha, "operation": "initialize", "function_version": "fixture-version",
                    "release_ref": reference, "issuance_mode": "paused"}

        # A recently accepted version is temporarily missing from the list on the next run.
        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.request", side_effect=api), \
                patch("scripts.deploy_cloud.select_candidate", return_value=("fixture", "fixture-function", None, reference)), \
                patch("scripts.deploy_cloud.list_versions", return_value=iter(())), redirect_stdout(StringIO()):
            with self.assertRaisesRegex(DeploymentError, "Создание версии.*HTTP 429"):
                publish(sha, b"synthetic package", "fixture", initialize=True)
            self.assertEqual(probes, [])
            publish(sha, b"synthetic package", "fixture", initialize=True)
            with patch.dict("os.environ", {"ZVENFIT_LIFEPAY_API_KEY": "different-fixture-key"}):
                with self.assertRaisesRegex(DeploymentError, "по тегу с ожидаемыми настройками"):
                    publish(sha, b"synthetic package", "fixture", initialize=True)
        self.assertEqual(len(operations), 1)
        self.assertEqual(len(attempted_keys), 3)
        self.assertEqual(attempted_keys[0].version, 5)
        self.assertEqual(probes, [{"operation": "initialize", "expected_version": "fixture-version"}])

    def test_confirmed_version_failure_changes_key_on_next_run_and_unknown_result_keeps_it(self):
        sha = "a" * 40
        env = {"ZVENFIT_CLOUD_CONFIG": "fixture-config", "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture-bot",
               "ZVENFIT_LIFEPAY_LOGIN": "fixture-login", "ZVENFIT_LIFEPAY_API_KEY": "fixture-api-key",
               "YC_FOLDER_ID": "fixture-folder", "YC_DEPLOY_SA_ID": "fixture-deploy", "YC_RUNTIME_SA_ID": "fixture-sa",
               "YC_YDB_ENDPOINT": "grpcs://example.invalid:2135", "YC_YDB_DATABASE": "/fixture"}
        functions, versions, operations = [], [], {}
        attempts, probes = [], []
        failed = {"id": "fixture-failed-operation", "done": True, "error": {"code": 14}, "createdBy": "fixture-deploy",
                  "createdAt": "2026-12-04T00:00:00Z", "metadata": {"@type": CREATE_VERSION_METADATA}}

        def api(url, *, payload=None, idempotency_key=None, **options):
            if url.startswith(f"{FUNCTIONS}/functions?"):
                return {"functions": functions}
            if url == f"{FUNCTIONS}/functions":
                functions.append({**payload, "id": "fixture-function", "status": "ACTIVE"})
                return {"done": True, "response": functions[-1]}
            if ":listAccessBindings?" in url:
                return {}
            if url.startswith(f"{FUNCTIONS}/versions?"):
                return {"versions": versions}
            if url.startswith(f"{FUNCTIONS}/versions:byTag?"):
                return versions[0] if versions else None
            if "/operations?" in url:
                # The second operation is accepted but not yet visible in the list on the third run.
                return {"operations": [failed] if operations else []}
            if url == f"{FUNCTIONS}/versions":
                attempts.append(idempotency_key)
                if idempotency_key in operations:
                    result = operations[idempotency_key]
                    if "response" in result:
                        versions.append(result["response"])
                    return result
                if not operations:
                    operations[idempotency_key] = failed
                    return failed
                version = {key: payload[key] for key in ("description", "environment", "functionId")}
                version.update(id="fixture-version", status="ACTIVE", tags=payload["tag"])
                operations[idempotency_key] = {"done": True, "response": version}
                raise DeploymentError("Создание версии: API отклонил запрос (HTTP 429)")
            self.assertTrue(url.startswith("https://functions.yandexcloud.net/fixture-function?"))
            probes.append(payload)
            return {"ok": True, "release": sha, "operation": "initialize", "function_version": "fixture-version",
                    "release_ref": functions[0]["labels"]["release-ref"], "issuance_mode": "paused"}

        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.request", side_effect=api), \
                redirect_stdout(StringIO()):
            with self.assertRaisesRegex(DeploymentError, "Создание версии.*завершилась ошибкой"):
                publish(sha, b"synthetic package", "fixture", initialize=True)
            with self.assertRaisesRegex(DeploymentError, "Создание версии.*HTTP 429"):
                publish(sha, b"synthetic package", "fixture", initialize=True)
            self.assertEqual(probes, [])
            publish(sha, b"synthetic package", "fixture", initialize=True)
        self.assertEqual(len(functions), 1)
        self.assertEqual(len(versions), 1)
        self.assertEqual(len(operations), 2)
        self.assertNotEqual(attempts[0], attempts[1])
        self.assertEqual(attempts[1], attempts[2])
        self.assertEqual(probes, [{"operation": "initialize", "expected_version": "fixture-version"}])

    def test_latest_version_operation_across_pages_controls_further_writes(self):
        older = {"id": "fixture-old", "done": True, "error": {"code": 14}, "createdAt": "2026-12-04T00:00:00Z",
                 "createdBy": "fixture-deploy", "metadata": {"@type": CREATE_VERSION_METADATA}}
        latest = {**older, "id": "fixture-new", "createdAt": "2026-12-04T00:00:00.000000001Z"}

        def api(url, **options):
            query = parse_qs(urlsplit(url).query)
            if query.get("pageToken") == ["next"]:
                return {"operations": [older]}
            return {"operations": [latest], "nextPageToken": "next"}

        with patch("scripts.deploy_cloud.request", side_effect=api) as reads:
            key_args = ("fixture-function", "fixture-tag", "fixture-token", "fixture-deploy")
            key = version_creation_key(*key_args)
            self.assertEqual(reads.call_count, 2)
            for operation in (older, latest):
                for fields in ({"done": False}, {"response": {"id": "fixture-version"}}, {"error": {"code": 0}}):
                    with self.subTest(operation=operation["id"], fields=fields), patch.dict(operation, fields):
                        with self.assertRaisesRegex(DeploymentError, "Операция создания версии требует сверки"):
                            version_creation_key(*key_args)
            with patch.dict(latest, {"createdAt": older["createdAt"]}):
                with self.assertRaisesRegex(DeploymentError, "определить последнюю операцию создания версии"):
                    version_creation_key(*key_args)
            with patch.dict(latest, {"createdBy": "another-initiator"}):
                with self.assertRaisesRegex(DeploymentError, "с другим инициатором"):
                    version_creation_key(*key_args)
            with patch.dict(latest, {"id": "another-failed-operation"}):
                self.assertNotEqual(key, version_creation_key(*key_args))

    def test_publishing_creates_a_separate_paused_candidate_and_probes_that_version(self):
        sha = "a" * 40
        secrets = {
            "ZVENFIT_CLOUD_CONFIG": "fixture-config", "ZVENFIT_TELEGRAM_BOT_TOKEN": "fixture-bot",
            "ZVENFIT_LIFEPAY_LOGIN": "fixture-login", "ZVENFIT_LIFEPAY_API_KEY": "fixture-api-key",
        }
        env = {
            **secrets, "GITHUB_RUN_ID": "12345",
            "YC_FOLDER_ID": "fixture-folder", "YC_DEPLOY_SA_ID": "fixture-deploy", "YC_RUNTIME_SA_ID": "fixture-sa",
            "YC_YDB_ENDPOINT": "grpcs://example.invalid:2135", "YC_YDB_DATABASE": "/fixture",
        }
        posted = []
        functions = {}
        versions = {}
        probe_overrides = {}
        function_count = 0

        def api(url, *, token, payload=None, **options):
            nonlocal function_count
            if payload is not None:
                posted.append((url, payload))
            query = parse_qs(urlsplit(url).query)
            if url.startswith(f"{FUNCTIONS}/functions?"):
                self.assertEqual(query["folderId"], ["fixture-folder"])
                entries = list(functions.values())
                if query.get("pageToken") == ["next"]:
                    return {"functions": entries[1:]}
                return {"functions": entries[:1] + [{"name": "unrelated-function"}], "nextPageToken": "next"}
            if url == f"{FUNCTIONS}/functions":
                function_count += 1
                function = {"id": f"fixture-function-{function_count}",
                            "name": payload["name"], "description": payload["description"],
                            "status": "ACTIVE", "labels": payload["labels"]}
                functions[payload["name"]] = function
                return {"done": True, "response": function}
            if ":listAccessBindings?" in url or url.startswith(f"{FUNCTIONS}/versions?"):
                return {}
            if "/operations?" in url:
                return {"operations": []}
            if url.startswith(f"{FUNCTIONS}/versions:byTag?"):
                version = versions.get(query["functionId"][0])
                return version if version is not None and query["tag"][0] in version["tags"] else None
            if url == f"{FUNCTIONS}/versions":
                version = {"id": f"fixture-version-{function_count}",
                           "functionId": payload["functionId"], "status": "ACTIVE",
                           "description": payload["description"], "environment": payload["environment"], "tags": payload["tag"]}
                versions[payload["functionId"]] = version
                return {"done": True, "response": version}
            version = versions[urlsplit(url).path.lstrip("/")]
            self.assertEqual(query, {"tag": version["tags"], "integration": ["raw"]})
            self.assertEqual(payload["expected_version"], version["id"])
            return {"ok": True, "release": sha, "operation": "health",
                    "function_version": version["id"], "release_ref": version["environment"]["ZVENFIT_RELEASE_REF"],
                    "issuance_mode": version["environment"]["ZVENFIT_ISSUANCE_MODE"], **probe_overrides}

        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.request", side_effect=api), \
                redirect_stdout(StringIO()) as output:
            publish(sha, b"synthetic package", "fixture", initialize=False)
            publish(sha, b"synthetic package", "fixture", initialize=False)
            self.assertEqual(len(posted), 4)
            with patch.dict("os.environ", {"ZVENFIT_LIFEPAY_API_KEY": "rotated-api-key"}):
                publish(sha, b"synthetic package", "fixture", initialize=False)
                with patch.dict("os.environ", {"GITHUB_RUN_ID": "12346"}):
                    publish(sha, b"synthetic package", "fixture", initialize=False)
            with patch.dict("os.environ", {"ZVENFIT_LIFEPAY_API_KEY": ""}):
                with self.assertRaisesRegex(DeploymentError, "секреты окружения production"):
                    publish(sha, b"synthetic package", "fixture", initialize=False)
        self.assertEqual(len(posted), 8)
        version = posted[1][1]
        self.assertEqual(version["environment"]["ZVENFIT_ISSUANCE_MODE"], "paused")
        first_ref = posted[0][1]["labels"]["release-ref"]
        rotated_ref = posted[4][1]["labels"]["release-ref"]
        self.assertNotEqual(first_ref, rotated_ref)
        self.assertEqual(version["tag"], [f"release-{first_ref}"])
        self.assertEqual(posted[5][1]["tag"], [f"release-{rotated_ref}"])
        self.assertEqual(version["environment"]["ZVENFIT_RELEASE_REF"], first_ref)
        self.assertEqual(output.getvalue().count(first_ref), 2)
        self.assertEqual(output.getvalue().count(rotated_ref), 2)
        first_proof = f"{first_ref}." + sha256(f"{first_ref}:fixture-version-1".encode()).hexdigest()
        self.assertEqual(output.getvalue().count(first_proof), 2)
        self.assertEqual(verify_version("fixture-version-1", first_proof), ("fixture-version-1", f"release-{first_ref}"))
        self.assertNotIn("secrets", version)
        for key, value in secrets.items():
            self.assertEqual(version["environment"][key], value)
            self.assertNotIn(value, repr(posted[0][1]) + output.getvalue())
        self.assertEqual(posted[2][1], {"operation": "health", "expected_version": "fixture-version-1"})
        self.assertEqual(posted[4][1]["name"], posted[0][1]["name"] + "-1")
        self.assertEqual(posted[4][1]["description"], posted[0][1]["description"])
        self.assertEqual(versions["fixture-function-2"]["environment"]["ZVENFIT_LIFEPAY_API_KEY"], "rotated-api-key")
        self.assertIn("/fixture-function-2?", posted[7][0])
        for value in (*env.values(), "rotated-api-key", "fixture-function-2", "fixture-version-1", *functions):
            self.assertNotIn(value, output.getvalue())

        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.request", side_effect=api), \
                redirect_stdout(StringIO()):
            with self.assertRaisesRegex(DeploymentError, "Инициализация доступна только"):
                publish(sha, b"synthetic package", "fixture", initialize=True, issuance_mode="open")
            self.assertEqual(len(posted), 8)
            publish(sha, b"synthetic package", "fixture", initialize=False, issuance_mode="open")
            open_env = versions["fixture-function-3"]["environment"]
            self.assertEqual(open_env["ZVENFIT_ISSUANCE_MODE"], "open")
            self.assertNotIn(open_env["ZVENFIT_RELEASE_REF"], (first_ref, rotated_ref))
            for field, value in (("release_ref", first_ref), ("function_version", "fixture-version-1")):
                probe_overrides[field] = value
                with self.assertRaisesRegex(DeploymentError, "готовность точной версии"):
                    publish(sha, b"synthetic package", "fixture", initialize=False, issuance_mode="open")
                probe_overrides.clear()
        self.assertEqual(len(functions), 3)

        base_name = posted[0][1]["name"]
        with patch.dict("os.environ", env, clear=True), patch("scripts.deploy_cloud.request", side_effect=api), \
                redirect_stdout(StringIO()):
            writes_before_recheck = len(posted)
            with self.assertRaisesRegex(DeploymentError, "version-proof требует выключенной инициализации"):
                publish(sha, b"synthetic package", "fixture", initialize=True, version_proof=first_proof)
            self.assertEqual(len(posted), writes_before_recheck)
            publish(sha, b"synthetic package", "fixture", initialize=False, version_proof=first_proof)
            self.assertEqual(len(posted), writes_before_recheck + 1)
            versions["fixture-function-1"]["id"] = "fixture-moved-tag"
            with self.assertRaisesRegex(DeploymentError, "не совпадает с согласованным version-proof"):
                publish(sha, b"synthetic package", "fixture", initialize=False, version_proof=first_proof)
            del functions[base_name]
            del versions["fixture-function-1"]
            with self.assertRaisesRegex(DeploymentError, "недоступна для проверки"):
                publish(sha, b"synthetic package", "fixture", initialize=False, version_proof=first_proof)
            self.assertEqual(len(posted), writes_before_recheck + 1)
        with patch.dict("os.environ", {**env, "ZVENFIT_LIFEPAY_API_KEY": "new-replacement-key"}, clear=True), \
                patch("scripts.deploy_cloud.request", side_effect=api), redirect_stdout(StringIO()):
            publish(sha, b"synthetic package", "fixture", initialize=False)
        self.assertEqual(functions[base_name]["id"], "fixture-function-4")
        self.assertNotEqual(functions[base_name]["labels"]["release-ref"], first_ref)

    def test_version_that_appears_between_tag_and_list_reads_prevents_new_function(self):
        name, reference = "fixture-release", "b" * 32
        function = {"id": "fixture-function", "name": name, "status": "ACTIVE", "description": "fixture",
                    "labels": {"release-ref": reference}}
        version = {"id": "fixture-version", "functionId": function["id"], "description": "fixture", "status": "ACTIVE",
                   "tags": [f"release-{reference}"], "environment": {"ZVENFIT_RELEASE_REF": reference}}

        version_without_tag = {**version, "tags": ["$latest"]}
        for listed_version, later_version in (
            (version, version),
            (version, None),
            (version, {**version, "id": "different-version"}),
            (version_without_tag, version),
            (version_without_tag, None),
        ):
            tagged_answers = iter((None, later_version))

            def api(url, **options):
                if url.startswith(f"{FUNCTIONS}/functions?"):
                    return {"functions": [function]}
                if ":listAccessBindings?" in url:
                    return {}
                if "/versions:byTag?" in url:
                    return next(tagged_answers)
                self.assertIn("/versions?", url)
                return {"versions": [listed_version]}

            with self.subTest(tags=listed_version["tags"], found=later_version is not None), \
                    patch("scripts.deploy_cloud.request", side_effect=api):
                if later_version is version:
                    self.assertEqual(select_candidate("fixture-folder", name, "fixture", {}, "token"),
                                     (name, function["id"], version, reference))
                else:
                    with self.assertRaisesRegex(DeploymentError, "Список версий и поиск по тегу расходятся"):
                        select_candidate("fixture-folder", name, "fixture", {}, "token")

    def test_recovery_skips_failed_function_and_function_with_version_under_another_tag(self):
        name = "fixture-release"
        functions = []
        for suffix, status in enumerate(("ERROR", "ACTIVE", "ACTIVE")):
            function_name = f"{name}-{suffix}" if suffix else name
            functions.append((suffix, {"id": f"fixture-{suffix}", "name": function_name, "status": status,
                                       "description": "fixture", "labels": {"release-ref": str(suffix) * 32}}))
        functions[0][1].pop("description")
        creating_on_second_page = False

        def api(url, **options):
            query = parse_qs(urlsplit(url).query)
            if ":listAccessBindings?" in url:
                self.assertNotIn("/fixture-0", url)
                return {}
            if "/versions:byTag?" in url:
                return None
            self.assertIn("/versions?", url)
            if query["functionId"] != ["fixture-1"]:
                return {"versions": []}
            if query.get("pageToken") == ["next"]:
                return {"versions": [{"status": "CREATING"}]}
            response = {"versions": [{"status": "ACTIVE", "tags": ["$latest"]}]}
            if creating_on_second_page:
                response["nextPageToken"] = "next"
            return response

        with patch("scripts.deploy_cloud.release_functions", return_value=functions), \
                patch("scripts.deploy_cloud.request", side_effect=api):
            self.assertEqual(select_candidate("fixture", name, "fixture", {}, "token"),
                             (name + "-2", "fixture-2", None, "2" * 32))
            functions.pop()
            self.assertEqual(select_candidate("fixture", name, "fixture", {}, "token"), (name + "-2", None, None, None))
            creating_on_second_page = True
            with self.assertRaisesRegex(DeploymentError, "ещё создаётся"):
                select_candidate("fixture", name, "fixture", {}, "token")
            creating_on_second_page = False
            functions[0][1]["status"] = "CREATING"
            with self.assertRaisesRegex(DeploymentError, "ещё создаётся"):
                select_candidate("fixture", name, "fixture", {}, "token")
