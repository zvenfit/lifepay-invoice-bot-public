"""Exercise the Bot API connection fallback without outgoing sockets."""
from contextlib import ExitStack, redirect_stdout
from io import BytesIO, RawIOBase, StringIO
import json
import socket
import ssl
from threading import BoundedSemaphore, Event
import unittest
from unittest.mock import Mock, call, patch

from telegram_timing import TelegramTiming, measure, telegram_request
from telegram_transport import MAX_ERROR_BODY, TelegramAPI, TelegramAPIError, TelegramNotSent, telegram_route


standard_connect = socket.create_connection


class TelegramTransportTests(unittest.TestCase):
    def setUp(self):
        telegram_route.cache_clear()
        self.addCleanup(telegram_route.cache_clear)
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch("urllib.request.getproxies", return_value={}))
        stack.enter_context(patch("telegram_transport.getproxies", return_value={}))
        self.raw_socket = Mock()
        self.tls_socket = Mock()
        self.tls_socket.getpeername.return_value = ("192.0.2.1", 443)
        self.connect = stack.enter_context(patch("socket.create_connection", return_value=self.raw_socket))
        context = ssl.create_default_context()
        self.wrap = stack.enter_context(patch.object(context, "wrap_socket", return_value=self.tls_socket))
        stack.enter_context(patch("http.client.ssl._create_default_https_context", return_value=context))
        self.reply = (
            b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 25\r\n\r\n"
            b'{"ok":true,"result":true}'
        )
        self.tls_socket.makefile.return_value = BytesIO(self.reply)
        self.api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1")

    def test_dns_route_stays_first(self):
        self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.connect.assert_called_once_with(("api.telegram.org", 443), 10, None)

    def test_photo_and_caption_travel_in_one_request(self):
        from email import policy
        from email.parser import BytesParser

        payload = {"chat_id": 10, "caption": "Оплата\nhttps://example.invalid/?sum=87500&cur=RUB",
                   "photo": b"\x89PNG\r\n\x1a\n\xff\x00"}
        self.api.call("sendPhoto", payload)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST "), 1)
        line, body = writes.split(b"\r\n", 1)
        self.assertIn(b"/sendPhoto ", line)
        message = BytesParser(policy=policy.default).parsebytes(body)
        parts = {part.get_param("name", header="content-disposition"): part for part in message.iter_parts()}
        self.assertEqual(parts["photo"].get_content_type(), "image/png")
        for field, value in payload.items():
            self.assertEqual(parts[field].get_payload(decode=True),
                             value if isinstance(value, bytes) else str(value).encode())

    def test_stalled_selected_tls_and_primary_tcp_do_not_hold_up_one_post(self):
        release = Event()
        selected_raw, primary_raw = Mock(), Mock()
        selected_tls, primary_tls = Mock(), Mock()
        selected_closed, primary_closed = Event(), Event()
        selected_tls.close.side_effect = selected_closed.set
        primary_tls.close.side_effect = primary_closed.set
        telegram_route("192.0.2.1").choice = (300, "192.0.2.9")

        def connect(address, timeout, source_address, deadline, *, probe):
            if address[0] == "192.0.2.9":
                return selected_raw
            if address[0] == "api.telegram.org":
                self.assertTrue(release.wait(2), "waited for primary TCP before trying fallback")
                return primary_raw
            return self.raw_socket

        def handshake(sock, *, server_hostname):
            self.assertEqual(server_hostname, "api.telegram.org")
            if sock is selected_raw:
                self.assertTrue(release.wait(2), "waited for selected TLS before trying other routes")
                return selected_tls
            return primary_tls if sock is primary_raw else self.tls_socket

        self.wrap.side_effect = handshake
        with patch("telegram_transport.time.monotonic", return_value=0), \
                patch("telegram_transport.connect_before", side_effect=connect):
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            timing = TelegramTiming(0, "callback", False, 0, None)
            try:
                with telegram_request("editMessageText"):
                    self.assertTrue(api.call("editMessageText", {"text": "fixture"}))
            finally:
                with redirect_stdout(StringIO()) as out:
                    timing.finish()
                release.set()
            self.assertTrue(selected_closed.wait(1))
            self.assertTrue(primary_closed.wait(1))
        record = json.loads(out.getvalue())
        self.assertEqual(record["edit_connect_attempts"], 3)
        self.assertIn("edit_connect_fallback_ms", record)
        self.assertNotIn("edit_connect_selected_ms", timing.fields)
        self.assertNotIn("edit_connect_primary_ms", timing.fields)
        selected_tls.sendall.assert_not_called()
        primary_tls.sendall.assert_not_called()
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST /bot1234:fixture/editMessageText"), 1)

    def test_busy_workers_do_not_drop_fallback_after_primary_failure(self):
        busy = Event()
        slots = BoundedSemaphore(1)
        acquire = slots.acquire

        def reserve(blocking):
            available = acquire(blocking)
            if not available:
                busy.set()
            return available

        def connect(address, timeout, source_address):
            if address[0] == "api.telegram.org":
                self.assertTrue(busy.wait(2))
                raise TimeoutError
            return self.raw_socket

        self.connect.side_effect = connect
        with patch("telegram_transport.CONNECT_SLOTS", slots), patch.object(slots, "acquire", reserve):
            self.assertTrue(self.api.call("sendMessage", {"text": "fixture"}))
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST "), 1)

    def test_late_cached_route_cannot_replay_an_ambiguous_send(self):
        route = telegram_route("192.0.2.1")
        for phase in ("write", "read"):
            release, closed = Event(), Event()
            late_raw, late_tls = Mock(), Mock()
            late_tls.close.side_effect = closed.set
            route.choice = (300, "192.0.2.1")
            self.tls_socket.reset_mock()
            self.tls_socket.getpeername.return_value = ("192.0.2.9", 443)
            self.tls_socket.sendall.side_effect = TimeoutError if phase == "write" else None
            self.tls_socket.makefile.side_effect = TimeoutError if phase == "read" else None

            def handshake(sock, **kwargs):
                if sock is late_raw:
                    self.assertTrue(release.wait(2))
                    return late_tls
                return self.tls_socket

            self.wrap.side_effect = handshake
            with self.subTest(phase=phase), patch("telegram_transport.time.monotonic", return_value=0), \
                    patch("telegram_transport.connect_before", side_effect=[late_raw, self.raw_socket]) as connect:
                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                try:
                    with self.assertRaises(TelegramAPIError) as failed:
                        api.call("sendMessage", {"text": "fixture"})
                    self.assertNotIsInstance(failed.exception, TelegramNotSent)
                finally:
                    release.set()
                self.assertTrue(closed.wait(1))
                self.assertEqual(connect.call_count, 2)
            self.assertIsNone(route.choice)
            late_tls.sendall.assert_not_called()
            writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
            self.assertEqual(writes.count(b"POST /bot1234:fixture/sendMessage"), 1)

    def test_slow_primary_does_not_delay_fallback_or_replay_a_lost_post(self):
        primary_started, release_primary, primary_finished = Event(), Event(), Event()
        route = telegram_route("192.0.2.1")

        def probe(fallback, deadline):
            if fallback:
                self.assertTrue(primary_started.wait(1))
                return "192.0.2.1"
            primary_started.set()
            release_primary.wait(2)
            primary_finished.set()
            return "192.0.2.9"

        with patch("telegram_transport.time.monotonic", return_value=0), \
                patch.object(route, "probe", side_effect=probe), \
                patch("telegram_transport.connect_before", return_value=self.raw_socket) as connect:
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            self.tls_socket.makefile.side_effect = TimeoutError
            try:
                api.prepare_route()
                self.assertFalse(primary_finished.is_set())
                self.assertEqual(route.choice[1], "192.0.2.1")
                with self.assertRaises(TelegramAPIError) as failed:
                    api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
                self.assertNotIsInstance(failed.exception, TelegramNotSent)
            finally:
                release_primary.set()
                self.assertTrue(primary_finished.wait(1))
            self.assertIsNone(route.choice)
            connect.assert_called_once_with(("192.0.2.1", 443), 3, None, 50, probe=False)
            writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
            self.assertEqual(writes.count(b"POST /bot1234:fixture/sendMessage"), 1)

    def test_expired_budget_skips_probes_and_does_not_pin_a_late_result(self):
        route = telegram_route("192.0.2.1")
        with patch("telegram_transport.time.monotonic", return_value=49) as clock:
            def expired(*args):
                clock.return_value = 50
                return "192.0.2.9"

            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            with patch.object(route, "probe", side_effect=expired) as probe:
                api.prepare_route()
                api.prepare_route()
            self.assertIsNone(route.choice)
            probe.assert_called_once_with(False, 50)
            self.tls_socket.sendall.assert_not_called()

    def test_saturated_probe_slots_keep_one_normal_post(self):
        with patch("telegram_transport.PROBE_SLOTS", BoundedSemaphore(0)), \
                patch("telegram_transport.connect_before", return_value=self.raw_socket) as connect, \
                patch("telegram_transport.time.monotonic", return_value=0):
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            api.prepare_route()
            self.assertIsNone(telegram_route("192.0.2.1").choice)
            self.assertTrue(api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        connect.assert_called_once_with(("api.telegram.org", 443), 10, None, 50, probe=False)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST "), 1)

    def test_primary_can_win_during_fallback_head_and_stay_cached(self):
        fallback_started, release, finished = Event(), Event(), Event()
        primary, fallback = Mock(), Mock()
        primary.getpeername.return_value = ("192.0.2.9", 443)
        fallback.getpeername.return_value = ("192.0.2.1", 443)
        head = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"

        def primary_response(*args, **kwargs):
            fallback_started.wait(2)
            return BytesIO(head)

        def fallback_response(*args, **kwargs):
            fallback_started.set()
            release.wait(2)
            return BytesIO(head)

        primary.makefile.side_effect = primary_response
        fallback.makefile.side_effect = fallback_response
        fallback.close.side_effect = finished.set
        sockets = {"api.telegram.org": primary, "192.0.2.1": fallback, "192.0.2.9": self.tls_socket}
        self.wrap.side_effect = lambda sock, **kw: sock
        with patch("telegram_transport.connect_before", side_effect=lambda addr, *a, **kw: sockets[addr[0]]), \
                patch("telegram_transport.time.monotonic", return_value=0), redirect_stdout(StringIO()) as out:
            timing = TelegramTiming(0, "callback", False, 0, None)
            try:
                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                api.prepare_route()
                self.assertTrue(fallback_started.is_set())
                self.assertFalse(finished.is_set())
                with telegram_request("editMessageText"):
                    self.assertTrue(api.call("editMessageText", {"text": "private"}))
            finally:
                release.set()
                timing.finish()
            self.assertTrue(finished.wait(1))
            self.assertEqual(telegram_route("192.0.2.1").choice[1], "192.0.2.9")
        for sock in (primary, fallback):
            sock.sendall.assert_called_once()
            request = sock.sendall.call_args.args[0]
            self.assertTrue(request.startswith(b"HEAD / HTTP/1.1"))
            self.assertNotIn(b"fixture", request)
            self.assertNotIn(b"private", request)
        self.assertIn("probe_primary_ms", json.loads(out.getvalue()))
        self.assertNotIn("probe_fallback_ms", json.loads(out.getvalue()))
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST /bot1234:fixture/editMessageText"), 1)

    def test_timing_distinguishes_probes_connection_and_waiting_for_telegram(self):
        elapsed = 0

        def connect(address, timeout, source_address):
            nonlocal elapsed
            if address[0] == "api.telegram.org":
                elapsed += 2
                raise TimeoutError
            elapsed += 0.125
            return self.raw_socket

        def response(*args, **kwargs):
            nonlocal elapsed
            elapsed += 0.5
            return BytesIO(self.reply)

        self.connect.side_effect = connect
        self.tls_socket.makefile.side_effect = response
        with patch("telegram_transport.time.monotonic", side_effect=lambda: elapsed), redirect_stdout(StringIO()) as out:
            timing = TelegramTiming(0, "callback", False, 0, None)
            try:
                with measure("route"):
                    self.api.prepare_route()
                with telegram_request("editMessageText"):
                    self.api.call("editMessageText", {"text": "private"})
                with telegram_request("answerCallbackQuery"):
                    self.api.call("answerCallbackQuery", {"callback_query_id": "private"})
            finally:
                timing.finish()
        result = json.loads(out.getvalue())
        self.assertEqual(result["probe_primary_ms"], 2000)
        self.assertEqual(result["probe_fallback_ms"], 625)
        self.assertEqual(result["route_ms"], 2625)
        self.assertEqual(result["edit_connect_ms"], 125)
        self.assertEqual(result["edit_connect_selected_ms"], 125)
        self.assertEqual(result["edit_connect_attempts"], 1)
        self.assertEqual(result["edit_ms"], 625)
        self.assertEqual(result["reply_ms"], 3250)
        self.assertEqual(result["ack_connect_ms"], 125)
        self.assertEqual(result["ack_connect_attempts"], 1)
        self.assertEqual(result["ack_ms"], 625)
        self.assertEqual(result["total_ms"], 3875)
        self.assertFalse(any(key.startswith("other_") for key in result))
        for value in ("private", "fixture", "192.0.2.1"):
            self.assertNotIn(value, out.getvalue())

    def test_timing_separates_slow_tls_from_rerouting_before_one_post(self):
        def capture(failures):
            elapsed = 0
            telegram_route("192.0.2.1").choice = (300, "192.0.2.9")
            self.tls_socket.reset_mock()
            self.tls_socket.makefile.return_value = BytesIO(self.reply)

            def connect(address, timeout, source_address, deadline, *, probe):
                nonlocal elapsed
                if address[0] in failures:
                    elapsed += failures[address[0]]
                    raise TimeoutError("private")
                return self.raw_socket

            def handshake(sock, **kwargs):
                nonlocal elapsed
                elapsed += 0.75 if failures else 3.75
                return self.tls_socket

            self.wrap.side_effect = handshake
            with patch("telegram_transport.connect_before", side_effect=connect), \
                    patch("telegram_transport.time.monotonic", side_effect=lambda: elapsed), \
                    redirect_stdout(StringIO()) as out:
                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                timing = TelegramTiming(0, "callback", False, 0, None)
                try:
                    with telegram_request("editMessageText"):
                        self.assertTrue(api.call("editMessageText", {"text": "private"}))
                finally:
                    timing.finish()
            data = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
            self.assertEqual(data.count(b"POST "), 1)
            for value in ("private", "fixture", "192.0.2.", "api.telegram.org"):
                self.assertNotIn(value, out.getvalue())
            result = json.loads(out.getvalue())
            self.assertEqual(result["reply_ms"], 3750)
            self.assertEqual(result["edit_connect_ms"], 3750)
            self.assertNotIn("edit_connect_failed", result)
            return result

        slow = capture({})
        rerouted = capture({"192.0.2.9": 3})
        fallback = capture({"192.0.2.9": 2, "api.telegram.org": 1})
        self.assertEqual(slow["edit_connect_attempts"], 1)
        self.assertEqual(slow["edit_connect_selected_ms"], 3750)
        self.assertEqual(slow["edit_connect_tls_ms"], 3750)
        self.assertNotIn("edit_connect_primary_ms", slow)
        self.assertEqual(rerouted["edit_connect_attempts"], 2)
        self.assertTrue(rerouted["edit_connect_selected_failed"])
        self.assertEqual(rerouted["edit_connect_selected_ms"], 3000)
        self.assertEqual(rerouted["edit_connect_primary_ms"], 750)
        self.assertEqual(rerouted["edit_connect_tls_ms"], 750)
        self.assertNotIn("edit_connect_fallback_ms", rerouted)
        self.assertEqual(fallback["edit_connect_attempts"], 3)
        self.assertTrue(fallback["edit_connect_primary_failed"])
        self.assertEqual(fallback["edit_connect_fallback_ms"], 750)

    def test_connect_timeout_selects_fallback_before_sending(self):
        self.connect.side_effect = [TimeoutError, self.raw_socket]
        self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.assertEqual(self.connect.call_args_list, [
            call(("api.telegram.org", 443), 10, None), call(("192.0.2.1", 443), 3, None),
        ])
        self.raw_socket.settimeout.assert_called_once_with(10)
        self.wrap.assert_called_once_with(self.raw_socket, server_hostname="api.telegram.org")
        data = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertIn(b"Host: api.telegram.org\r\n", data)
        self.assertEqual(data.count(b"POST /bot1234:fixture/sendMessage"), 1)

    def test_response_timeout_does_not_repeat_the_request_on_fallback(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[None, "192.0.2.1"]):
            self.api.prepare_route()
        response = Mock(spec=BytesIO)
        response.readline.side_effect = TimeoutError
        self.tls_socket.makefile.return_value = response
        with self.assertRaises(TelegramAPIError) as failed:
            self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
        self.assertIsNone(failed.exception.code)
        self.connect.assert_called_once_with(("192.0.2.1", 443), 3, None)
        self.assertIsNone(route.choice)
        response.readline.assert_called_once()
        data = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(data.count(b"POST /bot1234:fixture/sendMessage"), 1)

    def test_verified_fallback_is_shared_by_callback_and_next_client(self):
        self.connect.side_effect = [TimeoutError, self.raw_socket, self.raw_socket, self.raw_socket]
        head = b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\n\r\n"
        self.tls_socket.makefile.side_effect = [BytesIO(head), BytesIO(self.reply), BytesIO(self.reply)]

        self.api.prepare_route()
        self.assertTrue(self.api.call("answerCallbackQuery", {"callback_query_id": "fixture"}))
        next_client = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1")
        next_client.prepare_route()
        self.assertTrue(next_client.call("editMessageText", {"chat_id": 10, "message_id": 5, "text": "fixture"}))

        self.assertEqual(self.connect.call_args_list, [
            call(("api.telegram.org", 443), 2, None), call(("192.0.2.1", 443), 2, None),
            call(("192.0.2.1", 443), 3, None), call(("192.0.2.1", 443), 3, None),
        ])
        self.assertEqual(self.wrap.call_args_list, [call(self.raw_socket, server_hostname="api.telegram.org")] * 3)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"HEAD / HTTP/1.1"), 1)
        probe, updates = writes.split(b"POST ", maxsplit=1)
        self.assertNotIn(b"1234:fixture", probe)
        self.assertIn(b"/bot1234:fixture/answerCallbackQuery", updates)
        self.assertEqual(writes.count(b"POST "), 2)

    def test_failed_probes_keep_the_original_primary_timeout(self):
        self.connect.side_effect = [TimeoutError, TimeoutError, self.raw_socket]
        self.api.prepare_route()
        self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.assertEqual(self.connect.call_args_list, [
            call(("api.telegram.org", 443), 2, None), call(("192.0.2.1", 443), 2, None),
            call(("api.telegram.org", 443), 10, None),
        ])

    def test_expired_fallback_is_replaced_by_healthy_primary(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[None, "192.0.2.1", "192.0.2.9"]) as probe, \
                patch("telegram_transport.time.monotonic") as clock:
            clock.return_value = 10
            self.api.prepare_route()
            clock.return_value = 309
            self.api.prepare_route()
            self.assertEqual(probe.call_args_list, [call(False, None), call(True, None)])
            clock.return_value = 310
            self.api.prepare_route()
            self.assertEqual(probe.call_args_list, [call(False, None), call(True, None), call(False, None)])
            self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.connect.assert_called_once_with(("192.0.2.9", 443), 3, None)

    def test_prepared_route_survives_cache_expiry_for_both_callback_requests(self):
        route = telegram_route("192.0.2.1")
        route.choice = (300, "192.0.2.9")
        with patch("telegram_transport.time.monotonic", return_value=299.5) as clock:
            self.api.prepare_route()
            clock.return_value = 301
            self.tls_socket.makefile.side_effect = [BytesIO(self.reply), BytesIO(self.reply)]
            self.api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
            self.api.call("editMessageText", {"chat_id": 10, "message_id": 5, "text": "fixture"})
        self.assertEqual(self.connect.call_args_list, [call(("192.0.2.9", 443), 3, None)] * 2)

    def test_unreachable_cached_fallback_uses_primary_before_sending(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[None, "192.0.2.1"]):
            self.api.prepare_route()
        self.connect.side_effect = [TimeoutError, self.raw_socket]
        self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.assertEqual(self.connect.call_args_list, [
            call(("192.0.2.1", 443), 3, None), call(("api.telegram.org", 443), 10, None),
        ])
        self.assertIsNone(route.choice)

    def test_primary_probe_pins_the_address_for_both_callback_requests(self):
        self.tls_socket.getpeername.return_value = ("192.0.2.9", 443)
        head = b"HTTP/1.1 302 Found\r\nContent-Length: 0\r\n\r\n"
        self.tls_socket.makefile.side_effect = [BytesIO(head), BytesIO(self.reply), BytesIO(self.reply)]
        ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2001:db8::1", 443, 0, 0))
        ipv4 = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        unavailable = Mock()
        unavailable.connect.side_effect = TimeoutError
        self.connect.side_effect = standard_connect
        with patch("socket.getaddrinfo", side_effect=[[ipv6, ipv4], [ipv4], [ipv4]]) as resolve, \
                patch("socket.socket", side_effect=[unavailable, self.raw_socket, self.raw_socket, self.raw_socket]):
            self.api.prepare_route()
            self.api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
            self.api.call("editMessageText", {"chat_id": 10, "message_id": 5, "text": "fixture"})

        self.assertEqual(self.connect.call_args_list, [
            call(("api.telegram.org", 443), 2, None),
            call(("192.0.2.9", 443), 3, None), call(("192.0.2.9", 443), 3, None),
        ])
        self.assertEqual([attempt.args[0] for attempt in resolve.call_args_list],
                         ["api.telegram.org", "192.0.2.9", "192.0.2.9"])
        unavailable.connect.assert_called_once_with(ipv6[4])
        unavailable.settimeout.assert_called_once_with(2)
        self.assertEqual(self.wrap.call_args_list, [call(self.raw_socket, server_hostname="api.telegram.org")] * 3)

    def test_primary_probe_keeps_time_for_ipv4_when_ipv6_stalls_and_fallback_fails(self):
        ipv6 = (socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("2001:db8::1", 443, 0, 0))
        ipv4 = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        fallback = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 443))
        addresses = {"api.telegram.org": [ipv6, ipv4], "192.0.2.9": [ipv4], "192.0.2.1": [fallback]}
        fallback_failed = Event()
        self.tls_socket.getpeername.return_value = ipv4[4]
        self.tls_socket.makefile.side_effect = [BytesIO(self.reply), BytesIO(self.reply)]
        with patch("telegram_transport.time.monotonic", return_value=0) as clock, \
                patch("socket.getaddrinfo", side_effect=lambda host, *a, **kw: addresses[host]) as resolve, \
                patch("socket.socket") as new_socket:
            def open_socket(*args):
                sock = Mock()

                def connect(peer):
                    if peer == fallback[4]:
                        fallback_failed.set()
                        raise ConnectionRefusedError
                    if peer == ipv6[4]:
                        fallback_failed.wait(1)
                        clock.return_value += sock.settimeout.call_args.args[0]
                        raise socket.timeout()

                sock.connect.side_effect = connect
                return sock

            new_socket.side_effect = open_socket
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            api.prepare_route()
            self.assertTrue(fallback_failed.is_set())
            self.assertTrue(api.call("editMessageText", {"text": "fixture"}))
            self.assertEqual(resolve.call_args.args[0], "192.0.2.9")
            self.assertLess(clock.return_value, 2)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST "), 1)

    def test_failed_tls_on_cached_fallback_pins_the_recovered_primary(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[None, "192.0.2.1"]):
            self.api.prepare_route()
        self.wrap.side_effect = [ssl.SSLEOFError, self.tls_socket, self.tls_socket]
        self.tls_socket.getpeername.return_value = ("192.0.2.9", 443)
        self.tls_socket.makefile.side_effect = [BytesIO(self.reply), BytesIO(self.reply)]
        self.api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
        self.api.call("editMessageText", {"chat_id": 10, "message_id": 5, "text": "fixture"})
        self.assertEqual(self.connect.call_args_list, [
            call(("192.0.2.1", 443), 3, None), call(("api.telegram.org", 443), 10, None),
            call(("192.0.2.9", 443), 3, None),
        ])
        self.assertEqual(self.wrap.call_args_list, [call(self.raw_socket, server_hostname="api.telegram.org")] * 3)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST /bot1234:fixture/answerCallbackQuery"), 1)
        self.assertEqual(writes.count(b"POST /bot1234:fixture/editMessageText"), 1)

    def test_failover_uses_remaining_budget_and_never_writes_after_deadline(self):
        route = telegram_route("192.0.2.1")
        route.choice = (300, "192.0.2.1")
        fallback = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 443))
        primary = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        backup_socket = Mock()
        with patch("telegram_transport.time.monotonic", return_value=37) as clock, \
                patch("socket.getaddrinfo", side_effect=[[fallback], [primary]]), \
                patch("socket.socket", side_effect=[backup_socket, self.raw_socket]):
            def expired_handshake(sock, **kwargs):
                if sock is backup_socket:
                    clock.return_value = 48
                    raise ssl.SSLEOFError
                clock.return_value = 50
                return self.tls_socket

            backup_socket.connect.side_effect = lambda _: setattr(clock, "return_value", 39)
            self.raw_socket.connect.side_effect = lambda _: setattr(clock, "return_value", 49)
            self.wrap.side_effect = expired_handshake
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            with self.assertRaises(TelegramNotSent):
                api.call("sendMessage", {"chat_id": 10, "text": "fixture"})

        self.assertEqual(backup_socket.settimeout.call_args_list, [call(3), call(10)])
        self.assertEqual(self.raw_socket.settimeout.call_args_list, [call(2), call(1)])
        self.tls_socket.sendall.assert_not_called()

    def test_ack_connection_exhausting_its_budget_keeps_cached_route(self):
        route = telegram_route("192.0.2.1")
        choice = route.choice = (300, "192.0.2.1")
        fallback = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 443))
        with patch("telegram_transport.time.monotonic", return_value=49) as clock, \
                patch("socket.getaddrinfo", return_value=[fallback]) as resolve, \
                patch("socket.socket", return_value=self.raw_socket):
            def connect_timeout(_):
                clock.return_value = 50
                raise TimeoutError

            self.raw_socket.connect.side_effect = connect_timeout
            api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
            with self.assertRaises(TelegramNotSent):
                api.call("answerCallbackQuery", {"callback_query_id": "fixture"})

        resolve.assert_called_once()
        self.assertIs(route.choice, choice)
        self.tls_socket.sendall.assert_not_called()

    def test_full_socket_timeout_crossing_deadline_rechecks_route(self):
        route = telegram_route("192.0.2.1")
        peer = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        response = Mock(spec=BytesIO)
        self.tls_socket.makefile.return_value = response
        for phase, operation in (("tcp", self.raw_socket.connect), ("tls", self.wrap),
                                 ("write", self.tls_socket.sendall), ("read", response.readinto)):
            timeout = 3 if phase == "tcp" else 10
            sock = self.raw_socket if phase in ("tcp", "tls") else self.tls_socket
            start = 50 - timeout - 0.001
            with self.subTest(phase=phase), patch("telegram_transport.time.monotonic", return_value=start) as clock, \
                    patch("socket.getaddrinfo", return_value=[peer]), patch("socket.socket", return_value=self.raw_socket):
                route.choice = (300, "192.0.2.9")

                def full_timeout(*args, **kwargs):
                    self.assertEqual(sock.settimeout.call_args.args[0], timeout)
                    clock.return_value += timeout + 0.002
                    raise socket.timeout()

                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                operation.side_effect = full_timeout
                try:
                    with self.assertRaises(TelegramAPIError) as failed:
                        api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
                finally:
                    operation.side_effect = None
                self.assertEqual(isinstance(failed.exception, TelegramNotSent), phase in ("tcp", "tls"))
                self.assertIsNone(route.choice)
                with patch.object(route, "probe", return_value="192.0.2.10") as probe:
                    next_api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=100)
                    next_api.prepare_route()
                probe.assert_called_once_with(False, 100)
                self.assertEqual(next_api._https.peer, "192.0.2.10")

    def test_ack_deadline_during_http_keeps_route_for_next_update(self):
        route = telegram_route("192.0.2.1")
        peer = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        for phase in ("write", "after_headers", "read"):
            with self.subTest(phase=phase), patch("telegram_transport.time.monotonic", return_value=49) as clock, \
                    patch("socket.getaddrinfo", return_value=[peer]), patch("socket.socket", return_value=self.raw_socket):
                choice = route.choice = (300, "192.0.2.9")
                self.tls_socket.reset_mock()

                def send(data):
                    if phase == "write":
                        clock.return_value = 50
                        raise socket.timeout()
                    if phase == "after_headers":
                        clock.return_value = 50

                class LateResponse(BytesIO):
                    def readinto(self, buffer):
                        count = super().readinto(buffer)
                        clock.return_value = 50
                        return count

                self.tls_socket.sendall.side_effect = send
                self.tls_socket.makefile.return_value = LateResponse(self.reply)
                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                with self.assertRaises(TelegramAPIError) as failed:
                    api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
                self.assertNotIsInstance(failed.exception, TelegramNotSent)
                self.assertEqual(self.tls_socket.sendall.call_count, 2 if phase == "read" else 1)
                self.assertIs(route.choice, choice)
                with patch.object(route, "probe") as probe:
                    TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=100).prepare_route()
                probe.assert_not_called()

    def test_second_dns_address_cannot_start_after_budget_expires(self):
        primary = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        secondary = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.10", 443))
        with patch("telegram_transport.time.monotonic", return_value=47) as clock, \
                patch("socket.getaddrinfo", return_value=[primary, secondary]), \
                patch("socket.socket", return_value=self.raw_socket) as new_socket:
            def connect_timeout(_):
                clock.return_value = 50
                raise TimeoutError

            self.raw_socket.connect.side_effect = connect_timeout
            api = TelegramAPI("1234:fixture", deadline=50)
            with self.assertRaises(TelegramNotSent):
                api.call("sendMessage", {"chat_id": 10, "text": "fixture"})

        new_socket.assert_called_once()
        self.raw_socket.settimeout.assert_called_once_with(3)
        self.raw_socket.connect.assert_called_once_with(primary[4])
        self.wrap.assert_not_called()

    def test_stalled_dns_does_not_delay_the_caller_or_block_a_numeric_route(self):
        peer = ("192.0.2.1", 443)
        addresses = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", peer)]
        started = Event()
        unblock = Event()
        finished = Event()

        def resolve(host, port, *, type, flags=0):
            if flags == socket.AI_NUMERICHOST:
                self.assertEqual((host, port), peer)
                return addresses
            started.set()
            try:
                unblock.wait(3)
                return addresses
            finally:
                finished.set()

        with patch("telegram_transport.time.monotonic", return_value=49.9), \
                patch("telegram_transport.DNS_SLOTS", BoundedSemaphore(1)), \
                patch("socket.getaddrinfo", side_effect=resolve) as dns, \
                patch("socket.socket", return_value=self.raw_socket):
            try:
                api = TelegramAPI("1234:fixture", deadline=50)
                with self.assertRaises(TelegramNotSent):
                    api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
                self.assertTrue(started.wait(1))
                self.assertFalse(finished.is_set())
                self.tls_socket.sendall.assert_not_called()
                with self.assertRaises(TelegramNotSent):
                    api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
                dns.assert_called_once()

                route = telegram_route("192.0.2.1")
                route.choice = (300, "192.0.2.1")
                api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                self.assertTrue(api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
                self.assertFalse(finished.is_set())
                self.assertEqual(dns.call_count, 2)
            finally:
                unblock.set()
                self.assertTrue(finished.wait(1))

    def test_absolute_deadline_applies_to_successive_header_and_body_reads(self):
        headers, body = self.reply.split(b"\r\n\r\n")
        status, fields = headers.split(b"\r\n", 1)
        fragments = {
            "headers": [status + b"\r\n", fields + b"\r\n", b"\r\n", body],
            "body": [headers + b"\r\n\r\n", body[:5], body[5:]],
        }
        primary = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        for phase, pieces in fragments.items():
            with self.subTest(phase=phase), patch("telegram_transport.time.monotonic", return_value=41) as clock, \
                    patch("socket.getaddrinfo", return_value=[primary]), \
                    patch("socket.socket", return_value=self.raw_socket):
                chunks = iter(pieces)
                read_timeouts = []
                tls_socket = self.tls_socket
                tls_socket.reset_mock()

                class SlowReply(RawIOBase):
                    def readable(self):
                        return True

                    def readinto(self, buffer):
                        read_timeouts.append(tls_socket.settimeout.call_args.args[0])
                        chunk = next(chunks, b"")
                        buffer[:len(chunk)] = chunk
                        clock.return_value += 4
                        return len(chunk)

                self.tls_socket.makefile.return_value = SlowReply()
                api = TelegramAPI("1234:fixture", deadline=50)
                with self.assertRaises(TelegramAPIError) as failed:
                    api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
                self.assertNotIsInstance(failed.exception, TelegramNotSent)
                self.assertEqual(read_timeouts, [9, 5, 1])
                writes = b"".join(args[0] for args, _ in tls_socket.sendall.call_args_list)
                self.assertEqual(writes.count(b"POST "), 1)

    def test_deadline_after_the_request_headers_is_ambiguous(self):
        primary = (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.9", 443))
        with patch("telegram_transport.time.monotonic", return_value=49) as clock, \
                patch("socket.getaddrinfo", return_value=[primary]), \
                patch("socket.socket", return_value=self.raw_socket):
            self.tls_socket.sendall.side_effect = lambda _: setattr(clock, "return_value", 50)
            api = TelegramAPI("1234:fixture", deadline=50)
            with self.assertRaises(TelegramAPIError) as failed:
                api.call("sendMessage", {"chat_id": 10, "text": "fixture"})

        self.assertNotIsInstance(failed.exception, TelegramNotSent)
        self.tls_socket.sendall.assert_called_once()
        self.assertTrue(self.tls_socket.sendall.call_args.args[0].startswith(b"POST "))

    def test_http_error_body_timeout_rechecks_route_only_for_full_timeout(self):
        route = telegram_route("192.0.2.1")
        for code in (400, 408, 429):
            for start, recheck in ((39.999, True), (49, False)):
                with self.subTest(code=code, start=start), \
                        patch("telegram_transport.time.monotonic", return_value=start) as clock, \
                        patch("telegram_transport.connect_before", return_value=self.raw_socket):
                    route.choice = (300, "192.0.2.9")
                    headers = f"HTTP/1.1 {code} Error\r\nContent-Length: 21\r\n\r\n".encode()

                    class StalledBody(BytesIO):
                        def readinto(self, buffer):
                            if self.tell() == 0:
                                return super().readinto(buffer)
                            clock.return_value = 50.001
                            raise socket.timeout()

                    self.tls_socket.makefile.return_value = StalledBody(headers)
                    api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=50)
                    with self.assertRaises(TelegramAPIError) as failed:
                        api.call("answerCallbackQuery", {"callback_query_id": "fixture"})
                    self.assertEqual(failed.exception.code, code)
                    with patch.object(route, "probe", return_value="192.0.2.10") as probe:
                        next_api = TelegramAPI("1234:fixture", fallback_ipv4="192.0.2.1", deadline=100)
                        next_api.prepare_route()
                    self.assertEqual(probe.call_count, int(recheck))
                    self.assertEqual(next_api._https.peer, "192.0.2.10" if recheck else "192.0.2.9")

    def test_edit_needs_a_complete_telegram_error_before_falling_back(self):
        rejected = b'{"ok":false,"error_code":400,"description":"Bad Request: message cannot be edited"}'
        for body, missing, expected in (
                (rejected, 0, 400), (rejected, 5, None), (rejected.ljust(MAX_ERROR_BODY) + b"x", 0, None),
                (b'{"ok":', 0, None), (b'{"ok":false,"error_code":400}', 0, None)):
            with self.subTest(size=len(body), missing=missing):
                header = f"HTTP/1.1 400 Bad Request\r\nContent-Length: {len(body) + missing}\r\n\r\n".encode()
                self.tls_socket.makefile.return_value = BytesIO(header + body)
                with self.assertRaises(TelegramAPIError) as failed:
                    self.api.call("editMessageText", {"chat_id": 1, "message_id": 2, "text": "fixture"})
                self.assertEqual(failed.exception.code, expected)
                self.assertFalse(failed.exception.not_modified)

    def test_503_head_is_not_cached(self):
        self.connect.side_effect = [TimeoutError, self.raw_socket]
        self.tls_socket.makefile.return_value = BytesIO(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
        self.api.prepare_route()
        self.assertIsNone(telegram_route("192.0.2.1").choice)

    def test_503_post_invalidates_cached_route_without_resending(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[None, "192.0.2.1"]):
            self.api.prepare_route()
        self.tls_socket.makefile.return_value = BytesIO(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\n\r\n")
        with self.assertRaises(TelegramAPIError) as failed:
            self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
        self.assertEqual(failed.exception.code, 503)
        self.assertIsNone(route.choice)
        self.connect.assert_called_once_with(("192.0.2.1", 443), 3, None)
        writes = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(writes.count(b"POST /bot1234:fixture/sendMessage"), 1)
