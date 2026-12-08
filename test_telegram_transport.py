"""Exercise the Bot API connection fallback without outgoing sockets."""
from contextlib import ExitStack
from io import BytesIO
import ssl
import unittest
from unittest.mock import Mock, call, patch

from telegram_transport import TelegramAPI, TelegramAPIError, telegram_route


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
        with patch.object(route, "probe", side_effect=[False, True]):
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
        with patch.object(route, "probe", side_effect=[False, True, True]) as probe, \
                patch("telegram_transport.time.monotonic") as clock:
            clock.return_value = 10
            self.api.prepare_route()
            clock.return_value = 309
            self.api.prepare_route()
            self.assertEqual(probe.call_args_list, [call(False), call(True)])
            clock.return_value = 310
            self.api.prepare_route()
            self.assertEqual(probe.call_args_list, [call(False), call(True), call(False)])
            self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.connect.assert_called_once_with(("api.telegram.org", 443), 10, None)

    def test_unreachable_cached_fallback_uses_primary_before_sending(self):
        route = telegram_route("192.0.2.1")
        with patch.object(route, "probe", side_effect=[False, True]):
            self.api.prepare_route()
        self.connect.side_effect = [TimeoutError, self.raw_socket]
        self.assertTrue(self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"}))
        self.assertEqual(self.connect.call_args_list, [
            call(("192.0.2.1", 443), 3, None), call(("api.telegram.org", 443), 10, None),
        ])
        self.assertIsNone(route.choice)
