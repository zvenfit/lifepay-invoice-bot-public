"""Exercise the Bot API connection fallback without outgoing sockets."""
from contextlib import ExitStack
from io import BytesIO
import ssl
import unittest
from unittest.mock import Mock, call, patch

from telegram_transport import TelegramAPI, TelegramAPIError


class TelegramTransportTests(unittest.TestCase):
    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        stack.enter_context(patch("urllib.request.getproxies", return_value={}))
        self.raw_socket = Mock()
        self.tls_socket = Mock()
        self.connect = stack.enter_context(patch("socket.create_connection", return_value=self.raw_socket))
        context = ssl.create_default_context()
        self.wrap = stack.enter_context(patch.object(context, "wrap_socket", return_value=self.tls_socket))
        stack.enter_context(patch("http.client.ssl._create_default_https_context", return_value=context))
        self.tls_socket.makefile.return_value = BytesIO(
            b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 25\r\n\r\n"
            b'{"ok":true,"result":true}'
        )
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
        response = Mock(spec=BytesIO)
        response.readline.side_effect = TimeoutError
        self.tls_socket.makefile.return_value = response
        with self.assertRaises(TelegramAPIError) as failed:
            self.api.call("sendMessage", {"chat_id": 10, "text": "fixture"})
        self.assertIsNone(failed.exception.code)
        self.connect.assert_called_once_with(("api.telegram.org", 443), 10, None)
        response.readline.assert_called_once()
        data = b"".join(args[0] for args, _ in self.tls_socket.sendall.call_args_list)
        self.assertEqual(data.count(b"POST /bot1234:fixture/sendMessage"), 1)
