"""HTTPS transport for the Telegram Bot API. Constructing a client is offline."""
import json
import re
import socket
from http.client import HTTPException, HTTPSConnection
from ipaddress import IPv4Address
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener


API_HOST = "api.telegram.org"
FALLBACK_CONNECT_TIMEOUT = 3


class TelegramAPIError(Exception):
    def __init__(self, code, retry_after=None, *, not_modified=False):
        super().__init__("Ошибка обращения к Telegram Bot API")
        self.code = code
        self.retry_after = retry_after
        self.not_modified = not_modified

    @property
    def retryable(self):
        return self.code in (None, 408, 429) or self.code >= 500


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


class TelegramHTTPSHandler(HTTPSHandler):
    def __init__(self, fallback_ipv4):
        super().__init__()
        self.fallback_ipv4 = str(IPv4Address(fallback_ipv4))

    def https_open(self, request):
        return self.do_open(self.connection, request, context=self._context)

    def connection(self, host, **kwargs):
        connection = HTTPSConnection(host, **kwargs)
        if connection.host == API_HOST:
            connection._create_connection = self.connect_socket
        return connection

    def connect_socket(self, address, timeout, source_address):
        # Choose an address at TCP connect time, before TLS or the HTTP request.
        # HTTPSConnection still verifies the certificate for API_HOST.
        try:
            return socket.create_connection(address, timeout, source_address)
        except OSError:
            fallback_timeout = min(timeout, FALLBACK_CONNECT_TIMEOUT)
            sock = socket.create_connection((self.fallback_ipv4, address[1]), fallback_timeout, source_address)
        sock.settimeout(timeout)
        return sock


class TelegramAPI:
    def __init__(self, token, *, fallback_ipv4=None):
        if not isinstance(token, str) or not re.fullmatch(r"[1-9][0-9]{0,19}:[A-Za-z0-9_-]+", token):
            raise ValueError("Некорректный токен Telegram-бота")
        self.bot_id = token.split(":", 1)[0]
        self._base = f"https://{API_HOST}/bot{token}"
        handlers = [NoRedirect()]
        if fallback_ipv4:
            handlers.append(TelegramHTTPSHandler(fallback_ipv4))
        self._opener = build_opener(*handlers)

    def call(self, method, params):
        if method not in ("getUpdates", "sendMessage", "editMessageText", "answerCallbackQuery"):
            raise ValueError("Неизвестный метод Telegram Bot API")
        request = Request(self._base + "/" + method, data=json.dumps(params).encode(),
                          headers={"Content-Type": "application/json"}, method="POST")
        timeout = params["timeout"] + 10 if method == "getUpdates" else 10
        code = 502
        try:
            with self._opener.open(request, timeout=timeout) as reply:
                raw = reply.read(2**20)
        except HTTPError as error:
            code = error.code
            try:
                with error:
                    raw = error.read(16384)
            except (OSError, HTTPException):
                raise TelegramAPIError(code) from None
        except (OSError, URLError, HTTPException):
            raise TelegramAPIError(None) from None
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeError, RecursionError):
            raise TelegramAPIError(code) from None
        if not isinstance(payload, dict):
            raise TelegramAPIError(code)
        if payload.get("ok") is True and "result" in payload:
            return payload["result"]
        parameters = payload.get("parameters")
        retry = parameters.get("retry_after") if isinstance(parameters, dict) else None
        description = payload.get("description", "")
        code = payload.get("error_code", code)
        raise TelegramAPIError(code if type(code) is int else 502,
                               retry if type(retry) is int and retry > 0 else None,
                               not_modified=code == 400 and isinstance(description, str)
                               and "message is not modified" in description.lower())
