"""HTTPS transport for the Telegram Bot API. Constructing a client is offline."""
from contextlib import closing
from functools import lru_cache
import json
import re
import socket
import time
from http.client import HTTPException, HTTPSConnection
from ipaddress import IPv4Address
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, getproxies, proxy_bypass


API_HOST = "api.telegram.org"
FALLBACK_CONNECT_TIMEOUT = 3
ROUTE_PROBE_TIMEOUT = 2
ROUTE_CACHE_TTL = 300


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


class TelegramRoute:
    def __init__(self, fallback_ipv4):
        self.fallback_ipv4 = str(IPv4Address(fallback_ipv4))
        self.choice = None

    def prepare(self):
        choice = self.choice
        if choice and time.monotonic() < choice[0]:
            return
        for fallback in (False, True):
            if self.probe(fallback):
                self.choice = (time.monotonic() + ROUTE_CACHE_TTL, fallback)
                return
        self.choice = None

    def probe(self, fallback):
        with closing(HTTPSConnection(API_HOST, timeout=ROUTE_PROBE_TIMEOUT)) as connection:
            if fallback:
                connection._create_connection = self.connect_fallback
            try:
                connection.request("HEAD", "/")
                with connection.getresponse():
                    return True
            except (OSError, HTTPException):
                return False

    def connect_fallback(self, address, timeout, source_address):
        sock = socket.create_connection((self.fallback_ipv4, address[1]),
                                        min(timeout, FALLBACK_CONNECT_TIMEOUT), source_address)
        sock.settimeout(timeout)
        return sock

    def connect(self, address, timeout, source_address):
        # Select the route before TLS or POST. HTTPSConnection still verifies API_HOST.
        choice = self.choice
        if choice and choice[1] and time.monotonic() < choice[0]:
            try:
                return self.connect_fallback(address, timeout, source_address)
            except OSError:
                self.choice = None
                return socket.create_connection(address, timeout, source_address)
        try:
            return socket.create_connection(address, timeout, source_address)
        except OSError:
            self.choice = None
            return self.connect_fallback(address, timeout, source_address)


# Keep the verified route while the Cloud Functions instance handles new updates.
telegram_route = lru_cache(maxsize=1)(TelegramRoute)


class TelegramHTTPSHandler(HTTPSHandler):
    def __init__(self, route):
        super().__init__()
        self.route = route

    def https_open(self, request):
        return self.do_open(self.connection, request, context=self._context)

    def connection(self, host, **kwargs):
        connection = HTTPSConnection(host, **kwargs)
        if connection.host == API_HOST:
            connection._create_connection = self.route.connect
        return connection


class TelegramAPI:
    def __init__(self, token, *, fallback_ipv4=None):
        if not isinstance(token, str) or not re.fullmatch(r"[1-9][0-9]{0,19}:[A-Za-z0-9_-]+", token):
            raise ValueError("Некорректный токен Telegram-бота")
        self.bot_id = token.split(":", 1)[0]
        self._base = f"https://{API_HOST}/bot{token}"
        self._route = telegram_route(fallback_ipv4) if fallback_ipv4 else None
        handlers = [NoRedirect()]
        if self._route:
            handlers.append(TelegramHTTPSHandler(self._route))
        self._opener = build_opener(*handlers)

    def prepare_route(self):
        if self._route and (not getproxies().get("https") or proxy_bypass(API_HOST)):
            self._route.prepare()

    def call(self, method, params):
        if method not in ("getUpdates", "sendMessage", "editMessageText", "answerCallbackQuery"):
            raise ValueError("Неизвестный метод Telegram Bot API")
        request = Request(self._base + "/" + method, data=json.dumps(params).encode(),
                          headers={"Content-Type": "application/json"}, method="POST")
        timeout = params["timeout"] + 10 if method == "getUpdates" else 10
        choice = self._route.choice if self._route else None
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
            if choice is not None and self._route.choice is choice:
                # The next invocation can probe again. This POST may have reached Telegram.
                self._route.choice = None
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
