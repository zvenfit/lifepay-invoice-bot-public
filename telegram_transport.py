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
            address = self.probe(fallback)
            if address is not None:
                self.choice = (time.monotonic() + ROUTE_CACHE_TTL, address)
                return
        self.invalidate(choice)

    def probe(self, fallback):
        with closing(HTTPSConnection(API_HOST, timeout=ROUTE_PROBE_TIMEOUT)) as connection:
            if fallback:
                connection._create_connection = self.connect_fallback
            try:
                connection.connect()
                address = connection.sock.getpeername()[0]
                connection.request("HEAD", "/")
                with connection.getresponse() as response:
                    return address if response.status < 500 else None
            except (OSError, HTTPException):
                return None

    def connect_fallback(self, address, timeout, source_address):
        return socket.create_connection((self.fallback_ipv4, address[1]), timeout, source_address)

    def invalidate(self, choice):
        if self.choice is choice:
            self.choice = None


# Keep the verified route while the Cloud Functions instance handles new updates.
telegram_route = lru_cache(maxsize=1)(TelegramRoute)


class TelegramHTTPSConnection(HTTPSConnection):
    def __init__(self, host, *, route, **kwargs):
        super().__init__(host, **kwargs)
        self.route = route

    def connect(self):
        choice = self.route.choice
        preferred = choice[1] if choice and time.monotonic() < choice[0] else None
        if preferred is not None:
            try:
                return self.connect_to(preferred)
            except OSError:
                self.route.invalidate(choice)
        try:
            self.connect_to()
        except OSError:
            self.route.invalidate(choice)
            if preferred == self.route.fallback_ipv4:
                raise
            self.connect_to(self.route.fallback_ipv4)

    def connect_to(self, peer=None):
        # This calls only TCP and TLS, before http.client writes any HTTP bytes.
        # Keep the original host for SNI and certificate verification.
        def open_socket(address, timeout, source_address):
            if peer is None:
                return socket.create_connection(address, timeout, source_address)
            sock = socket.create_connection((peer, address[1]), min(timeout, FALLBACK_CONNECT_TIMEOUT), source_address)
            sock.settimeout(timeout)
            return sock

        self._create_connection = open_socket
        try:
            super().connect()
        except OSError:
            sock, self.sock = self.sock, None
            if sock is not None:
                sock.close()
            raise


class TelegramHTTPSHandler(HTTPSHandler):
    def __init__(self, route):
        super().__init__()
        self.route = route

    def https_open(self, request):
        return self.do_open(self.connection, request, context=self._context)

    def connection(self, host, **kwargs):
        if host == API_HOST:
            return TelegramHTTPSConnection(host, route=self.route, **kwargs)
        return HTTPSConnection(host, **kwargs)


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
            if self._route and 500 <= code < 600:
                self._route.invalidate(choice)
            try:
                with error:
                    raw = error.read(16384)
            except (OSError, HTTPException):
                raise TelegramAPIError(code) from None
        except (OSError, URLError, HTTPException):
            if self._route:
                # The next invocation can probe again. This POST may have reached Telegram.
                self._route.invalidate(choice)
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
