"""HTTPS transport for the Telegram Bot API. Constructing a client is offline."""
from contextlib import closing
from functools import lru_cache
import json
import re
import socket
import time
from http.client import HTTPConnection, HTTPException, HTTPSConnection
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


class TelegramNotSent(TelegramAPIError):
    """No bytes of the Bot API request were written."""

    def __init__(self):
        super().__init__(None)


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


class TelegramRoute:
    def __init__(self, fallback_ipv4):
        self.fallback_ipv4 = str(IPv4Address(fallback_ipv4))
        self.choice = None

    def prepare(self, deadline):
        choice = self.choice
        if choice and time.monotonic() < choice[0]:
            return choice
        for fallback in (False, True):
            address = self.probe(fallback, deadline)
            if address is not None:
                choice = (time.monotonic() + ROUTE_CACHE_TTL, address)
                self.choice = choice
                return choice
        self.invalidate(choice)
        return None

    def probe(self, fallback, deadline):
        with closing(TelegramHTTPSConnection(API_HOST, routes=None, deadline=deadline,
                                             timeout=ROUTE_PROBE_TIMEOUT)) as connection:
            try:
                connection.connect_to(self.fallback_ipv4 if fallback else None)
                address = connection.sock.getpeername()[0]
                connection.request("HEAD", "/")
                with connection.getresponse() as response:
                    return address if response.status < 500 else None
            except (OSError, HTTPException, TelegramNotSent):
                return None

    def invalidate(self, choice):
        if self.choice is choice:
            self.choice = None


# Keep the verified route while the Cloud Functions instance handles new updates.
telegram_route = lru_cache(maxsize=1)(TelegramRoute)


def remaining_timeout(timeout, deadline):
    if deadline is None:
        return timeout
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Истекло время обращения к Telegram")
    return min(timeout, remaining)


def connect_before(address, timeout, source_address, deadline):
    if deadline is None:
        return socket.create_connection(address, timeout, source_address)
    remaining_timeout(timeout, deadline)
    error = OSError("Не найден адрес Telegram")
    for family, socktype, proto, _, peer in socket.getaddrinfo(*address, type=socket.SOCK_STREAM):
        # Resolution can return several addresses after spending part of the budget.
        allowed = remaining_timeout(timeout, deadline)
        sock = None
        try:
            sock = socket.socket(family, socktype, proto)
            if source_address:
                sock.bind(source_address)
            sock.settimeout(allowed)
            sock.connect(peer)
            return sock
        except OSError as failed:
            if sock is not None:
                sock.close()
            error = failed
    raise error


class TelegramHTTPSConnection(HTTPSConnection):
    def __init__(self, host, *, routes, deadline, **kwargs):
        super().__init__(host, **kwargs)
        self.routes = routes
        self.deadline = deadline
        self._tls_ready = False
        self._request_started = False

    def connect(self):
        preferred = self.routes.peer if self.routes else None
        if preferred is not None:
            try:
                return self.connect_to(preferred)
            except OSError:
                self.routes.invalidate()
        try:
            self.connect_to()
        except OSError:
            if self.routes is None or preferred == self.routes.cache.fallback_ipv4:
                raise
            self.connect_to(self.routes.cache.fallback_ipv4)
        if self.routes:
            self.routes.peer = self.sock.getpeername()[0]

    def connect_to(self, peer=None):
        # This calls only TCP and TLS, before http.client writes any HTTP bytes.
        # Keep the original host for SNI and certificate verification.
        def open_socket(address, timeout, source_address):
            if peer is not None:
                address = (peer, address[1])
                timeout = min(timeout, FALLBACK_CONNECT_TIMEOUT)
            return connect_before(address, timeout, source_address, self.deadline)

        self._create_connection = open_socket
        try:
            HTTPConnection.connect(self)
            if self.deadline is not None or (peer is not None and self.timeout > FALLBACK_CONNECT_TIMEOUT):
                self.sock.settimeout(remaining_timeout(self.timeout, self.deadline))
            self.sock = self._context.wrap_socket(self.sock, server_hostname=self._tunnel_host or self.host)
            self._tls_ready = True
        except (OSError, HTTPException, TelegramNotSent):
            sock, self.sock = self.sock, None
            if sock is not None:
                sock.close()
            raise

    def send(self, data):
        if self.deadline is not None:
            try:
                if self.sock is None and not self._request_started:
                    self.connect()
                self.sock.settimeout(remaining_timeout(self.timeout, self.deadline))
            except (OSError, HTTPException):
                if not self._request_started:
                    raise TelegramNotSent() from None
                raise
            # A proxy can write CONNECT during connect(), before the Bot API request.
            if self._tls_ready:
                self._request_started = True
        super().send(data)

    def getresponse(self):
        if self.deadline is not None:
            self.sock.settimeout(remaining_timeout(self.timeout, self.deadline))
        return super().getresponse()


class TelegramHTTPSHandler(HTTPSHandler):
    def __init__(self, cache, deadline):
        super().__init__()
        self.cache = cache
        self.deadline = deadline
        choice = cache.choice if cache else None
        self.select(choice if choice and time.monotonic() < choice[0] else None)

    def select(self, choice):
        # The shared cache's TTL applies at selection, before this update takes the YDB lease.
        self.choice = choice
        self.peer = choice[1] if choice else None

    def prepare(self):
        self.select(self.cache.prepare(self.deadline))

    def invalidate(self):
        if self.cache:
            self.cache.invalidate(self.choice)
        self.select(None)

    def https_open(self, request):
        return self.do_open(self.connection, request, context=self._context)

    def connection(self, host, **kwargs):
        direct = self if self.cache and host == API_HOST else None
        if self.deadline is not None or direct:
            return TelegramHTTPSConnection(host, routes=direct, deadline=self.deadline, **kwargs)
        return HTTPSConnection(host, **kwargs)


class TelegramAPI:
    def __init__(self, token, *, fallback_ipv4=None, deadline=None):
        if not isinstance(token, str) or not re.fullmatch(r"[1-9][0-9]{0,19}:[A-Za-z0-9_-]+", token):
            raise ValueError("Некорректный токен Telegram-бота")
        self.bot_id = token.split(":", 1)[0]
        self._base = f"https://{API_HOST}/bot{token}"
        route = telegram_route(fallback_ipv4) if fallback_ipv4 else None
        self._https = TelegramHTTPSHandler(route, deadline) if route or deadline is not None else None
        handlers = [NoRedirect()]
        if self._https:
            handlers.append(self._https)
        self._opener = build_opener(*handlers)

    def prepare_route(self):
        if self._https and self._https.cache and (not getproxies().get("https") or proxy_bypass(API_HOST)):
            self._https.prepare()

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
            if self._https and 500 <= code < 600:
                self._https.invalidate()
            try:
                with error:
                    raw = error.read(16384)
            except (OSError, HTTPException):
                raise TelegramAPIError(code) from None
        except (OSError, URLError, HTTPException):
            if self._https:
                # The next invocation can probe again. This POST may have reached Telegram.
                self._https.invalidate()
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
