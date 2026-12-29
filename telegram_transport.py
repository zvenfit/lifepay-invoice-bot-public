"""HTTPS transport for the Telegram Bot API. Constructing a client is offline."""
from concurrent.futures import FIRST_COMPLETED, Future, TimeoutError as ResolverTimeout, wait
from contextlib import closing, contextmanager
from functools import lru_cache
from io import BufferedReader, RawIOBase
import json
import re
import secrets
import socket
import time
from http.client import HTTPConnection, HTTPException, HTTPResponse, HTTPSConnection, IncompleteRead
from ipaddress import IPv4Address, ip_address
from queue import Empty, Queue
from threading import BoundedSemaphore, Thread
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, HTTPSHandler, Request, build_opener, getproxies, proxy_bypass

from telegram_timing import connection_time, measure, note_connection_attempt, note_probe


API_HOST = "api.telegram.org"
FALLBACK_CONNECT_TIMEOUT = 3
ROUTE_PROBE_TIMEOUT = 2
PRIMARY_HEAD_START = 0.05
CONNECT_HEAD_START = 0.15
ROUTE_CACHE_TTL = 300
MAX_ERROR_BODY = 16384
# A timed-out libc lookup can keep running. Limit those workers and leave numeric routes available.
DNS_SLOTS = BoundedSemaphore(2)
# Allow a fresh pair of probes while previous slow HEAD requests finish.
PROBE_SLOTS = BoundedSemaphore(4)
# Slow handshakes may outlive their request. Leave room for another full set of routes.
CONNECT_SLOTS = BoundedSemaphore(6)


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


class TelegramDeadlineExceeded(TimeoutError):
    """The invocation ran out of time before a full socket timeout."""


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
        address = self.first_available(deadline)
        if address is None:
            self.invalidate(choice)
            return None
        choice = (time.monotonic() + ROUTE_CACHE_TTL, address)
        self.choice = choice
        return choice

    def first_available(self, deadline):
        # Workers only probe HEAD /. Only the caller chooses a peer or sends a Bot API request.
        results = Queue()
        slots = PROBE_SLOTS

        def run(fallback):
            started = time.monotonic()
            address = None
            try:
                address = self.probe(fallback, deadline)
            except (OSError, HTTPException, TelegramNotSent):
                pass
            finally:
                slots.release()
                results.put((fallback, address, time.monotonic() - started))

        pending = 0
        for fallback, budget in ((False, PRIMARY_HEAD_START), (True, ROUTE_PROBE_TIMEOUT)):
            started = time.monotonic()
            if deadline is not None and started >= deadline:
                break
            until = started + budget
            if deadline is not None:
                until = min(until, deadline)
            if slots.acquire(blocking=False):
                try:
                    Thread(target=run, args=(fallback,), daemon=True).start()
                    pending += 1
                except RuntimeError:
                    slots.release()
            while pending:
                try:
                    used_fallback, address, duration = results.get(timeout=max(0, until - time.monotonic()))
                except Empty:
                    break
                pending -= 1
                note_probe(used_fallback, duration)
                if address is not None and (deadline is None or time.monotonic() < deadline):
                    return address
        return None

    def probe(self, fallback, deadline):
        if deadline is not None:
            deadline = min(deadline, time.monotonic() + ROUTE_PROBE_TIMEOUT)
        with closing(TelegramHTTPSConnection(API_HOST, routes=None, deadline=deadline,
                                             timeout=ROUTE_PROBE_TIMEOUT)) as connection:
            connection.connect_to(self.fallback_ipv4 if fallback else None, probe=True)
            address = connection.sock.getpeername()[0]
            connection.request("HEAD", "/")
            with connection.getresponse() as response:
                return address if response.status < 500 else None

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
        raise TelegramDeadlineExceeded("Истекло время обращения к Telegram")
    return min(timeout, remaining)


@contextmanager
def operation_timeout(timeout, deadline):
    allowed = remaining_timeout(timeout, deadline)
    try:
        yield allowed
    except (TimeoutError, socket.timeout) as error:
        # A full socket timeout can reach Python just after the invocation deadline.
        if deadline is not None and allowed < timeout and time.monotonic() >= deadline:
            raise TelegramDeadlineExceeded("Истекло время обращения к Telegram") from error
        raise


def resolve_before(address, timeout, deadline):
    remaining_timeout(timeout, deadline)
    try:
        ip_address(address[0])
    except ValueError:
        pass
    else:
        return socket.getaddrinfo(*address, type=socket.SOCK_STREAM, flags=socket.AI_NUMERICHOST)

    slots = DNS_SLOTS
    if not slots.acquire(blocking=False):
        raise TimeoutError("Резолвер Telegram занят")
    result = Future()

    def resolve():
        try:
            result.set_result(socket.getaddrinfo(*address, type=socket.SOCK_STREAM))
        except Exception as error:
            result.set_exception(error)
        finally:
            slots.release()

    try:
        Thread(target=resolve, daemon=True).start()
    except RuntimeError as error:
        slots.release()
        raise OSError("Не удалось запустить резолвер Telegram") from error
    try:
        return result.result(timeout=remaining_timeout(timeout, deadline))
    except ResolverTimeout as error:
        raise TimeoutError("Истекло время разрешения адреса Telegram") from error


def connect_before(address, timeout, source_address, deadline, *, probe=False):
    if deadline is None:
        return socket.create_connection(address, timeout, source_address)
    error = OSError("Не найден адрес Telegram")
    peers = resolve_before(address, timeout, deadline)
    for index, (family, socktype, proto, _, peer) in enumerate(peers):
        sock = None
        try:
            with operation_timeout(timeout, deadline) as allowed:
                # One stalled IP must leave time for the other DNS answers during HEAD.
                if probe:
                    allowed /= len(peers) - index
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


class DeadlineReader(RawIOBase):
    def __init__(self, sock, timeout, deadline):
        super().__init__()
        self.sock, self.timeout, self.deadline = sock, timeout, deadline
        self.raw = None
        self.raw = sock.makefile("rb", buffering=0)

    def makefile(self, mode):
        # HTTPResponse buffers both its status/headers and body over this reader.
        return BufferedReader(self)

    def readable(self):
        return True

    def readinto(self, buffer):
        with operation_timeout(self.timeout, self.deadline) as allowed:
            self.sock.settimeout(allowed)
            count = self.raw.readinto(buffer)
        remaining_timeout(self.timeout, self.deadline)
        return count

    def close(self):
        try:
            if self.raw is not None:
                self.raw.close()
        finally:
            super().close()


class TelegramHTTPSConnection(HTTPSConnection):
    def __init__(self, host, *, routes, deadline, **kwargs):
        super().__init__(host, **kwargs)
        self.routes = routes
        self.deadline = deadline
        self._tls_ready = False
        self._request_started = False
        self.metrics = {}
        if deadline is not None:
            self.response_class = self.response_with_deadline

    def connect(self):
        with connection_time():
            return self._connect()

    def _connect(self):
        if not self.routes or self._tunnel_host:
            try:
                with measure("primary", self.metrics):
                    self.connect_to()
            finally:
                note_connection_attempt(self.metrics)
            return

        preferred = self.routes.peer
        fallback = self.routes.cache.fallback_ipv4
        routes = [("primary", None)]
        if preferred is not None:
            routes.insert(0, ("selected", preferred))
        if preferred != fallback:
            routes.append(("fallback", fallback))

        # Workers only establish TLS on separate connections. Only this object has
        # the HTTP request, and only the calling thread adopts a single socket.
        pending = {}
        error = OSError("Не удалось подключиться к Telegram")
        try:
            while routes or pending:
                if routes:
                    remaining_timeout(self.timeout, self.deadline)
                    stage, peer = routes[0]
                    candidate = TelegramHTTPSConnection(self.host, port=self.port, routes=None,
                                                        timeout=self.timeout, deadline=self.deadline,
                                                        source_address=self.source_address, context=self._context)
                    future = candidate.start_connect(stage, peer, required=not pending)
                    if future is not None:
                        routes.pop(0)
                        pending[future] = (stage, candidate)
                timeout = CONNECT_HEAD_START if routes else None
                if self.deadline is not None:
                    left = max(0, self.deadline - time.monotonic())
                    timeout = min(timeout, left) if routes else left
                done, _ = wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
                if not done:
                    if routes:
                        continue
                    raise TelegramDeadlineExceeded("Истекло время обращения к Telegram")
                future = next(iter(done))
                stage, candidate = pending.pop(future)
                note_connection_attempt(candidate.metrics)
                try:
                    future.result()
                except TelegramDeadlineExceeded:
                    raise
                except OSError as exc:
                    if stage == "selected":
                        self.routes.invalidate()
                    error = exc
                    continue
                self.sock, candidate.sock = candidate.sock, None
                self._tls_ready = True
                if stage != "selected":
                    self.routes.invalidate()
                    self.routes.peer = self.sock.getpeername()[0]
                return
            raise error
        finally:
            for future, (_, candidate) in pending.items():
                note_connection_attempt()
                future.add_done_callback(lambda _, conn=candidate: conn.close())

    def start_connect(self, stage, peer, *, required):
        slots = CONNECT_SLOTS
        future = Future()

        def run():
            try:
                with measure(stage, self.metrics):
                    self.connect_to(peer)
            except Exception as error:
                future.set_exception(error)
            else:
                future.set_result(None)

        def worker():
            try:
                run()
            finally:
                slots.release()

        if slots.acquire(blocking=False):
            try:
                Thread(target=worker, daemon=True).start()
                return future
            except RuntimeError:
                slots.release()
        if required:
            run()
            return future
        return None

    def connect_to(self, peer=None, *, probe=False):
        # This calls only TCP and TLS, before http.client writes any HTTP bytes.
        # Keep the original host for SNI and certificate verification.
        def open_socket(address, timeout, source_address):
            if peer is not None:
                address = (peer, address[1])
                timeout = min(timeout, FALLBACK_CONNECT_TIMEOUT)
            return connect_before(address, timeout, source_address, self.deadline, probe=probe)

        self._create_connection = open_socket
        try:
            HTTPConnection.connect(self)
            with operation_timeout(self.timeout, self.deadline) as allowed:
                if self.deadline is not None or (peer is not None and self.timeout > FALLBACK_CONNECT_TIMEOUT):
                    self.sock.settimeout(allowed)
                with measure("tls", self.metrics):
                    self.sock = self._context.wrap_socket(self.sock, server_hostname=self._tunnel_host or self.host)
            self._tls_ready = True
        except (OSError, HTTPException, TelegramNotSent):
            sock, self.sock = self.sock, None
            if sock is not None:
                sock.close()
            raise

    def send(self, data):
        if self.deadline is None:
            return super().send(data)
        try:
            if self.sock is None and not self._request_started:
                self.connect()
            with operation_timeout(self.timeout, self.deadline) as allowed:
                self.sock.settimeout(allowed)
                # A proxy can write CONNECT during connect(), before the Bot API request.
                if self._tls_ready:
                    self._request_started = True
                super().send(data)
        except (OSError, HTTPException):
            if not self._request_started:
                raise TelegramNotSent() from None
            raise

    def response_with_deadline(self, sock, *args, **kwargs):
        return HTTPResponse(DeadlineReader(sock, self.timeout, self.deadline), *args, **kwargs)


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


def photo_upload(params):
    boundary = secrets.token_hex(24)
    parts = [
        f'--{boundary}\r\nContent-Disposition: form-data; name="chat_id"\r\n\r\n{params["chat_id"]}\r\n',
        f'--{boundary}\r\nContent-Disposition: form-data; name="caption"\r\n\r\n{params["caption"]}\r\n',
        f'--{boundary}\r\nContent-Disposition: form-data; name="photo"; filename="sbp.png"\r\n'
        'Content-Type: image/png\r\n\r\n',
    ]
    body = "".join(parts).encode() + params["photo"] + f"\r\n--{boundary}--\r\n".encode()
    return body, f"multipart/form-data; boundary={boundary}"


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

    def _invalidate_on_failure(self, error):
        # urllib wraps failures during the request, while reads may raise directly.
        cause = error.reason if isinstance(error, URLError) else error
        if self._https and not isinstance(cause, TelegramDeadlineExceeded):
            self._https.invalidate()

    def call(self, method, params):
        if method == "sendPhoto":
            body, content_type = photo_upload(params)
        elif method in ("getUpdates", "sendMessage", "editMessageText", "answerCallbackQuery"):
            body, content_type = json.dumps(params).encode(), "application/json"
        else:
            raise ValueError("Неизвестный метод Telegram Bot API")
        request = Request(self._base + "/" + method, data=body,
                          headers={"Content-Type": content_type}, method="POST")
        timeout = params["timeout"] + 10 if method == "getUpdates" else 10
        code = 502
        try:
            with self._opener.open(request, timeout=timeout) as reply:
                raw = reply.read(2**20)
        except HTTPError as error:
            code = error.code
            if self._https and 500 <= code < 600:
                self._https.invalidate()
            # A bare 400 may mean "message is not modified". Only a decoded
            # Telegram rejection can justify sending a new message instead.
            if method == "editMessageText" and code == 400:
                code = None
            try:
                with error:
                    raw = error.read(MAX_ERROR_BODY + 1)
                    if len(raw) > MAX_ERROR_BODY:
                        raise TelegramAPIError(code) from None
                    # A bounded HTTPResponse.read can return early on EOF.
                    if getattr(error.fp, "length", None):
                        raise IncompleteRead(raw)
            except (OSError, HTTPException) as failure:
                self._invalidate_on_failure(failure)
                raise TelegramAPIError(code) from None
        except (OSError, URLError, HTTPException) as error:
            self._invalidate_on_failure(error)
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
        if method == "editMessageText" and code == 400 and (
                payload.get("ok") is not False or not isinstance(description, str) or not description.strip()):
            raise TelegramAPIError(None)
        raise TelegramAPIError(code if type(code) is int else 502,
                               retry if type(retry) is int and retry > 0 else None,
                               not_modified=code == 400 and isinstance(description, str)
                               and "message is not modified" in description.lower())
