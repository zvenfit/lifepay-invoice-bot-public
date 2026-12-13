"""Durable, fenced checkpoints for the two SQLite databases in Cloud Functions."""
from concurrent.futures import FIRST_COMPLETED, Future, TimeoutError as FutureTimeout, wait
from contextlib import ExitStack, closing, contextmanager, nullcontext
from functools import lru_cache
from io import BytesIO
from pathlib import Path
import os
import sqlite3
from tempfile import TemporaryDirectory
from threading import Lock, Thread
import time
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

from ops import DATABASES
from telegram_timing import measure, note_acquire_retry

# The hosted version times out after 60 seconds. Leave time for clock skew
# and a terminated invocation before a lease can change hands.
LEASE_SECONDS = 120
BUSY_RETRY_DELAY = 1
MAX_ARCHIVE = 2 * 1024 * 1024
MAX_SQLITE = 32 * 1024 * 1024

SCHEMA = """
CREATE TABLE IF NOT EXISTS zvenfit_invoice_state (
    id Uint64 NOT NULL,
    holder Utf8 NOT NULL,
    leased_until Int64 NOT NULL,
    snapshot String NOT NULL,
    PRIMARY KEY (id)
);
"""
READ = "SELECT holder, leased_until, snapshot FROM zvenfit_invoice_state WHERE id = 1;"
READ_LEASE = "SELECT holder, leased_until FROM zvenfit_invoice_state WHERE id = 1;"
SET_LEASE = """
DECLARE $holder AS Utf8;
DECLARE $until AS Int64;
INSERT INTO zvenfit_invoice_state (id, holder, leased_until, snapshot)
    VALUES (1, $holder, $until, "");
"""
CHANGE_LEASE = """
DECLARE $holder AS Utf8;
DECLARE $until AS Int64;
UPDATE zvenfit_invoice_state SET holder = $holder, leased_until = $until WHERE id = 1;
"""
SAVE = """
DECLARE $snapshot AS String;
UPDATE zvenfit_invoice_state SET snapshot = $snapshot WHERE id = 1;
"""
RELEASE = """
DECLARE $holder AS Utf8;
UPDATE zvenfit_invoice_state SET holder = $holder, leased_until = 0 WHERE id = 1;
"""


class StateUnavailable(RuntimeError):
    pass


class StateBusy(StateUnavailable):
    pass


class StateLeaseLost(StateUnavailable):
    pass


def state_time_remaining(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise StateUnavailable("Истекло время записи состояния")
    return remaining


def retry_state_change(operation, deadline, *, retryable, acquiring=False):
    delay = 0.25
    while True:
        state_time_remaining(deadline)
        try:
            return operation(deadline)
        except Exception as error:
            if not retryable(error) or time.monotonic() + delay >= deadline:
                raise
            if acquiring:
                note_acquire_retry(busy=isinstance(error, StateBusy))
            with measure("ydb_acquire_retry") if acquiring else nullcontext():
                time.sleep(delay)
            delay = min(delay * 2, 1)


def retryable_ydb_error(sdk, error):
    if isinstance(error, StateUnavailable):
        return False
    if isinstance(error, (ConnectionError, TimeoutError)):
        return True
    issues = sdk.issues
    if not isinstance(error, issues.Error):
        return False
    # The SDK discards a busy session so the next attempt can use a fresh checkout.
    if isinstance(error, (issues.Timeout, issues.DeadlineExceed, issues.Cancelled, issues.SessionBusy)):
        return True
    settings = sdk.RetrySettings(idempotent=True)
    return sdk._errors.check_retriable_error(error, settings, 0).is_retriable


class YdbState:
    def __init__(self, pool, sdk, clock=time.time):
        self.pool, self.sdk, self.clock = pool, sdk, clock
        self.settings = sdk.BaseRequestSettings().with_timeout(5).with_operation_timeout(4)

    def create_schema(self, *, deadline=None):
        def create(limit):
            def execute(session):
                with session.execute(SCHEMA, settings=self.request_settings(limit)) as result:
                    list(result)
            self.pool.retry_operation_sync(execute, retry_settings=self.retries(deadline=limit))

        if deadline is None:
            create(None)
        else:
            retry_state_change(create, deadline, retryable=self.retryable)

    def retries(self, *, deadline=None):
        if deadline is None:
            return self.sdk.RetrySettings(max_retries=2, idempotent=True)
        return self.sdk.RetrySettings(max_retries=0, max_session_acquire_timeout=state_time_remaining(deadline))

    def retryable(self, error):
        return retryable_ydb_error(self.sdk, error)

    def request_settings(self, deadline):
        if deadline is None:
            return self.settings
        timeout = min(self.settings.timeout, state_time_remaining(deadline))
        return (self.sdk.BaseRequestSettings().with_timeout(timeout)
                .with_operation_timeout(min(self.settings.operation_timeout, timeout)))

    def change(self, callback, query=READ_LEASE, *, deadline=None):
        def operation(session):
            with session.transaction(self.sdk.QuerySerializableReadWrite()) as tx:
                with tx.execute(query, settings=self.request_settings(deadline)) as result:
                    rows = next(iter(result)).rows
                try:
                    return callback(tx, rows[0] if rows else None)
                except StateUnavailable:
                    settings = self.settings if deadline is None else self.sdk.BaseRequestSettings().with_timeout(0.1)
                    tx.rollback(settings=settings)
                    raise

        retries = self.retries(deadline=deadline)
        if query != READ or deadline is None:
            return self.pool.retry_operation_sync(operation, retry_settings=retries)

        # With a deadline the SDK runs at most one callback per checkout.
        # A timeout before the callback still counts as time waiting for a session.
        with ExitStack() as checkout:
            def timed_operation(session):
                checkout.close()
                with measure("ydb_acquire_tx"):
                    return operation(session)

            checkout.enter_context(measure("ydb_acquire_session"))
            return self.pool.retry_operation_sync(timed_operation, retry_settings=retries)

    def commit(self, tx, query, parameters=None, *, deadline=None):
        with tx.execute(query, parameters, commit_tx=True, settings=self.request_settings(deadline)) as result:
            list(result)

    def acquire(self, holder, *, initialize=False, deadline=None, note_possible_commit=None):
        def acquire_row(tx, row):
            now = int(self.clock())
            if row is not None and row.holder == holder and row.leased_until > now:
                tx.rollback(settings=self.request_settings(deadline))
                return row.snapshot  # The response to a committed acquisition was lost.
            if row is not None and row.leased_until > now:
                raise StateBusy("Состояние занято другой функцией")
            if not initialize and (row is None or not row.snapshot):
                raise StateUnavailable("Рабочее состояние YDB не инициализировано")
            parameters = {"$holder": holder, "$until": now + LEASE_SECONDS}
            try:
                self.commit(tx, SET_LEASE if row is None else CHANGE_LEASE, parameters, deadline=deadline)
            except Exception as error:
                if note_possible_commit is not None and self.retryable(error):
                    note_possible_commit()
                raise
            if note_possible_commit is not None:
                note_possible_commit()
            return row.snapshot if row is not None else b""
        return self.change(acquire_row, READ, deadline=deadline)

    def save(self, holder, snapshot, *, deadline=None):
        def save_row(tx, row):
            if row is None or row.holder != holder or row.leased_until <= self.clock():
                raise StateLeaseLost("Функция больше не владеет состоянием")
            self.commit(tx, SAVE, {"$snapshot": snapshot}, deadline=deadline)
        self.change(save_row, deadline=deadline)

    def release(self, holder, *, deadline=None):
        def release_row(tx, row):
            if row is not None and row.holder == holder:
                self.commit(tx, RELEASE, {"$holder": ""}, deadline=deadline)
            else:
                tx.rollback(settings=self.request_settings(deadline))
        self.change(release_row, deadline=deadline)

    @contextmanager
    def lease(self, *, initialize=False, retry_busy=False, acquire_deadline=None, release_deadline=None):
        holder = uuid4().hex
        may_hold_lease = False

        def note_possible_commit():
            nonlocal may_hold_lease
            may_hold_lease = True

        def acquire_snapshot():
            if acquire_deadline is None:
                try:
                    return self.acquire(holder, initialize=initialize)
                except StateBusy:
                    if not retry_busy:
                        raise
                    time.sleep(BUSY_RETRY_DELAY)
                    return self.acquire(holder, initialize=initialize)
            # The update has no effects yet. Wait for the previous holder within this invocation's budget.
            return retry_state_change(
                lambda deadline: self.acquire(holder, initialize=initialize, deadline=deadline,
                                              note_possible_commit=note_possible_commit),
                acquire_deadline, acquiring=True, retryable=lambda error: (
                    (retry_busy and isinstance(error, StateBusy)) or self.retryable(error)))

        def release_holder():
            if release_deadline is None:
                self.release(holder)
            else:
                retry_state_change(lambda deadline: self.release(holder, deadline=deadline),
                                   release_deadline, retryable=self.retryable)

        try:
            with measure("ydb_acquire"):
                snapshot = acquire_snapshot()
        except Exception:
            if may_hold_lease:
                with measure("ydb_release"):
                    release_holder()
            raise
        try:
            yield holder, snapshot
        finally:
            with measure("ydb_release"):
                release_holder()


def query_session_pool(sdk, driver):
    class DeadlineSession(sdk.QuerySession):
        def _attach(self):
            # YDB 3.37.0 applies the pool timeout to CreateSession only.
            remaining = self.attach_deadline - time.monotonic()
            if remaining <= 0:
                self._close_session(invalidate=True)
                raise sdk.issues.Timeout("Истекло время подключения сессии YDB")
            try:
                return super()._attach(first_resp_timeout=remaining)
            except FutureTimeout as error:
                raise sdk.issues.Timeout("Истекло время подключения сессии YDB") from error

    class DeadlineSessionPool(sdk.QuerySessionPool):
        def __init__(self, driver, *, size):
            super().__init__(driver, size=size)
            self.opening_limit = size
            self.opening = set()
            self.opening_lock = Lock()

        def _create_new_session(self, timeout):
            if timeout is None:
                return super()._create_new_session(timeout)
            deadline = time.monotonic() + timeout
            if timeout <= 0:
                raise sdk.issues.Timeout("Истекло время создания сессии YDB")

            def start_opening():
                with self.opening_lock:
                    if time.monotonic() >= deadline:
                        return None, set()
                    if len(self.opening) >= self.opening_limit:
                        return None, self.opening.copy()
                    opened = Future()
                    self.opening.add(opened)

                def open_session():
                    try:
                        try:
                            session = DeadlineSession(self._driver, settings=self._query_client_settings)
                            session.attach_deadline = deadline
                            self._metrics.attach(session)
                            with self._metrics.measure_create():
                                remaining = deadline - time.monotonic()
                                if remaining <= 0:
                                    raise sdk.issues.Timeout("Истекло время создания сессии YDB")
                                session.create(settings=sdk.BaseRequestSettings().with_timeout(remaining))
                        finally:
                            # Publish completion only after a replacement can take this slot.
                            with self.opening_lock:
                                self.opening.remove(opened)
                    except BaseException as error:
                        opened.set_exception(error)
                    else:
                        opened.set_result(session)

                try:
                    Thread(target=open_session, daemon=True).start()
                except RuntimeError as error:
                    with self.opening_lock:
                        self.opening.remove(opened)
                    opened.set_exception(error)
                    return None, set()
                return opened, set()

            def close_late_session(result):
                if result.exception() is None:
                    result.result()._close_session(invalidate=True)

            first, occupying_slots = start_opening()
            while first is None and occupying_slots:
                # Wait for capacity only. The previous checkout still owns its sessions.
                completed, _ = wait(occupying_slots, timeout=max(0, deadline - time.monotonic()),
                                    return_when=FIRST_COMPLETED)
                if not completed:
                    break
                first, occupying_slots = start_opening()
            if first is None:
                raise sdk.issues.Timeout("Нет доступной попытки подключения сессии YDB")
            attempts = {first}
            winner = None
            try:
                # If setup stalls, try a spare session without cutting off a healthy first connection.
                completed, _ = wait(attempts, timeout=max(0, deadline - time.monotonic()) / 2)
                if not completed:
                    spare, occupying_slots = start_opening()
                    if spare is not None:
                        attempts.add(spare)
                pending = attempts.copy()
                replace_at = None
                # Replace failed openings promptly, then back off on repeated failures.
                backoff = 0
                while pending:
                    wake_at = deadline if replace_at is None else min(deadline, replace_at)
                    completed, _ = wait(pending | occupying_slots, timeout=max(0, wake_at - time.monotonic()),
                                        return_when=FIRST_COMPLETED)
                    now = time.monotonic()
                    if now >= deadline:
                        raise sdk.issues.Timeout("Истекло время подключения сессии YDB")
                    if completed & occupying_slots:
                        occupying_slots.clear()
                        replace_at = now
                    completed &= pending
                    pending -= completed
                    for opened in completed:
                        error = opened.exception()
                        inactive = error is None
                        if inactive:
                            session = opened.result()
                            if session.is_active:
                                winner = opened
                                return session
                            error = sdk.issues.BadSession("Сессия YDB закрылась при подключении")
                        if pending and replace_at is None and (inactive or retryable_ydb_error(sdk, error)):
                            replace_at = now + backoff
                    if pending and replace_at is not None and now >= replace_at:
                        replacement, occupying_slots = start_opening()
                        backoff = min(max(0.25, backoff * 2), 1)
                        if replacement is not None:
                            attempts.add(replacement)
                            pending.add(replacement)
                        replace_at = now + backoff if replacement is None and not occupying_slots else None
                raise error
            finally:
                for opened in attempts:
                    if opened is not winner:
                        opened.add_done_callback(close_late_session)

    return DeadlineSessionPool(driver, size=2)


@lru_cache(maxsize=1)
def ydb_state():
    import ydb
    import ydb.iam

    driver = ydb.Driver(endpoint=os.environ["ZVENFIT_YDB_ENDPOINT"],
                        database=os.environ["ZVENFIT_YDB_DATABASE"],
                        credentials=ydb.iam.MetadataUrlCredentials())
    try:
        driver.wait(timeout=5, fail_fast=True)
    except Exception:
        driver.stop()
        raise
    return YdbState(query_session_pool(ydb, driver), ydb)


def snapshot_pair(directory):
    output = BytesIO()
    with TemporaryDirectory(prefix="invoice-snapshot-") as temporary, ZipFile(output, "w") as archive:
        for name in DATABASES:
            path = Path(temporary) / name
            uri = (directory / name).resolve().as_uri() + "?mode=rw"
            with closing(sqlite3.connect(uri, uri=True)) as source, closing(sqlite3.connect(path)) as copy:
                # A separate reader sees committed WAL frames even while the
                # Telegram dispatch holds its own uncommitted transaction.
                source.backup(copy)
                if copy.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                    raise StateUnavailable("Не удалось закрыть журнал SQLite")
            if path.stat().st_size > MAX_SQLITE:
                raise StateUnavailable("База превысила допустимый размер снимка")
            archive.writestr(ZipInfo(name), path.read_bytes(), compress_type=ZIP_DEFLATED)
    data = output.getvalue()
    if len(data) > MAX_ARCHIVE:
        raise StateUnavailable("Снимок превысил допустимый размер для YDB")
    return data


def restore_pair(directory, data):
    if len(data) > MAX_ARCHIVE:
        raise StateUnavailable("Снимок превысил допустимый размер для YDB")
    with ZipFile(BytesIO(data)) as archive:
        members = archive.infolist()
        if sorted(member.filename for member in members) != sorted(DATABASES):
            raise StateUnavailable("Снимок должен содержать обе базы")
        for member in members:
            if member.file_size > MAX_SQLITE:
                raise StateUnavailable("База превысила допустимый размер снимка")
            (directory / member.filename).write_bytes(archive.read(member))
