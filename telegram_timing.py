"""One per-invocation timing record. Never collect Telegram payloads or exceptions."""
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
import json
import re
import time


_active = ContextVar("telegram_timing", default=None)
_METHODS = {"editMessageText": "edit", "sendMessage": "send", "sendPhoto": "photo", "answerCallbackQuery": "ack"}


class TelegramTiming:
    def __init__(self, started, action, first, module_load_ms, context):
        self.started = started
        self.fields = {"event": "telegram_timing", "action": action, "first_invocation": first, "ok": False}
        # Match the platform REPORT line, never a Telegram update or chat ID.
        request_id = getattr(context, "request_id", None)
        if isinstance(request_id, str) and re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", request_id):
            self.fields["request_id"] = request_id
        if first:
            self.fields["module_load_ms"] = module_load_ms
        self.method = None
        self.token = _active.set(self)

    def finish(self):
        _active.reset(self.token)
        try:
            self.fields["total_ms"] = (time.monotonic() - self.started) * 1000
            if "report_ms" in self.fields:
                self.fields["action"] = "report"
            record = {k: round(v, 2) if isinstance(v, float) else v for k, v in self.fields.items()}
            print(json.dumps(record, separators=(",", ":")), flush=True)
        except Exception:
            # A broken log stream must never turn a processed update into a retry.
            pass


@contextmanager
def measure(stage, fields=None):
    if fields is None:
        timing = _active.get()
        if timing is None:
            yield
            return
        fields = timing.fields
    started = time.monotonic()
    try:
        yield
    except Exception:
        fields[stage + "_failed"] = True
        raise
    finally:
        key = stage + "_ms"
        fields[key] = fields.get(key, 0) + (time.monotonic() - started) * 1000


@contextmanager
def telegram_request(method):
    timing = _active.get()
    if timing is None:
        yield
        return
    timing.method = _METHODS.get(method, "other")
    try:
        with measure(timing.method):
            yield
        if timing.method in ("edit", "send"):
            timing.fields["reply_ms"] = (time.monotonic() - timing.started) * 1000
    finally:
        timing.method = None


def note_probe(fallback, seconds):
    timing = _active.get()
    if timing is not None:
        timing.fields["probe_fallback_ms" if fallback else "probe_primary_ms"] = seconds * 1000


def connection_time():
    timing = _active.get()
    if timing is None or timing.method is None:
        return nullcontext()  # Route probes run outside a Bot API request.
    return measure(timing.method + "_connect")


def note_connection_attempt(metrics=None):
    # Only the caller merges completed attempts. Late workers keep their own fields.
    timing = _active.get()
    if timing is None or timing.method is None:
        return
    prefix = timing.method + "_connect_"
    fields = timing.fields
    fields[prefix + "attempts"] = fields.get(prefix + "attempts", 0) + 1
    for key, value in (metrics or {}).items():
        fields[prefix + key] = True if key.endswith("_failed") else fields.get(prefix + key, 0) + value


def note_acquire_retry(*, busy):
    timing = _active.get()
    if timing is not None:
        fields = timing.fields
        fields["ydb_acquire_retries"] = fields.get("ydb_acquire_retries", 0) + 1
        if busy:
            fields["busy_retries"] = fields.get("busy_retries", 0) + 1
