"""Private Cloud Functions entry point for Telegram updates and scheduled reads."""
import time

_IMPORT_STARTED = time.monotonic()

from itertools import count
import json
import logging
import os
import re

from cloud_state import ydb_state
from invoice_runtime import run_event
from invoice_store import Rows
from lifepay import LifePay
from telegram_bot import private_event, update_number
from telegram_timing import TelegramTiming, measure
from telegram_transport import TelegramAPI

_MODULE_LOAD_MS = (time.monotonic() - _IMPORT_STARTED) * 1000
_INVOCATIONS = count()
TIMER = "yandex.cloud.events.serverless.triggers.TimerMessage"
EFFECT_TIMEOUT = 38
# Reserve time to persist the delivery result.
TELEGRAM_IO_TIMEOUT = 50


def classify(event):
    if not isinstance(event, dict):
        raise ValueError("Некорректное событие")
    operation = event.get("operation")
    if "operation" in event:
        allowed = {"initialize": {"snapshot"}, "prepare": set(), "health": set(), "migrate": set(),
                   "rollback": {"generation"}, "activate": {"generation", "previous"}}
        if operation not in allowed or event.keys() - {"operation", "expected_version"} - allowed[operation]:
            raise ValueError("Неизвестная операция")
        return operation
    messages = event.get("messages")
    if "messages" in event and update_number(event) is not None:
        raise ValueError("Смешанное событие")
    if (isinstance(messages, list) and len(messages) == 1 and isinstance(messages[0], dict)
            and isinstance(messages[0].get("event_metadata"), dict)
            and messages[0]["event_metadata"].get("event_type") == TIMER):
        return "timer"
    if update_number(event) is not None:
        return "telegram" if private_event(event) else "ignore"
    raise ValueError("Неизвестный тип события")


def run(event, operation, state, settings, api, provider, *, login, clock=time.time, deadline=None):
    if operation == "ignore":
        return {"ok": True}
    release = os.environ.get("ZVENFIT_RELEASE_REF", "")
    if not re.fullmatch(r"[a-f0-9]{32}", release) or operation != classify(event):
        raise ValueError("Некорректная версия или событие")
    return run_event(event, Rows(state), settings, api, provider, login, release, clock=clock, deadline=deadline)


def handler(event, context):
    return _handle(event, context, run)


def _handle(event, context, execute):
    timing = None
    try:
        started = time.monotonic()
        first = next(_INVOCATIONS) == 0
        operation = classify(event)
        if operation == "ignore":
            return {"ok": True}
        if operation == "telegram":
            action = "callback" if event.get("callback_query") else "message"
            if action == "message" and event["message"].get("text") == "/start":
                action = "start"
            timing = TelegramTiming(started, action, first, _MODULE_LOAD_MS, context)
        version = None
        if operation not in ("telegram", "timer"):
            version = getattr(context, "function_version", None)
            if not isinstance(version, str) or not version or event.get("expected_version") != version:
                raise ValueError("Вызов направлен не в согласованную версию функции")
        settings = json.loads(os.environ["ZVENFIT_CLOUD_CONFIG"])
        if not isinstance(settings, dict) or "data_dir" in settings:
            raise ValueError("Некорректная настройка облачного запуска")
        if settings.get("invoice") is None:
            raise ValueError("Для рабочих счетов укажите прайс и назначение платежа в настройке invoice")
        mode = os.environ.get("ZVENFIT_ISSUANCE_MODE", "paused")
        if mode == "paused":
            settings["issuance_paused"] = True
            settings["approved_issue"] = None
        elif mode == "one-time":
            approval = settings.get("approved_issue")
            if (settings.get("issuance_paused") is not True or not isinstance(approval, dict)
                    or not approval.get("expires_at")):
                raise ValueError("Одноразовой выдаче нужны общая пауза и согласование со сроком")
        elif (mode != "open" or settings.get("issuance_paused") is not False
              or settings.get("approved_issue") is not None):
            raise ValueError("Рабочей выдаче нужно явное снятие паузы в конфигурации")
        fallback_ipv4 = os.environ.get("ZVENFIT_TELEGRAM_API_FALLBACK_IPV4")
        transport_deadline = started + TELEGRAM_IO_TIMEOUT if operation == "telegram" else None
        api = TelegramAPI(os.environ["ZVENFIT_TELEGRAM_BOT_TOKEN"], fallback_ipv4=fallback_ipv4,
                          deadline=transport_deadline)
        login = os.environ["ZVENFIT_LIFEPAY_LOGIN"].strip()
        provider = LifePay(login, os.environ["ZVENFIT_LIFEPAY_API_KEY"].strip())
        with measure("ydb_init"):
            state = ydb_state()
        if operation == "telegram" and fallback_ipv4:
            with measure("route"):
                api.prepare_route()
        deadline = started + EFFECT_TIMEOUT
        result = execute(event, operation, state, settings, api, provider, login=login, deadline=deadline)
        if version is not None:
            result.update(issuance_mode=mode, release_ref=os.environ.get("ZVENFIT_RELEASE_REF"),
                          function_version=version)
        if timing is not None:
            timing.fields["ok"] = True
        return result
    except Exception as error:
        # SDK and malformed events can contain credentials or user data.
        logging.error("Сбой облачного вызова. Категория: %s", type(error).__name__)
        raise RuntimeError("Облачный вызов не завершён") from None
    finally:
        if timing is not None:
            timing.finish()
