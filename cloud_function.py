"""Private Cloud Functions entry point for Telegram updates and scheduled reads."""
import time

_IMPORT_STARTED = time.monotonic()

from base64 import b64decode
from contextlib import ExitStack
from itertools import count
import json
import logging
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from billing import Billing
from chat import Chat
from cloud_state import (MAX_ARCHIVE, StateUnavailable, restore_pair, retry_state_change, snapshot_pair,
                         state_time_remaining, ydb_state)
from lifepay import LifePay
from ops import DATABASES, invalidate_telegram_actions, verify_databases
from pilot import Config, bind_accounts, bind_transport, verify_existing_pair
from telegram_bot import TelegramBot, private_event, update_number
from telegram_timing import TelegramTiming, measure, telegram_request
from telegram_transport import TelegramAPI, TelegramAPIError, TelegramNotSent

_MODULE_LOAD_MS = (time.monotonic() - _IMPORT_STARTED) * 1000
_INVOCATIONS = count()
TIMER = "yandex.cloud.events.serverless.triggers.TimerMessage"
EFFECT_TIMEOUT = 38
# Leave the final 10 seconds of the 60-second invocation for the checkpoint and lease release.
TELEGRAM_IO_TIMEOUT = 50
CHECKPOINT_TIMEOUT = 55
RELEASE_TIMEOUT = 59


def classify(event):
    if not isinstance(event, dict):
        raise ValueError("Некорректное событие")
    operation = event.get("operation")
    if operation in ("initialize", "health") and event.keys() <= (
            {"operation", "expected_version", "snapshot"} if operation == "initialize"
            else {"operation", "expected_version"}):
        return operation
    messages = event.get("messages")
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
    initialize = operation == "initialize"
    importing = initialize and "snapshot" in event
    if deadline is None:
        deadline = time.monotonic() + EFFECT_TIMEOUT

    def check_deadline():
        if time.monotonic() >= deadline:
            raise StateUnavailable("Истекло время подготовки внешнего запроса")

    if operation == "telegram":
        check_deadline()
    with TemporaryDirectory(prefix="zvenfit-function-") as temporary, ExitStack() as after_lease:
        directory = Path(temporary)
        config = Config.parse({**settings, "data_dir": str(directory)}, directory)
        checking_approval = operation == "health" and config.approved_issue is not None
        if checking_approval and config.approved_issue.is_expired(clock()):
            raise ValueError("Срок согласованной выдачи истёк")
        if initialize and (not config.issuance_paused or config.approved_issue is not None):
            raise ValueError("Инициализация требует паузы выдачи и отсутствия одноразового разрешения")
        telegram_operation = operation == "telegram"
        checkpoint_deadline = deadline + CHECKPOINT_TIMEOUT - EFFECT_TIMEOUT
        release_deadline = deadline + RELEASE_TIMEOUT - EFFECT_TIMEOUT
        acquire_deadline = deadline if operation in ("telegram", "timer") else checkpoint_deadline
        if initialize:
            state.create_schema(deadline=acquire_deadline)
        with state.lease(initialize=initialize, retry_busy=telegram_operation,
                         acquire_deadline=acquire_deadline, release_deadline=release_deadline) as (holder, data):
            needs_seed = initialize and not data
            if importing:
                if data:
                    raise StateUnavailable("Существующее состояние YDB уже инициализировано")
                encoded = event["snapshot"]
                if not isinstance(encoded, str) or len(encoded) > 4 * ((MAX_ARCHIVE + 2) // 3):
                    raise ValueError("Некорректный размер снимка для импорта")
                data = b64decode(encoded, validate=True)
                if not data:
                    raise ValueError("Снимок для импорта пуст")
                restore_pair(directory, data)
                verify_databases(directory, "pilot")
            elif data:
                with measure("restore"):
                    restore_pair(directory, data)

            bills, telegram = (directory / name for name in DATABASES)
            if data:
                verify_existing_pair(bills, telegram, "pilot", config.staff.trainer, login, api.bot_id)
            elif not initialize:
                raise StateUnavailable("Рабочее состояние YDB не инициализировано")

            def checkpoint(*, save_deadline=checkpoint_deadline):
                state_time_remaining(save_deadline)
                with measure("snapshot_checkpoint"):
                    snapshot = snapshot_pair(directory)
                with measure("ydb_checkpoint"):
                    retry_state_change(lambda limit: state.save(holder, snapshot, deadline=limit),
                                       save_deadline, retryable=state.retryable)

            def before_effect():
                checkpoint(save_deadline=deadline)
                check_deadline()

            def before_telegram_effect():
                check_deadline()
                with measure("snapshot_before_reply"):
                    snapshot = snapshot_pair(directory)
                with measure("ydb_before_reply"):
                    state.save(holder, snapshot, deadline=deadline)
                check_deadline()

            billing = Billing(bills, config.ttl, clock=clock, provider=provider, staff=config.staff,
                              transaction_history=config.transaction_history, issuance_paused=config.issuance_paused,
                              approved_issue=config.approved_issue, before_create=before_effect, invoice=config.invoice)
            if checking_approval:
                if billing.approved_issue is None:
                    raise ValueError("Условия согласованного счёта расходятся с сохранёнными")
                if not billing.issuer_status(billing.approved_issue.issuer_id):
                    raise ValueError("Для согласованного счёта у сотрудника нет права выдачи")
            if not data:
                instance = bind_accounts(bills, login, api.bot_id)
                bind_transport(telegram, instance)
            if importing:
                invalidate_telegram_actions(telegram)
            bot = TelegramBot(Chat(billing), CheckpointedTelegram(api, before_telegram_effect), telegram, clock=clock)
            provider_answered = None
            if operation == "telegram":
                check_deadline()
                telegram_deadline = deadline + TELEGRAM_IO_TIMEOUT - EFFECT_TIMEOUT

                def defer_report_ack(ack):
                    def answer():
                        if time.monotonic() >= telegram_deadline:
                            return
                        try:
                            bot.answer_callback(ack)
                        except Exception as error:
                            # An optional acknowledgement must preserve the outcome of the report.
                            logging.warning("Сбой подтверждения нажатия в Telegram (%s)", type(error).__name__)

                    # Run after the lease exits, including when processing raises.
                    after_lease.callback(answer)

                try:
                    bot.process_update(event, defer_report_ack=defer_report_ack)
                except TelegramAPIError:
                    # Preserve the bot's decision about retrying this reply before releasing the lease.
                    checkpoint()
                    raise
                checkpoint()
            elif operation == "timer":
                provider_answered = billing.sync(stop_requested=lambda: time.monotonic() >= deadline)
            if needs_seed or operation == "timer" or (checking_approval and billing.approval_added):
                checkpoint()
    if provider_answered is False:
        raise StateUnavailable("LIFE PAY не вернул корректных статусов")
    if checking_approval and config.approved_issue.is_expired(clock()):
        raise ValueError("Срок согласованной выдачи истёк")
    return {"ok": True, "operation": operation, "release": os.environ.get("ZVENFIT_RELEASE_SHA", "local")}


class CheckpointedTelegram:
    def __init__(self, api, before_effect):
        self.api, self.bot_id = api, api.bot_id
        self.before_effect = before_effect

    def call(self, method, params):
        if method in ("sendMessage", "editMessageText"):
            try:
                self.before_effect()
            except Exception as error:
                # The checkpoint response can be lost after YDB committed the claim.
                raise TelegramNotSent() from error
        with telegram_request(method):
            return self.api.call(method, params)


def handler(event, context):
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
        if operation in ("health", "initialize"):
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
            # Route probes should not keep the YDB lease occupied.
            with measure("route"):
                api.prepare_route()
        deadline = started + EFFECT_TIMEOUT
        result = run(event, operation, state, settings, api, provider, login=login, deadline=deadline)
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
