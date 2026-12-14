"""Pre-migration cloud runtime for archive compatibility tests only. Not packaged."""
import time
from base64 import b64decode
from contextlib import ExitStack
import logging
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from billing import Billing
from chat import Chat
from cloud_state import (MAX_ARCHIVE, StateUnavailable, restore_pair, retry_state_change, snapshot_pair,
                         state_time_remaining)
from ops import DATABASES, invalidate_telegram_actions, verify_databases
from pilot import Config, bind_accounts, bind_transport, verify_existing_pair
from telegram_bot import TelegramBot
from telegram_timing import measure, telegram_request
from telegram_transport import TelegramAPIError, TelegramNotSent

EFFECT_TIMEOUT = 38
# Leave the final 10 seconds of the 60-second invocation for the checkpoint and lease release.
TELEGRAM_IO_TIMEOUT = 50
CHECKPOINT_TIMEOUT = 55
RELEASE_TIMEOUT = 59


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
