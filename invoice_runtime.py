"""Direct YDB runtime. Transactions return instructions, never call either external API."""
from copy import deepcopy
import logging
from hashlib import sha256
import os
from pathlib import Path
import secrets
import time

from billing import Billing, Denied
from employees import CONTROL, vacant, remember_start, upgrade_roster
from chat import Chat, CANCEL_LABEL, CANCEL_OFFER_LABEL, CONFIRM_LABEL, LIST_ORIGIN_KEYS, AccessRequired, access_request
from cloud_state import StateBusy, StateUnavailable, retry_state_change, state_time_remaining
from invoice_billing import RowBilling, sequence
from invoice_store import TABLES, key
from payment_qr import payment_photo
from pilot import Config, account_fingerprint
from telegram_bot import (TelegramBot, BUTTON_TTL, FORM_TTL, UPDATE_RETENTION, ONE_SHOT, BUTTON_ACTIONS, CONFIRM_ACTIONS,
                          PRICE_FORM_ACTIONS, STALE_BUTTON_HINT, CARD_BUTTONS, CARD_VERSION, price_buttons,
                          private_event, update_number)
from telegram_timing import telegram_request
from telegram_transport import TelegramAPIError, TelegramNotSent


def mode(config):
    return "one-time" if config.approved_issue else "paused" if config.issuance_paused else "open"


class Dialogue(TelegramBot):
    """Reuse the screens and input validation, store forms and buttons by chat and token."""
    def __init__(self, billing, api):
        self.chat, self.api, self.bot_id, self.clock = Chat(billing), api, api.bot_id, billing.clock

    def render(self, db, actor, message_id, result, now):
        payload = super().render(db, actor, message_id, result, now)
        payload["_grant"] = self.chat.b.staff.grant(actor)
        if (result.get("_gate") or [None])[0] == "staff_preview":
            # A later preview can supersede this confirmation without changing the role.
            payload["_prompt"] = self.get_form(db, actor)
        # Older releases replay the saved keyboard verbatim. Keep cancellation
        # controls private until this version has rechecked the current card.
        if result.get("cancel_offer") or result.get("cancel_target"):
            rows = payload["reply_markup"]["inline_keyboard"]
            for index, row in enumerate(rows):
                if row[0]["text"] in (CANCEL_OFFER_LABEL, CANCEL_LABEL):
                    field = "cancel_target" if row[0]["text"] == CANCEL_LABEL else "cancel_offer"
                    payload["_cancel_row"] = [index, rows.pop(index), field, result[field]]
                    break
        if result.get("trainer_home"):
            payload["_trainer_home"] = True
        if result.get("local_refresh"):
            payload["_local_refresh"] = True
        if result.get("order_list"):
            # The trainer's home screen also uses the "orders" permission.
            payload["_order_list"] = payload["_gate"][1]
        return payload

    def render_button(self, db, actor, option, now, digest):
        token = "z" + secrets.token_urlsafe(18)
        spec = self.button_spec(option, digest)
        if spec["action"] in ("cancel_bill", "staff_change"):
            self.save_form(db, actor, {"action": spec["action"], "id": token}, now)
        db.put("buttons", actor, token, {"spec": spec, "grant": self.chat.b.staff.grant(actor),
                                          "expires_at": now + BUTTON_TTL})
        return {"text": option["label"][:80], "callback_data": token}

    def clear_form(self, db, actor):
        db.delete("forms", actor, "")

    def get_form(self, db, actor):
        row = db.get("forms", actor)
        if row and row["expires_at"] > self.clock() and row.get("grant") == self.chat.b.staff.grant(actor):
            return row["form"]

    def save_form(self, db, actor, form, now):
        db.put("forms", actor, "", {"form": form, "grant": self.chat.b.staff.grant(actor),
                                      "expires_at": now + FORM_TTL})

    def current_prompt(self, db, actor, prompt):
        if isinstance(prompt, dict) and prompt.get("action") == "staff_change":
            return self.get_form(db, actor) == prompt
        return super().current_prompt(db, actor, prompt)

    def cancel_buttons(self, db, actor):
        for token, button in db.scan("buttons", actor):
            if button["spec"]["action"] in ("new", "approved_issue", "choices", *PRICE_FORM_ACTIONS, *CONFIRM_ACTIONS):
                db.delete("buttons", actor, token)


class Runtime:
    def __init__(self, store, config, api, provider, login, release, clock, deadline):
        self.store, self.config, self.api, self.provider = store, config, api, provider
        self.clock, self.deadline, self.release = clock, deadline, release
        self.finish_deadline = deadline + 17
        self.login = login
        self.binding = [account_fingerprint(login, api.bot_id), config.staff.owner]
        self.owner = secrets.token_hex(16)

    def check(self, db, *, live=True):
        control = db.get(*CONTROL)
        if not control or control["binding"] != self.binding or control["schema"] != 4:
            raise StateUnavailable("Не подтверждена привязка рабочей базы")
        if live and (control["active"] != self.release or control["mode"] != mode(self.config)):
            raise StateUnavailable("Версия не активна")
        if live and self.config.approved_issue:
            RowBilling(db, self.config, self.clock).check_approval()
        return control

    def transaction(self, fn, *, finishing=False):
        def apply(db):
            result = fn(db)
            if db.changes and CONTROL not in db.changes:
                control = db.get(*CONTROL)
                if control and control.get("rollback"):
                    db.put(*CONTROL, dict(control, rollback=False))
            return result
        return self.store.transact(apply, self.finish_deadline if finishing else self.deadline)

    def persist_result(self, fn):
        # Only idempotent writes after an external call. Never repeat the claim or the call.
        return retry_state_change(lambda _: self.transaction(fn, finishing=True),
                                  self.finish_deadline, retryable=self.store.retryable)

    def initial_control(self):
        return {"binding": self.binding, "schema": 4, "employees": vacant(), "active": self.release, "mode": "paused",
                "generation": secrets.token_hex(16)}

    def initialize(self, db):
        if db.get(*CONTROL):
            self.verify(db)
            return
        if db.read_legacy() is not None or not db.empty():
            raise StateUnavailable("Требуется перенос существующей базы")
        from invoice_migration import fence
        db.legacy = fence(b"")
        db.put(*CONTROL, self.initial_control())
        for name in ("order", "attempt"):
            db.put("control", "counter", name, 0)

    def verify(self, db):
        # Validate all table bindings before routing traffic. No scans or archive reads.
        db.prefetch(CONTROL,
                    key("control", "counter", "order"), key("control", "counter", "attempt"),
                    *(key(table, "health") for table in TABLES if table != "control"))
        control = db.get(*CONTROL)
        if control and control.get("schema") == 1:
            # Preview only. Conversion happens atomically with a paused activation.
            binding = control.get("binding")
            if (mode(self.config) != "paused" or not isinstance(binding, list) or len(binding) != 2
                    or binding[0] != self.binding[0] or type(binding[1]) is not int
                    or not 0 < binding[1] < 2**52 or binding[1] == self.config.staff.owner
                    or not db.get("access", "issuers", binding[1])):
                raise StateUnavailable("Для перехода проверьте привязку базы и выберите паузу")
            for name in ("order", "attempt"):
                RowBilling.read_counter(db, name)
            return control
        if control and control.get("schema") in (2, 3):
            if mode(self.config) != "paused" or control["binding"] != self.binding:
                raise StateUnavailable("Для перехода на списки сотрудников нужна пауза и прежний владелец")
        else:
            control = self.check(db, live=False)
        b = RowBilling(db, self.config, self.clock)
        b.counter("order")
        b.counter("attempt")
        approval = self.config.approved_issue
        if approval:
            if approval.is_expired(self.clock()) or not b.issuer_status(approval.issuer_id):
                raise StateUnavailable("Согласование недоступно")
            b.check_approval(bind=True)
        return control

    def activate(self, db, previous, generation):
        control = self.verify(db)
        if control["active"] == self.release:
            self.check(db)
            return
        if previous != control["active"] or generation != control["generation"]:
            raise StateUnavailable("Изменилась активная версия")
        if control["mode"] != "paused" and mode(self.config) != "paused":
            raise StateUnavailable("Сначала переведите выдачу на паузу")
        for _, flight in db.scan("control", "chat"):
            if flight["until"] > self.clock():
                raise StateBusy("Дождитесь завершения обработки чатов")
        if control["schema"] == 1:
            control = dict(self.initial_control(), legacy_trainer=control["binding"][1])
        elif control["schema"] in (2, 3):
            control = dict(control, schema=4, employees=upgrade_roster(control["employees"], control["schema"]))
        db.put(*CONTROL, dict(control, active=self.release, mode=mode(self.config),
                              generation=secrets.token_hex(16), rollback=False))

    is_demo = False

    def poll(self, effect, *, retry_save=False):
        state_time_remaining(self.deadline)
        read = Billing.observe if effect["kind"] == "status" else Billing.history_page
        result = read(self, effect["row"])
        self.save_poll(effect, result, retry=retry_save)
        return result[-1] if effect["kind"] == "status" else None

    def save_poll(self, effect, result, *, retry):
        def complete(db):
            self.check(db)
            b = RowBilling(db, self.config, self.clock)
            b.finish_poll(effect, result, self.config.transaction_history)
        if retry:
            self.persist_result(complete)
        else:
            self.transaction(complete, finishing=True)

    def timer(self):
        answers = []
        for kind, count in (("status", 100), ("history", 1)):
            if (kind == "history" and not self.config.transaction_history) or time.monotonic() >= self.deadline:
                break
            def due(db):
                self.check(db)
                high = sequence(int(self.clock() * 1000000) + 1)
                return db.scan("schedule", kind, high=high, limit=count)
            for _, (oid, aid) in self.transaction(due):
                if time.monotonic() >= self.deadline:
                    break
                def claim(db):
                    self.check(db)
                    return RowBilling(db, self.config, self.clock).claim_poll(kind, oid, aid)
                effect = self.transaction(claim)
                if effect:
                    answered = self.poll(effect)
                    if answered is not None:
                        answers.append(answered)
        if answers and not any(answers):
            raise StateUnavailable("LIFE PAY не вернул корректных статусов")

    def cancel_bill(self, effect, actor):
        state_time_remaining(self.deadline)
        result = Billing.observe(self, effect["row"])
        check = dict(effect, kind="status")
        if result[0] != "waiting":
            self.save_poll(check, result, retry=True)
            return

        def claim(db):
            self.check(db)
            b = RowBilling(db, self.config, self.clock)
            return b.claim_cancel(actor, check, result, self.config.transaction_history)
        if not self.transaction(claim):
            return
        state_time_remaining(self.deadline)
        if self.clock() < check["row"]["expires"]:
            try:
                self.provider.cancel(check["row"]["number"])
            except (ValueError, OSError):
                pass  # The response may be lost. Only a fresh status can resolve the attempt.
        self.poll(check, retry_save=True)

    def perform(self, effect, actor, mid, update):
        def authorize(db):
            self.check(db)
            b = RowBilling(db, self.config, self.clock)
            order, history = b.details(actor, effect["order_id"])
            return (effect["grant"] == b.staff.grant(actor) and b.issuer_status(actor) and b.can_issue_order(actor, order)
                    and history[0]["id"] == effect["attempt"] and not history[0]["number"]
                    and not (b.approved_issue and b.approved_issue.is_expired(self.clock())))
        response = None
        if effect["kind"] == "status":
            self.poll(effect)
        elif effect["kind"] == "cancel":
            self.cancel_bill(effect, actor)
        elif effect["kind"] == "create" and self.transaction(authorize):
            state_time_remaining(self.deadline)
            approval = self.config.approved_issue
            if not approval or not approval.is_expired(self.clock()):
                try:
                    response = self.provider.create(effect["payload"], effect["attempt"])
                except (ValueError, OSError):
                    pass  # The committed review attempt remains authoritative.
        if response is not None:
            def save_bill(db):
                self.check(db)
                RowBilling(db, self.config, self.clock).created(actor, effect, response)
            self.persist_result(save_bill)

        def complete(db):
            self.check(db)
            b = RowBilling(db, self.config, self.clock)
            record = db.get(*update)
            payload = self.order_reply(Dialogue(b, self.api), db, actor, mid, record)
            db.put(*update, dict(record, payload=payload))
            return payload
        return self.transaction(complete, finishing=True)

    def telegram(self, event):
        uid = update_number(event)
        actor, mid, callback, token, message = private_event(event)
        lock = key("control", "chat", actor)
        update = key("events", "update", uid)
        cursor = key("events", f"screen:{actor}", mid)
        cb = key("events", "callback", callback)
        button = key("buttons", actor, token)
        def prepare(db):
            now = self.clock()
            keys = [CONTROL, lock, update]
            if callback:
                keys.extend([cb, button, cursor])
            db.prefetch(*keys)
            self.check(db)
            current = db.get(*lock)
            if current and current["until"] > now:
                raise StateBusy("Чат занят")
            previous = db.get(*update)
            if callback and not previous:
                seen = db.get(*cb)
                if seen:
                    return None, False
            if previous and (previous.get("actor") != actor or previous.get("callback") != callback
                             or not previous.get("pending")):
                return None, bool(previous.get("stale"))
            b = RowBilling(db, self.config, self.clock)
            bot = Dialogue(b, self.api)
            if not previous and not callback and isinstance(message, str) and message.split() and (
                    message.split()[0].split("@")[0] == "/start"):
                remember_start(db, actor, event["message"]["from"], now)
            expires = now + UPDATE_RETENTION
            if previous:
                if mid and (db.get(*cursor) or {}).get("uid") != uid:
                    return None, False
                record = previous
                payload = record.get("payload")
                if record.get("grant") != b.staff.grant(actor):
                    payload = bot.render(db, actor, mid, bot.home(actor, show_id=True), now)
                elif record.get("order"):
                    payload = self.order_reply(bot, db, actor, mid, record)
                elif payload and "_prompt" in payload and not bot.current_prompt(db, actor, payload["_prompt"]):
                    # Forms are shared by all messages in the chat. A newer
                    # prompt can supersede this one even on a different message.
                    payload = None
                    record.pop("payload", None)
                elif payload:
                    payload = self.recheck(bot, db, payload)
            else:
                button_row = db.get(*button) if callback else None
                spec = button_row["spec"] if button_row and button_row["expires_at"] > now else None
                if spec and spec["action"] not in BUTTON_ACTIONS:
                    spec = None
                changed = bool(spec and button_row.get("grant") != b.staff.grant(actor))
                if changed:
                    spec = None
                if spec and spec["action"] == "cancel_bill":
                    if (spec.get("presented") != CARD_VERSION or
                            bot.get_form(db, actor) != {"action": "cancel_bill", "id": token}):
                        spec = None
                if spec and spec["action"] == "staff_change" and (
                        bot.get_form(db, actor) != {"action": "staff_change", "id": token}):
                    spec = None
                stale = bool(callback and not spec)
                result = None if stale else bot.dispatch(db, actor, message, spec, token, now)
                if changed:
                    result = bot.home(actor, show_id=True)
                if spec and spec["action"] in ONE_SHOT:
                    db.delete(*button)
                payload = None
                if result and not b.effect:
                    if price_buttons(result["buttons"]):
                        bot.save_form(db, actor, {"action": "choose_amount", "order_id": result["order"]["id"]}, now)
                    payload = bot.render(db, actor, mid, result, now)
                record = {"actor": actor, "grant": b.staff.grant(actor), "callback": callback,
                          "stale": stale, "expires_at": expires}
                if callback:
                    db.put(*cb, {"uid": uid, "expires_at": expires})
                if mid and (payload or b.effect):
                    db.put(*cursor, {"uid": uid, "expires_at": expires})
                if b.effect:
                    record.update(order=b.effect["order_id"], issuing=b.effect["kind"] == "create")
                    if record["issuing"]:
                        record["issued_attempt"] = b.effect["attempt"]
                    if spec:
                        record["list_origin"] = {k: v for k, v in spec["params"].items()
                                                 if k in LIST_ORIGIN_KEYS}
            record["pending"] = bool(payload or b.effect)
            if payload:
                record["payload"] = payload
            db.put(*update, record)
            if not record["pending"]:
                return None, record["stale"]
            flight = {"owner": self.owner, "until": now + 65}
            if b.effect and b.effect["kind"] == "create":
                flight["issuing_attempt"] = b.effect["attempt"]
            db.put(*lock, flight)
            return (payload, b.effect), False

        # Only admission is retried. The event, attempt and chat lock commit together.
        work, stale = retry_state_change(lambda _: self.transaction(prepare), self.deadline,
                                         retryable=lambda exc: isinstance(exc, StateBusy), acquiring=True)
        try:
            if work:
                payload, effect = work
                if effect:
                    payload = self.perform(effect, actor, mid, update)
                if payload:
                    self.deliver(payload, actor, mid, update, lock)
        finally:
            if callback and time.monotonic() < self.deadline + 12:
                ack = {"callback_query_id": callback}
                if stale:
                    ack["text"] = STALE_BUTTON_HINT
                try:
                    with telegram_request("answerCallbackQuery"):
                        self.api.call("answerCallbackQuery", ack)
                except Exception:
                    logging.warning("Не удалось подтвердить нажатие")

    def recheck(self, bot, db, payload):
        gate, actor = payload.get("_gate"), payload["chat_id"]
        try:
            if payload.get("_admin") and not bot.chat.b.can_reconcile(actor):
                raise Denied()
            if payload.get("_trainer_home"):
                home = bot.home(actor, show_id=True)
                return bot.render(db, actor, payload["message_id"], home, self.clock())
            if gate:
                action, params = gate
                result = bot.screen_for(actor, action, params, None)
                # The roster can keep its headcount while names, IDs and action revisions change.
                roster = action == "staff_role" and "target" not in params
                if "_order_list" in payload or (roster and "_prompt" not in payload):
                    return bot.render(db, actor, payload["message_id"], result, self.clock())
                if (action in ("report", "help", "employees", "staff_role") and "_prompt" not in payload
                        and bot.screen_changed(result, payload)):
                    return bot.render(db, actor, payload["message_id"], result, self.clock())
        except AccessRequired:
            return bot.render(db, actor, payload["message_id"], access_request(actor), self.clock())
        except (Denied, ValueError):
            return dict(payload, text="Действие сейчас недоступно. Откройте /start.",
                        reply_markup={"inline_keyboard": []}, _gate=None, _offer_link=False)
        return payload

    def order_reply(self, bot, db, actor, mid, record):
        try:
            if record.get("grant") != bot.chat.b.staff.grant(actor):
                raise Denied()
            params = {"order_id": record["order"], "own_link": record.get("issuing", False),
                      **record.get("list_origin", {})}
            result = bot.screen_for(actor, "open", params, None)
        except Denied:
            # Access may change while LIFE PAY is responding or before a retry.
            result = bot.home(actor, show_id=True)
        return bot.render(db, actor, mid, result, self.clock())

    @staticmethod
    def outgoing(saved):
        return {k: deepcopy(v) for k, v in saved.items() if not k.startswith("_") and k != "message_id"}

    def payment_card(self, db, saved):
        actor, params = saved["chat_id"], saved["_gate"][1]
        bot = Dialogue(RowBilling(db, self.config, self.clock), self.api)
        payload = self.outgoing(saved)
        try:
            if saved.get("_admin") and not bot.chat.b.can_reconcile(actor):
                raise Denied()
            current = bot.screen_for(actor, "open", params, None)
            # Refresh drafts issued while waiting and paid cards queued by older versions.
            if ((saved.get("_local_refresh") and not current.get("local_refresh"))
                    or (current.get("order", {}).get("state") == "paid" and bot.screen_changed(current, saved))):
                saved = bot.render(db, actor, saved["message_id"], current, self.clock())
                payload = self.outgoing(saved)
            payload["text"] = bot.message_text(current)
            if saved.get("_cancel_row"):
                index, row, field, target = saved["_cancel_row"]
                if target and current.get(field) == target:
                    payload["reply_markup"]["inline_keyboard"].insert(index, row)
            ready = current.get("invoice_confirmation", False)
            order = current.get("order", {})
            if saved.get("_offer_link") and order.get("can_copy"):
                bot.add_payment_link(payload, order["url"])
        except AccessRequired:
            initial = bot.render(db, actor, saved["message_id"], access_request(actor), self.clock())
            return self.outgoing(initial), []
        except (Denied, ValueError):
            return dict(payload, text="Действие сейчас недоступно. Откройте /start.",
                        reply_markup={"inline_keyboard": []}), []
        digest = sha256(payload["text"].encode()).hexdigest()
        keyboard, attested = [], []
        for row in payload["reply_markup"]["inline_keyboard"]:
            visible = []
            for option in row:
                if option["text"] in CARD_BUTTONS:
                    token = option["callback_data"]
                    button = db.get("buttons", actor, token)
                    if (not button or button["spec"]["card_digest"] != digest or
                            (option["text"] == CONFIRM_LABEL and not ready)):
                        continue
                    attested.append(token)
                visible.append(option)
            if visible:
                keyboard.append(visible)
        payload["reply_markup"]["inline_keyboard"] = keyboard
        return payload, attested

    def deliver(self, saved, actor, mid, update, lock):
        action = (saved.get("_gate") or (None, {}))[0]

        def owned(db):
            if (db.get(*lock) or {}).get("owner") != self.owner:
                raise StateUnavailable("Чат уже обрабатывается другим вызовом")

        def shareable(billing, record):
            if (record.get("issued_attempt") and saved.get("_offer_link")
                    and record["grant"] == billing.staff.grant(actor)):
                return billing.shareable_bill(actor, record["order"], record["issued_attempt"])

        def prepare(db, *, send=False):
            db.prefetch(CONTROL, lock, update)
            self.check(db)
            owned(db)
            if send:
                # A fallback send is a new effect. Build it from the original, link-free
                # screen under the same authorization check as its durable claim.
                db.put(*update, dict(db.get(*update), pending=False, payload=None))
            billing = RowBilling(db, self.config, self.clock)
            if saved.get("_grant") != billing.staff.grant(actor):
                bot = Dialogue(billing, self.api)
                current = bot.render(db, actor, mid, bot.home(actor, show_id=True), self.clock())
                return self.outgoing(current), [], None
            if action == "open":
                card, buttons = self.payment_card(db, saved)
                return card, buttons, shareable(billing, db.get(*update))
            # Admission already built the home screen. Only a fallback after
            # a failed edit needs another render in the same invocation.
            if action != "help" and (not send or (mid is None and saved.get("_trainer_home"))) and billing.issuer_status(actor):
                return self.outgoing(saved), [], None
            checked = self.recheck(Dialogue(billing, self.api), db, saved)
            return self.outgoing(checked), [], None

        presented = []
        bill = photo = None
        delivered, sending, retry = False, False, True
        try:
            state_time_remaining(self.deadline)
            if mid and (actor != self.config.staff.owner or action in ("open", "help", "orders")):
                payload, presented, bill = self.transaction(prepare)
            else:
                payload = self.outgoing(saved)
            if mid:
                try:
                    with telegram_request("editMessageText"):
                        self.api.call("editMessageText", dict(payload, message_id=mid))
                    delivered = True
                except TelegramAPIError as error:
                    if error.not_modified:
                        delivered = True
                    elif error.code != 400:
                        raise
            if not delivered:
                payload, presented, bill = self.transaction(lambda db: prepare(db, send=True))
                state_time_remaining(self.deadline)
                sending, retry = True, False
                with telegram_request("sendMessage"):
                    self.api.call("sendMessage", payload)
                delivered = True
            # Encode outside YDB while the chat is still locked. This is not permission to send.
            if bill and time.monotonic() < self.deadline:
                try:
                    photo = payment_photo(actor, **bill)
                except ValueError:
                    logging.warning("Не удалось подготовить QR по выставленному счёту")
        except TelegramAPIError as error:
            retry = (isinstance(error, TelegramNotSent) or error.code == 429 or
                     (not sending and error.code not in (400, 403)))
            if error.code not in (400, 403):
                raise
        finally:
            def finish(db):
                db.prefetch(lock, update, *(key("buttons", actor, t) for t in presented))
                record = db.get(*update)
                pending = retry and not delivered
                if (db.get(*lock) or {}).get("owner") != self.owner:
                    # The commit may have succeeded and released the chat before timeout.
                    if record and record["pending"] == pending:
                        return
                    raise StateUnavailable("Чат уже обрабатывается другим вызовом")
                if delivered:
                    for token in presented:
                        button = db.get("buttons", actor, token)
                        if button:
                            button["spec"]["presented"] = CARD_VERSION
                            db.put("buttons", actor, token, button)
                record["pending"] = pending
                record["payload"] = saved if pending else None
                db.put(*update, record)
                db.delete(*lock)
                # Only this commit can release the exact photo prepared for this attempt.
                if photo is not None:
                    self.check(db)
                    return shareable(RowBilling(db, self.config, self.clock), record) == bill
            send_photo = self.persist_result(finish)

        if send_photo and time.monotonic() < self.deadline and self.clock() < bill["expires"]:
            try:
                with telegram_request("sendPhoto"):
                    self.api.call("sendPhoto", photo)
            except TelegramAPIError:
                # Delivery may have succeeded. The private card already offers the same link.
                logging.warning("Не удалось подтвердить отправку QR по выставленному счёту")


def run_event(event, store, settings, api, provider, login, release, *, clock=time.time, deadline=None):
    if deadline is None:
        deadline = time.monotonic() + 38
    config = Config.parse({**settings, "data_dir": "."}, Path("."), cloud=True)
    config.require_invoice()
    runtime = Runtime(store, config, api, provider, login, release, clock, deadline)
    operation = event.get("operation")
    result = {"ok": True, "operation": operation or ("timer" if event.get("messages") else "telegram"),
              "release": os.environ.get("ZVENFIT_RELEASE_SHA", "local"), "storage": "rows-v1"}
    if operation in ("initialize", "prepare", "migrate", "rollback"):
        if mode(config) != "paused":
            raise StateUnavailable("Перенос и инициализация требуют паузы")
        if operation in ("initialize", "prepare"):
            store.create_schema(deadline)
        if operation == "initialize" and "snapshot" not in event:
            runtime.transaction(runtime.initialize)
        else:
            from invoice_migration import migrate
            runtime.transaction(lambda db: migrate(runtime, db, operation, event, CONTROL))
    elif operation == "health":
        control = runtime.transaction(runtime.verify)
        if config.approved_issue and config.approved_issue.is_expired(clock()):
            raise StateUnavailable("Срок согласованной выдачи истёк")
        result.update(generation=control["generation"], active=control["active"], active_mode=control["mode"])
    elif operation == "activate":
        runtime.transaction(lambda db: runtime.activate(db, event.get("previous"), event.get("generation")))
    elif operation:
        raise ValueError("Неизвестная операция")
    elif event.get("messages"):
        runtime.timer()
    else:
        runtime.telegram(event)
    return result
