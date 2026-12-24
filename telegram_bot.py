"""Telegram dialogue backed by the same Billing and Chat as the local demo."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import logging
import re
import secrets
import time
from datetime import datetime
from decimal import Decimal
from pathlib import Path

from billing import Denied, rubles
from chat import (CANCEL_LABEL, CONFIRM_LABEL, HELP, RECEIPT_LABELS, RECEIPTS, REPORT_LABEL, AccessRequired,
                  access_request, button, field, screen)
from database import connection
from telegram_help import FIELD_HELP, help_button, help_screen
from telegram_transport import TelegramAPI, TelegramAPIError, TelegramNotSent

UPDATE_RETENTION = 2 * 86400  # Telegram queues unconfirmed updates for up to 24 hours.
BUTTON_TTL = 30 * 86400
STALE_BUTTON_HINT = "Кнопка уже использована или устарела. Откройте /start."
FORM_TTL = 30 * 60
PAGE_SIZE = 8
PRICE_FORM_ACTIONS = ("price", "invoice_price")
CONFIRM_ACTIONS = ("confirm", "confirm_invoice")
CARD_VERSION = "card-v2:"
CARD_BUTTONS = {CONFIRM_LABEL, CANCEL_LABEL, *RECEIPT_LABELS.values()}
ORDER_OPEN_KEYS = ("order_id", "paid_attempt_id", "list_page", "list_month")
STAFF_ACTIONS = {"employees", "staff_role", "staff_preview", "staff_change"}
ACTIONS = {*STAFF_ACTIONS, "home", "new", "approved_issue", "choices", "price", "orders", "open", "confirm", "copy", "cancel_bill",
           "report", "pick_month", "pick_year", "issuer_access", "set_issuer", "manual_receipt", "reconcile_payment", "simulate_paid"}
ONE_SHOT = {"staff_change", "staff_preview", "new", "approved_issue", *PRICE_FORM_ACTIONS, *CONFIRM_ACTIONS, "set_issuer", "manual_receipt", "reconcile_payment",
            "field_skip", "field_cancel", "simulate_paid", "cancel_bill"}
MENU = button("В меню", "home")


def integer(value, upper=2**63):
    return type(value) is int and 0 < value < upper


def mapping(value):
    return value if isinstance(value, dict) else {}


def update_number(update):
    value = mapping(update).get("update_id")
    return value if integer(value, 2**63 - 1) else None


def private_event(update):
    callback = mapping(update.get("callback_query"))
    message = mapping(callback.get("message") if callback else update.get("message"))
    user = mapping((callback or message).get("from"))
    chat = mapping(message.get("chat"))
    actor, chat_id = user.get("id"), chat.get("id")
    if not (integer(actor, 2**52) and user.get("is_bot") is False
            and integer(chat_id, 2**52) and chat_id == actor and chat.get("type") == "private"):
        return None
    if callback:
        query_id, button_key = callback.get("id"), callback.get("data")
        message_id = message.get("message_id")
        if (not isinstance(query_id, str) or not 0 < len(query_id) <= 128
                or not integer(message_id) or not isinstance(button_key, str) or not 0 < len(button_key) <= 64):
            return None
        return actor, message_id, query_id, button_key, None
    return actor, None, None, None, message.get("text")


def legacy_report_menu(update, button_key):
    # Older home and calendar buttons both stored just a month. Only the
    # original keyboard can distinguish the home shortcut from a chosen month.
    message = update["callback_query"]["message"]
    keyboard = mapping(message.get("reply_markup")).get("inline_keyboard")
    if not isinstance(keyboard, list):
        return False
    for row in keyboard:
        if isinstance(row, list):
            for option in row:
                if mapping(option).get("callback_data") == button_key:
                    return option.get("text") == REPORT_LABEL
    return False


class TelegramBot:
    def __init__(self, chat, api, state_path, *, clock=time.time):
        self.chat, self.api, self.clock = chat, api, clock
        self.path = Path(state_path).resolve()
        billing_path = Path(self.chat.b.path).resolve()
        if self.path == billing_path or (self.path.exists() and self.path.samefile(billing_path)):
            raise ValueError("Для Telegram нужна отдельная база состояния")
        self.bot_id = getattr(api, "bot_id", "offline")
        with connection(self.path) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS telegram_identity (
                    singleton INTEGER PRIMARY KEY CHECK(singleton=1), bot_id TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS telegram_updates (
                    update_id INTEGER PRIMARY KEY, callback_id TEXT UNIQUE,
                    received_at REAL NOT NULL, reply TEXT
                );
                CREATE TABLE IF NOT EXISTS telegram_rejected_callbacks (
                    update_id INTEGER PRIMARY KEY REFERENCES telegram_updates(update_id) ON DELETE CASCADE
                );
                CREATE TABLE IF NOT EXISTS telegram_buttons (
                    token TEXT PRIMARY KEY, actor INTEGER NOT NULL, spec TEXT NOT NULL,
                    expires_at REAL NOT NULL, used INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS telegram_forms (
                    actor INTEGER PRIMARY KEY, form TEXT NOT NULL, expires_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS telegram_updates_received ON telegram_updates(received_at);
                CREATE INDEX IF NOT EXISTS telegram_buttons_expire ON telegram_buttons(expires_at);
            """)
            db.execute("INSERT OR IGNORE INTO telegram_identity VALUES(1,?)", (self.bot_id,))
            if db.execute("SELECT bot_id FROM telegram_identity").fetchone()[0] != self.bot_id:
                raise ValueError("База Telegram относится к другому боту")

    def call_chat(self, actor, action, params=None, *, request_key=None):
        update = {"user_id": actor, "chat_id": actor, "chat_type": "private",
                  "action": action, "params": params or {}}
        if request_key is not None:
            update["request_key"] = request_key
        result = self.chat.handle(update)
        if action == "home" and not result.get("copy_id"):
            result["buttons"].append(help_button("menu"))
        return result

    @staticmethod
    def active_button(db, actor, button_key, now):
        return db.execute("""SELECT spec FROM telegram_buttons WHERE ? = token AND actor=?
                             AND expires_at>? AND used=0""", (button_key, actor, now)).fetchone()

    @staticmethod
    def deferred_ack(db, actor, query_id, active):
        ack = {"callback_query_id": query_id}
        if active:
            return ack if json.loads(active["spec"])["action"] == "report" else None
        # The button may expire while Telegram retries an already accepted report.
        previous = db.execute("""SELECT reply, rejected.update_id AS rejected_id FROM telegram_updates
                                 LEFT JOIN telegram_rejected_callbacks AS rejected USING(update_id)
                                 WHERE callback_id=?""", (query_id,)).fetchone()
        if not previous:
            return None
        # Both a delivered reply and a rejected click have an empty outbox.
        if previous["reply"] is None:
            if previous["rejected_id"] is not None:
                ack["text"] = STALE_BUTTON_HINT
            return ack
        reply = json.loads(previous["reply"])
        gate = reply.get("_gate")
        if reply.get("chat_id") == actor and isinstance(gate, list) and gate[:1] == ["report"]:
            return ack
        return None

    def process_update(self, update, *, defer_report_ack=None):
        uid = update_number(update)
        event = private_event(update) if uid is not None else None
        if not event:
            return
        actor, message_id, query_id, button_key, message = event
        now = self.clock()
        if query_id:
            deferred = None
            with connection(self.path) as db:
                active = self.active_button(db, actor, button_key, now)
                if defer_report_ack is not None:
                    deferred = self.deferred_ack(db, actor, query_id, active)
            if deferred is not None:
                defer_report_ack(deferred)
            else:
                ack = {"callback_query_id": query_id}
                if not active:
                    ack["text"] = STALE_BUTTON_HINT
                self.answer_callback(ack)
        with connection(self.path, write=True) as db:
            db.execute("DELETE FROM telegram_updates WHERE reply IS NULL AND received_at<?",
                       (now - UPDATE_RETENTION,))
            db.execute("DELETE FROM telegram_buttons WHERE expires_at<=?", (now,))
            db.execute("DELETE FROM telegram_forms WHERE expires_at<=?", (now,))
            previous = db.execute("SELECT update_id,reply FROM telegram_updates WHERE update_id=? OR callback_id=?",
                                  (uid, query_id)).fetchone()
            if previous is not None:
                reply_id, reply = previous
            else:
                row = self.active_button(db, actor, button_key, now) if query_id else None
                spec = json.loads(row["spec"]) if row else None
                if (spec and spec["action"] == "report" and spec["params"].keys() == {"month"}
                        and legacy_report_menu(update, button_key)):
                    spec["params"] = {}
                reply = None
                if spec or not query_id:
                    result = self.dispatch(db, actor, message, spec, button_key, now)
                    if result:
                        if message_id is not None:
                            self.supersede_reports(db, actor, message_id)
                        if price_buttons(result["buttons"]):
                            self.save_form(db, actor, {"action": "choose_amount", "order_id": result["order"]["id"]}, now)
                        reply = json.dumps(self.render(db, actor, message_id, result, now))
                if spec and spec["action"] in ONE_SHOT:
                    db.execute("UPDATE telegram_buttons SET used=1 WHERE ? = token", (button_key,))
                db.execute("INSERT INTO telegram_updates VALUES(?,?,?,?)", (uid, query_id, now, reply))
                if query_id and row is None:
                    db.execute("INSERT INTO telegram_rejected_callbacks (update_id) VALUES(?)", (uid,))
                reply_id = uid
        if reply:
            self.deliver(reply_id, reply)

    @staticmethod
    def supersede_reports(db, actor, message_id):
        # A newer screen takes over this message. Keep the old update for deduplication.
        pending = db.execute("""SELECT update_id,reply FROM telegram_updates
                                WHERE callback_id IS NOT NULL AND reply IS NOT NULL""").fetchall()
        for uid, reply in pending:
            payload = json.loads(reply)
            gate = payload.get("_gate")
            if (payload["chat_id"] == actor and payload["message_id"] == message_id
                    and gate and gate[0] == "report"):
                db.execute("UPDATE telegram_updates SET reply=NULL WHERE update_id=?", (uid,))

    def answer_callback(self, ack):
        try:
            self.api.call("answerCallbackQuery", ack)
        except TelegramAPIError:
            pass  # The callback may expire during a restart; the response still matters.

    def deliver_pending(self):
        with connection(self.path) as db:
            replies = db.execute("SELECT update_id,reply FROM telegram_updates WHERE reply IS NOT NULL "
                                 "ORDER BY received_at,update_id").fetchall()
        for uid, reply in replies:
            self.deliver(uid, reply)

    def deliver(self, uid, reply):
        payload = json.loads(reply)
        message_id = payload.pop("message_id")
        gate = payload.pop("_gate", None)
        needs_admin = payload.pop("_admin", False)
        offer_link = payload.pop("_offer_link", False)
        prompt = payload.pop("_prompt", None)
        actor = payload["chat_id"]
        allow_confirmation = False
        replacement = None
        try:
            if needs_admin and not self.chat.can_reconcile(actor):
                raise Denied("Сверка недоступна")
            if gate:
                scope, params = gate
                if offer_link or scope == "copy":
                    allow_confirmation = self.refresh_payment_card(payload, actor, params)
                elif scope in ("report", "help"):
                    replacement = self.screen_for(actor, scope, params, None)
                else:
                    self.call_chat(actor, scope, params)
        except AccessRequired:
            replacement = access_request(actor)
        except (Denied, ValueError):
            payload["text"] = "Действие сейчас недоступно. Откройте /start."
            payload["reply_markup"] = {"inline_keyboard": []}
        with connection(self.path, write=True) as db:
            if prompt and not self.current_prompt(db, actor, prompt):
                db.execute("UPDATE telegram_updates SET reply=NULL WHERE update_id=?", (uid,))
                return
            # Keep identical keyboards stable across ambiguous edits. A changed
            # report may also need different page buttons, so persist both together.
            if replacement is not None and self.screen_changed(replacement, payload):
                refreshed = self.render(db, actor, message_id, replacement, self.clock())
                reply = json.dumps(refreshed)
                db.execute("UPDATE telegram_updates SET reply=? WHERE update_id=?", (reply, uid))
                payload["text"] = refreshed["text"]
                payload["reply_markup"] = refreshed["reply_markup"]
            presented = self.buttons_for_delivery(db, actor, payload, allow_confirmation=allow_confirmation)
        delivered = False
        try:
            delivered = self.send_or_edit(uid, reply, message_id, payload)
        except TelegramAPIError as error:
            if error.code not in (400, 403):
                raise
            logging.warning("Telegram не принял сообщение (код %d)", error.code)
        with connection(self.path, write=True) as db:
            if delivered:
                db.executemany("UPDATE telegram_buttons SET spec=? WHERE token=? AND actor=? AND used=0", presented)
            db.execute("UPDATE telegram_updates SET reply=NULL WHERE update_id=?", (uid,))

    def buttons_for_delivery(self, db, actor, payload, *, allow_confirmation):
        digest = sha256(payload["text"].encode("utf-8")).hexdigest()
        keyboard, presented = [], []
        for row in payload["reply_markup"]["inline_keyboard"]:
            visible = []
            for option in row:
                label = option.get("text")
                if label in CARD_BUTTONS:
                    token = option.get("callback_data")
                    active = self.active_button(db, actor, token, self.clock())
                    if not active:
                        continue
                    spec = json.loads(active["spec"])
                    if spec.get("card_digest") != digest or (label == CONFIRM_LABEL and not allow_confirmation):
                        db.execute("UPDATE telegram_buttons SET used=1 WHERE token=? AND actor=?", (token, actor))
                        continue
                    presented.append((json.dumps({**spec, "presented": CARD_VERSION}), token, actor))
                visible.append(option)
            if visible:
                keyboard.append(visible)
        payload["reply_markup"]["inline_keyboard"] = keyboard
        return presented

    def refresh_payment_card(self, payload, actor, params):
        try:
            card = self.call_chat(actor, "copy", params)
        except (Denied, ValueError):
            card = self.call_chat(actor, "open", params)
        payload["text"] = self.message_text(card)
        if card.get("copy"):
            self.add_payment_link(payload, card["copy"])
        return card.get("invoice_confirmation", False)

    def send_or_edit(self, uid, reply, message_id, payload):
        if message_id is not None:
            try:
                self.api.call("editMessageText", {**payload, "message_id": message_id})
                return True
            except TelegramAPIError as error:
                if error.not_modified:
                    return True
                if error.code != 400:
                    raise
        # Telegram cannot deduplicate sendMessage after a lost response. Claim
        # it before sending; the user can reopen the conversation with /start.
        with connection(self.path, write=True) as db:
            claimed = db.execute("UPDATE telegram_updates SET reply=NULL WHERE update_id=? AND reply=?",
                                 (uid, reply)).rowcount
        if not claimed:
            return False
        try:
            self.api.call("sendMessage", payload)
            return True
        except TelegramAPIError as error:
            if isinstance(error, TelegramNotSent) or error.code == 429:
                with connection(self.path, write=True) as db:
                    db.execute("UPDATE telegram_updates SET reply=? WHERE update_id=?", (reply, uid))
            raise

    def add_payment_link(self, payload, url):
        keyboard = payload["reply_markup"]["inline_keyboard"]
        units = len(url.encode("utf-16-le")) // 2
        if 0 < units <= 256:
            keyboard.insert(0, [{"text": "Скопировать ссылку", "copy_text": {"text": url}}])
        # Plain text also works on clients that do not render the clipboard button.
        if units <= 2800:
            label = "Учебная ссылка" if self.chat.b.rehearsal else "Ссылка для клиента"
            payload["text"] += f"\n\n{label}\n{url}"
        else:
            keyboard.insert(0, [{"text": "Открыть ссылку для клиента", "url": url}])

    @staticmethod
    def clear_form(db, actor):
        db.execute("DELETE FROM telegram_forms WHERE actor=?", (actor,))

    def get_form(self, db, actor):
        row = db.execute("SELECT form FROM telegram_forms WHERE actor=? AND expires_at>?",
                         (actor, self.clock())).fetchone()
        return json.loads(row["form"]) if row else None

    def current_prompt(self, db, actor, prompt):
        form = self.get_form(db, actor)
        return bool(form and form.get("fields") and prompt == self.prompt_ref(form))

    @staticmethod
    def prompt_ref(form):
        return [form["id"], form["position"], bool(form.get("help"))]

    @staticmethod
    def save_form(db, actor, form, now):
        db.execute("""INSERT INTO telegram_forms VALUES(?,?,?) ON CONFLICT(actor) DO UPDATE SET
                      form=excluded.form,expires_at=excluded.expires_at""", (actor, json.dumps(form), now + FORM_TTL))

    @staticmethod
    def cancel_buttons(db, actor):
        tokens = db.execute("SELECT token,spec FROM telegram_buttons WHERE actor=? AND used=0", (actor,)).fetchall()
        db.executemany("UPDATE telegram_buttons SET used=1 WHERE ? = token",
                       [(row["token"],) for row in tokens if json.loads(row["spec"])["action"]
                        in ("new", "approved_issue", "choices", *PRICE_FORM_ACTIONS, *CONFIRM_ACTIONS)])

    def dispatch(self, db, actor, message, spec, button_key, now):
        try:
            if spec is None:
                text = message.strip() if isinstance(message, str) else ""
                command = text.split(maxsplit=1)[0].split("@", 1)[0] if text else ""
                if command in ("/start", "/cancel"):
                    self.clear_form(db, actor)
                    if command == "/cancel":
                        self.cancel_buttons(db, actor)
                    return self.home(actor, show_id=command == "/start")
                form = self.get_form(db, actor)
                if form and form["action"] == "choose_amount":
                    result = self.screen_for(actor, "choices", {"order_id": form["order_id"]}, None)
                    result["text"].insert(0, "Выберите сумму кнопкой.")
                    return result
                if form and form["action"] in ("cancel_bill", "staff_change"):
                    self.clear_form(db, actor)
                    return self.home(actor, show_id=True)
                if form and form.get("help"):
                    self.check_current_field(actor, form)
                    return self.prompt(db, actor, form, now)
                if form is not None:
                    return self.accept_field(db, actor, form, text, False, now)
                result = self.home(actor)
                result["text"].insert(0, "Выберите действие кнопкой.")
                return result
            action, params = spec["action"], spec["params"]
            if action == "check_access":
                result = self.home(actor, show_id=True)
                if result.get("copy_id"):
                    result["text"][0] = "Доступ пока не предоставлен."
                return result
            if action == "help" or params.get("legend"):
                # Another message may still have a help button. Keep the active
                # input, even when the tap came from an older menu.
                form = self.get_form(db, actor)
                if form and form.get("fields"):
                    self.check_current_field(actor, form)
                    form["help"] = True
                    return self.prompt(db, actor, form, now)
                if form and form["action"] == "choose_amount":
                    return self.screen_for(actor, "help", {"topic": "amount", "order_id": form["order_id"]}, None)
                # Leaving a cancellation confirmation must invalidate its token.
            if action in ("field_skip", "field_cancel", "field_help", "field_back"):
                form = self.get_form(db, actor)
                if not form or (form.get("id"), form.get("position")) != (params["id"], params["position"]):
                    if action in ("field_help", "field_back"):
                        return screen("Ввод завершён или устарел", ["Откройте нужный шаг заново."], [MENU])
                    return None
                if action in ("field_help", "field_back") or form.get("help"):
                    self.check_current_field(actor, form)
                    form["help"] = action != "field_back"
                    return self.prompt(db, actor, form, now)
                if action == "field_cancel":
                    if form["position"] > 0:
                        form["position"] -= 1
                        form["params"].pop(form["fields"][form["position"]]["key"], None)
                        return self.prompt(db, actor, form, now)
                    self.clear_form(db, actor)
                    if form["action"] in PRICE_FORM_ACTIONS:
                        return self.screen_for(actor, "choices", {"order_id": form["params"]["order_id"]}, None)
                    if form["action"] == "reconcile_payment":
                        ref = {key: form["params"][key] for key in ORDER_OPEN_KEYS if key in form["params"]}
                        return self.screen_for(actor, "open", ref, None)
                    if form["action"] == "staff_preview":
                        return self.screen_for(actor, "staff_role", {"role": form["params"]["role"]}, None)
                    return self.screen_for(actor, "issuer_access", {}, None)
                return self.accept_field(db, actor, form, "", True, now)
            self.clear_form(db, actor)
            if action in CONFIRM_ACTIONS:
                quote = params.get("generation")
                generation = quote.removeprefix(CARD_VERSION) if isinstance(quote, str) else ""
                if (action != "confirm" or spec.get("presented") != CARD_VERSION
                        or quote == generation or not re.fullmatch(r"[0-9]{1,19}", generation)):
                    ref = {key: params[key] for key in ORDER_OPEN_KEYS if key in params}
                    return self.screen_for(actor, "open", ref, button_key)
                params = {**params, "generation": int(generation)}
            if action == "manual_receipt":
                quote = params.get("previous_receipt")
                previous = quote.removeprefix(CARD_VERSION) if isinstance(quote, str) else ""
                if spec.get("presented") != CARD_VERSION or quote == previous or previous not in RECEIPTS:
                    ref = {"order_id": params.get("order_id"), "paid_attempt_id": params.get("attempt_id")}
                    return self.screen_for(actor, "open", ref, button_key)
                params = {**params, "previous_receipt": previous}
            if spec.get("fields"):
                self.check_form_access(actor, action, params)
                form = {"id": button_key, "action": action, "params": params,
                        "fields": spec["fields"], "position": 0}
                return self.prompt(db, actor, form, now)
            return self.screen_for(actor, action, params, button_key)
        except AccessRequired:
            self.clear_form(db, actor)
            return access_request(actor)
        except Denied:
            self.clear_form(db, actor)
            return screen("Действие недоступно", ["Проверьте права доступа в меню."], [MENU])
        except ValueError:
            self.clear_form(db, actor)
            return screen("Действие не выполнено", ["Проверьте данные и попробуйте ещё раз."], [MENU])

    def home(self, actor, *, show_id=False):
        try:
            return self.call_chat(actor, "home")
        except AccessRequired as error:
            return access_request(actor) if show_id else screen("Счета за занятия", [str(error)])

    def check_form_access(self, actor, action, params):
        if action in PRICE_FORM_ACTIONS:
            variant = params.get("variant")
            if not isinstance(variant, str) or variant not in self.chat.b.prices:
                raise ValueError("Цена изменилась. Выберите сумму заново")
            self.call_chat(actor, "choices", {"order_id": params["order_id"]})
        elif action == "staff_preview":
            self.chat.b.staff.check(actor, **params)
        elif action == "set_issuer":
            current = self.call_chat(actor, "issuer_access")
            if params.get("revision") != current["issuer_revision"]:
                raise Denied("Права изменились. Откройте список сотрудников снова")
        elif action == "reconcile_payment":
            order = self.call_chat(actor, "open", {k: params[k] for k in ORDER_OPEN_KEYS if k in params})
            if not any(option["action"] == action and option["params"] == params for option in order["buttons"]):
                raise Denied("Сверка недоступна")
        else:
            raise Denied("Команда недоступна")

    def prompt(self, db, actor, form, now, error=None):
        field = form["fields"][form["position"]]
        action, params = form["action"], form["params"]
        titles = {
            "set_issuer": "Разрешить выставлять ссылки" if params.get("enabled") else "Отозвать право выставлять ссылки",
            "reconcile_payment": "Сверка оплаты",
            "staff_preview": "Назначение сотрудника",
        }
        title = ("Новый счёт · " + rubles(self.chat.b.prices[params["variant"]])
                 if action in PRICE_FORM_ACTIONS else titles[action])
        if action == "staff_preview":
            from employees import ROLES
            title = "Назначение · " + ROLES[params["role"]]
        lines = [error] if error else []
        if action == "reconcile_payment":
            lines.append("Номер LIFE PAY — " + params["number"])
        lines.append({
            "note": ("Введите пометку о занятии до 80 символов или нажмите «Без пометки».\n"
                     "Пометку увидят владелец и сверяющий."),
            "user_id": "Введите числовой Telegram ID сотрудника. Его можно узнать командой /start.",
            "amount": "Введите сумму в рублях, например 340.00.",
            "paid_at": "Введите дату и время из истории платежей с часовым поясом, например 2026-11-28 14:30:00+03:00.",
        }.get(field["key"], field.get("label", "Введите значение.")))
        ref = {"id": form["id"], "position": form["position"]}
        gate = ["choices", {"order_id": params["order_id"]}] if action in PRICE_FORM_ACTIONS else None
        if action == "set_issuer":
            gate = ["issuer_access", {}]
        if action == "staff_preview":
            gate = ["staff_role", {"role": params["role"]}]
        self.save_form(db, actor, form, now)
        context = dict(_admin=action == "reconcile_payment", _gate=gate, _prompt=self.prompt_ref(form))
        if form.get("help"):
            title, text = FIELD_HELP[field["key"]]
            if action == "staff_preview":
                from telegram_help import STAFF_ID_HELP
                text = STAFF_ID_HELP
            return screen(title, [text, "", "Чтобы продолжить ввод, нажмите «‹ Назад»."],
                          [button("‹ Назад", "field_back", ref)], **context)
        options = []
        if not field.get("required"):
            options.append(button("Без пометки", "field_skip", ref))
        options.append(button("Что делать?" if error else HELP, "field_help", ref))
        options.append(button("‹ Назад", "field_cancel", ref))
        return screen(title, lines, options, **context)

    def check_current_field(self, actor, form):
        inputs = {field["key"] for field in form["fields"]}
        self.check_form_access(actor, form["action"], {k: v for k, v in form["params"].items() if k not in inputs})

    def accept_field(self, db, actor, form, value, skip, now):
        action, params = form["action"], form["params"]
        field = form["fields"][form["position"]]
        self.check_current_field(actor, form)
        if skip and field.get("required"):
            raise ValueError("Обязательное поле")
        try:
            value = field_value(field["key"], value) if not skip else ""
            if action == "staff_preview":
                self.chat.b.staff.candidate(value)
        except ValueError as error:
            return self.prompt(db, actor, form, now, str(error))
        params[field["key"]] = value
        form["position"] += 1
        if form["position"] < len(form["fields"]):
            return self.prompt(db, actor, form, now)
        self.clear_form(db, actor)
        return self.screen_for(actor, action, params, form["id"])

    def screen_for(self, actor, action, params, button_key):
        if action in STAFF_ACTIONS and hasattr(self.chat.b.staff, "roles"):
            from employees import employee_screen
            result = employee_screen(self, actor, action, params)
            # A delivery retry may refresh a screen, never apply a change again.
            result["_gate"] = (["employees", {}] if action == "staff_change" else [action, params])
            return result
        if action == "help":
            result = help_screen(self, actor, params)
            result["_gate"] = ["help", params]
            return result
        if action == "invoice_price":
            action = "price"
        if action not in ACTIONS:
            raise Denied("Команда недоступна")
        if action == "set_issuer" and "revision" not in params:
            raise Denied("Откройте список сотрудников снова")
        page = params.get("page", 0)
        if action not in ("report", "pick_month", "pick_year", "orders"):
            params = {key: value for key, value in params.items() if key != "page"}
        key = f"tg:{self.bot_id}:{button_key}" if action == "new" else None
        result = self.call_chat(actor, action, params, request_key=key)
        if action in ("new", "approved_issue", "price", "choices", "confirm", "open", "copy",
                      "manual_receipt", "reconcile_payment", "simulate_paid", "cancel_bill"):
            order = result.get("order")
            if order:
                ref = {"order_id": order["id"]}
                if result.get("local_refresh"):
                    ref.update({k: params[k] for k in ("list_month", "list_page") if k in params})
                if result.get("paid_attempt_id") is not None:
                    ref["paid_attempt_id"] = result["paid_attempt_id"]
                result["_gate"] = ["open", ref]
                result["_admin"] = self.chat.can_reconcile(actor)
                # Confirm is an issuing action. The administrator's list and
                # the cards opened from it are the reconciliation interface.
                result["_offer_link"] = result.get("invoice_confirmation") or action in ("approved_issue", "confirm", "copy") or (
                    action == "open" and (not self.chat.can_reconcile(actor) or params.get("own_link", False)))
                if result.get("cancel_target"):
                    ref["cancel_target"] = result["cancel_target"]
                    result["_offer_link"] = False
            result["buttons"] = [option for option in result["buttons"] if option["action"] != "copy"]
            if result["buttons"] and result["buttons"][-1]["action"] == "orders":
                result["buttons"][-1] = [result["buttons"][-1], MENU]
            if result.get("order_mark") or result.get("cancel_target"):
                back = {**ref, **{k: params[k] for k in ("list_month", "list_page") if k in params}}
                if self.chat.can_reconcile(actor):
                    back["own_link"] = bool(result["_offer_link"])
                problem = result.get("cancel_pending") or order.get("state") in ("failed", "review", "unknown")
                result["buttons"].insert(-1, help_button("card", problem=problem, card=back))
        elif action in ("report", "pick_month", "pick_year", "issuer_access", "set_issuer", "orders"):
            if action == "report" and "report_month" in result:
                params = {**params, "month": result["report_month"]}
            result["_gate"] = ["issuer_access" if action == "set_issuer" else action, params]
        if action in ("issuer_access", "set_issuer"):
            self.access_list(result, page)
        elif action == "orders":
            result["_admin"] = self.chat.can_reconcile(actor)
        elif action in ("pick_month", "pick_year") and not params.get("legend"):
            options = result["buttons"]
            count = result["period_choices"]
            result["buttons"] = [options[i:i+3] for i in range(0, count, 3)] + options[count:]
        elif action == "report" and not params.get("legend"):
            result["buttons"].append(MENU)
        return result

    def access_list(self, result, page):
        changes = [option for option in result["buttons"] if "user_id" in option["params"]]
        by_id = [button(label, "set_issuer", {"enabled": enabled, "revision": result["issuer_revision"]},
                        fields=[field("user_id", "Telegram ID сотрудника", required=True)])
                 for label, enabled in (("Разрешить по Telegram ID", True), ("Отключить по Telegram ID", False))]
        result["text"] = [f"С правом выставления ссылок: {result['issuer_count']}."]
        result["buttons"] = self.page(changes, "issuer_access", page) + by_id + [
            help_button("permissions", page=page), MENU]

    @staticmethod
    def page(rows, action, page):
        last = max(0, (len(rows) - 1) // PAGE_SIZE)
        page = min(page, last)
        options = rows[page * PAGE_SIZE:(page + 1) * PAGE_SIZE]
        navigation = [button(label, action, {"page": target})
                      for label, target in ((f"‹ Стр. {page}", page - 1), (f"Стр. {page + 2} ›", page + 1)) if 0 <= target <= last]
        return options + [navigation] if navigation else options

    def render(self, db, actor, message_id, result, now):
        text = self.message_text(result)
        digest = sha256(text.encode("utf-8")).hexdigest()
        keyboard = []
        options = list(result["buttons"])
        if price_buttons(options):
            options = [options[index:index + 2] for index in range(0, len(options), 2)]
            options.extend([help_button("amount", order_id=result["order"]["id"]), MENU])
        for entry in options:
            row = [entry] if isinstance(entry, dict) else entry
            rendered = [self.render_button(db, actor, option, now, digest) for option in row
                        if option["action"] in ACTIONS | {"help", "field_help", "field_back", "field_skip", "field_cancel"}]
            if rendered:
                keyboard.append(rendered)
        if result.get("copy_id"):
            keyboard.append([{"text": "Скопировать Telegram ID", "copy_text": {"text": result["copy_id"]}}])
            check = button("🔄 Проверить доступ", "check_access")
            keyboard.append([self.render_button(db, actor, check, now, digest)])
        return {"chat_id": actor, "message_id": message_id, "text": text,
                "reply_markup": {"inline_keyboard": keyboard}, "_gate": ["orders", {}] if result.get("trainer_home") else result.get("_gate"),
                **({"_prompt": result["_prompt"]} if "_prompt" in result else {}),
                "_admin": result.get("_admin", False),
                "_offer_link": result.get("_offer_link", False),
                "link_preview_options": {"is_disabled": True}}

    def message_text(self, result):
        title = ("Учебный режим · " if self.chat.b.rehearsal else "") + result["title"]
        if result.get("copy_id"):
            return "\n\n".join([title, "\n".join(result["text"]), "После назначения роли нажмите «Проверить доступ»."])
        if "report" in result:
            header = "\n".join(result["text"][:2])
            return "\n\n".join([title, header, *result["text"][2:]])[:3900]
        limit = 4096 if result.get("invoice_confirmation") else 1200
        return "\n\n".join(filter(None, [title, "\n".join(result["text"])]))[:limit]

    def screen_changed(self, result, payload):
        if self.message_text(result) != payload["text"]:
            return True
        # A change in permissions can affect only the list of help topics.
        if result["title"] == HELP:
            previous = [item["text"] for row in payload["reply_markup"]["inline_keyboard"] for item in row]
            return previous != [option["label"] for option in result["buttons"]]
        return False

    @staticmethod
    def button_spec(option, digest):
        action = option["action"]
        params, fields = option.get("params", {}), option.get("fields", [])
        if action == "report" and fields:
            action, params, fields = "pick_month", {}, []
        if action == "price":
            # Older versions reject this action before looking up a dynamic price.
            action = "invoice_price"
        elif action == "confirm":
            # Keep the action recognizable to /cancel in previous versions. Their issuance guard expects an integer.
            params = {**params, "generation": CARD_VERSION + str(params["generation"])}
        elif action == "manual_receipt":
            params = {**params, "previous_receipt": CARD_VERSION + params["previous_receipt"]}
        spec = {"action": action, "params": params, "fields": fields}
        if action in ("confirm", "manual_receipt", "cancel_bill"):
            spec["card_digest"] = digest
        return spec

    @staticmethod
    def render_button(db, actor, option, now, digest):
        button_key = "z" + secrets.token_urlsafe(18)
        spec = TelegramBot.button_spec(option, digest)
        db.execute("INSERT INTO telegram_buttons (token,actor,spec,expires_at) VALUES(?,?,?,?)",
                   (button_key, actor, json.dumps(spec), now + BUTTON_TTL))
        return {"text": option["label"][:80], "callback_data": button_key}


def field_value(key, value):
    if key == "note":
        if not value or len(value) > 80 or any(ord(char) < 32 for char in value):
            raise ValueError("Введите пометку одной строкой до 80 символов.")
        return value
    if key == "user_id":
        if not re.fullmatch(r"[1-9][0-9]{0,15}", value) or not integer(int(value), 2**52):
            raise ValueError("Telegram ID должен содержать только цифры.")
        return int(value)
    if key == "amount":
        if not re.fullmatch(r"[0-9]{1,17}(?:[.,][0-9]{1,2})?", value):
            raise ValueError("Введите сумму, например 340.00.")
        return format(Decimal(value.replace(",", ".")), ".2f")
    if key == "paid_at":
        try:
            parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
            if parsed.tzinfo is None:
                raise ValueError
        except ValueError:
            raise ValueError("Укажите дату и время вместе с часовым поясом.") from None
        return parsed.isoformat()
    raise ValueError("Поле недоступно")


def price_buttons(options):
    return bool(options) and all(isinstance(option, dict) and option["action"] == "price" for option in options)


@contextmanager
def poll_lock(path):
    with open(path, "ab") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError("Для этого бота уже запущен опрос Telegram") from None
        yield


def receive_ids(api):
    """Show the sender their own ID until the club configures its first staff."""
    def respond(update):
        event = private_event(update)
        if not event:
            return
        actor, _, query_id, _, message = event
        if query_id or not isinstance(message, str) or message.strip().partition(" ")[0] != "/start":
            return
        try:
            api.call("sendMessage", {
                "chat_id": actor,
                "text": f"Ваш Telegram ID — {actor}. Передайте его владельцу ZvenFit для настройки доступа.",
                "reply_markup": {"inline_keyboard": [[
                    {"text": "Скопировать Telegram ID", "copy_text": {"text": str(actor)}}
                ]]},
            })
        except TelegramAPIError as exc:
            if exc.code not in (400, 403):
                raise

    poll_updates(api, respond)


def run_polling(chat, api, state_path, *, on_poll=None):
    lock_path = str(Path(state_path).resolve()) + ".poll.lock"
    with poll_lock(lock_path):
        bot = TelegramBot(chat, api, state_path)
        poll_updates(api, bot.process_update, before_poll=bot.deliver_pending, on_poll=on_poll)


def poll_updates(api, process_update, *, before_poll=None, on_poll=None):
    offset, backoff = None, 1
    try:
        while True:
            try:
                if before_poll:
                    before_poll()
                payload = {"timeout": 25, "limit": 20, "allowed_updates": ["message", "callback_query"]}
                if offset is not None:
                    payload["offset"] = offset
                updates = api.call("getUpdates", payload)
                if not isinstance(updates, list):
                    raise TelegramAPIError(502)
                if on_poll:
                    on_poll()
                updates = sorted((u for u in updates if update_number(u) is not None), key=update_number)
                # Reset after the queue drains. Telegram may assign a new starting ID after a week of silence.
                if not updates:
                    offset = None
                for update in updates:
                    process_update(update)
                    offset = update["update_id"] + 1
                backoff = 1
            except TelegramAPIError as error:
                if not error.retryable:
                    raise
                logging.warning("Сбой Telegram. Опрос возобновится автоматически.")
                time.sleep(error.retry_after or backoff)
                backoff = min(60, backoff * 2)
    except KeyboardInterrupt:
        return
