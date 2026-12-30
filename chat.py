"""Private-chat dialogue shared by the local browser and synthetic updates."""
import re
from datetime import datetime

from billing import (MONTHS, ORDER_MARKS, ORDER_PAGE_SIZE, REPORT_MARKS, SECOND, SIM, STATE,
                     Denied, bill_dates, order_number, rubles, status_mark, valid_invoice_description)
from database import connection
from simulator import FAULTS, MOSCOW, payment_time
from telegram_timing import measure

RECEIPTS = {"pending":"Требует сверки", "printed":"Фискализация подтверждена",
            "manual_ok":"Проверен администратором", "problem":"Требует исправления"}
CONFIRM_LABEL = "Получить ссылку"
CANCEL_OFFER_LABEL = "Отменить счёт"
CANCEL_LABEL = "Подтвердить отмену"
REPORT_LABEL = "Отчёт за месяц"
HELP = "❓ Помощь"
LIST_ORIGIN_KEYS = ("list_month", "list_page", "list_issuer_id")
ORDER_FILTER_HELP = ("Нажмите «Все менеджеры ▾» и выберите имя. В скобках указано число счетов с любым статусом "
                     "за выбранный период. Чтобы снова увидеть всех за тот же период, нажмите на имя "
                     "и выберите «Все менеджеры». В карточке счёта указан его автор.")
REPORT_GUIDE = ("Выберите месяц оплаты по Москве. В списке видны и неоплаченные счета. "
                "«Обновить» перечитывает данные бота без запроса в LIFE PAY.")
TOTAL_GUIDE = ("В итог входят подтверждённые оплаты по ссылкам основного Менеджера. "
               "Каждый платёж учитывается один раз за месяц оплаты по Москве. "
               "Оплаты по ссылкам дополнительных сотрудников в итог не входят.")
RECEIPT_LABELS = {"manual_ok": "Чек сверен", "problem": "Ошибка в чеке"}
ACCESS_HINT = "Доступ выдаёт владелец ZvenFit."
DELIVERY = {"manual":"Ручная отправка", "queued":"Передано имитатору почты",
            "delivered":"Имитатор подтвердил доставку"}


def button(label, action, params=None, **opts):
    return {"label":label, "action":action, "params":params or {}, **opts}


def order_button(row, now, origin):
    icon, status = status_mark(row, now)
    number, amount = order_number(row["id"]), rubles(row["amount"])
    note = row["note"]
    label = f"{icon} {number} · {amount}" + (f" · {note}" if note else "")
    return button(label, "open", {"order_id": row["id"], **origin},
                  order_row={"number": number, "amount": amount, "note": note,
                             "icon": icon, "status": status, "dates": bill_dates(row)})


def field(key, label, type_="text", **opts):
    return {"key":key, "label":label, "type":type_, **opts}


def screen(title, text=(), buttons=(), **extra):
    return {"title":title,"text":list(text),"buttons":list(buttons),**extra}


def status_guide(marks):
    return "\n".join(f"{icon}  {label}" for icon, label in marks.values())


def need_id(value):
    if type(value) is not int or value < 1 or value > 2**63-1:
        raise ValueError("Некорректный номер заказа")
    return value


def require(actor, *allowed):
    if actor not in allowed:
        raise Denied("Для этой роли действие недоступно")


class AccessRequired(Denied):
    """The account has no active role in the bot."""


def access_request(actor):
    lines = [ACCESS_HINT, f"Ваш Telegram ID — {actor}. Передайте его владельцу."]
    return screen("Счета за занятия", lines, copy_id=str(actor))


class Chat:
    def __init__(self, billing):
        self.b = billing

    def can_view_all(self, actor):
        if hasattr(self.b, "can_view_all"):
            return self.b.can_view_all(actor)
        return actor == self.b.staff.admin

    def can_filter_managers(self, actor):
        return hasattr(self.b.staff, "roles") and self.can_view_all(actor)

    def can_reconcile(self, actor):
        if hasattr(self.b, "can_reconcile"):
            return self.b.can_reconcile(actor)
        return actor == self.b.staff.admin

    def can_report(self, actor):
        return actor in (self.b.staff.owner, self.b.staff.manager) or (
            hasattr(self.b.staff, "roles") and self.b.issuer_status(actor))

    def report_guide(self, actor):
        if not hasattr(self.b.staff, "roles"):
            return REPORT_GUIDE
        access = ("Общий отчёт показывает сумму и число оплат. Нажмите «По менеджерам», затем имя, "
                  "чтобы увидеть счета сотрудника. «Все менеджеры» вернёт общий итог."
                  if self.can_reconcile(actor) else "Вы видите только свои счета, сумму и число оплат.")
        return access + "\n" + REPORT_GUIDE

    def total_guide(self, actor):
        if hasattr(self.b.staff, "roles"):
            scope = ("В общий итог входят подтверждённые оплаты по ссылкам действующих и прежних Менеджеров. "
                     "При замене сотрудника оплата остаётся у автора счёта."
                     if self.can_reconcile(actor) else "Учитываются подтверждённые оплаты только по вашим ссылкам.")
            return scope + " Каждый платёж входит один раз в месяц оплаты по Москве."
        return TOTAL_GUIDE

    def role_names(self):
        roles = {}
        for user_id, name in ((self.b.staff.trainer, self.b.staff.trainer_name), (self.b.staff.admin, "Администратор"),
                              (self.b.staff.owner, "Владелец"), (self.b.staff.manager, "Управляющий")):
            if user_id is not None:
                roles.setdefault(user_id, []).append(name)
        if self.b.browser_demo:
            roles.setdefault(SECOND, []).append("Второй тренер")
            roles.setdefault(SIM, []).append("Имитатор LIFE PAY")
        return {user_id: " / ".join(names) for user_id, names in roles.items()}

    def handle(self, update):
        if not isinstance(update, dict):
            raise ValueError("Ожидается событие личного чата")
        actor = update.get("user_id")
        if (type(actor) is not int or not 0 < actor < 2**52 or update.get("chat_type") != "private"
                or type(update.get("chat_id")) is not int or update["chat_id"] != actor):
            raise Denied("Нужен привязанный личный чат")
        action, p = update.get("action","home"), update.get("params",{})
        if not isinstance(p, dict) or not isinstance(action,str):
            raise ValueError("Некорректная команда")
        issuer = self.b.issuer_status(actor)
        staff = self.b.staff
        separate_role = (actor in (staff.owner, staff.manager) or self.can_reconcile(actor)) or (self.b.browser_demo and actor == SIM)
        if not issuer and not separate_role:
            if self.b.browser_demo and action == "home" and (actor in self.role_names() or issuer is False):
                return access_request(actor)
            raise AccessRequired(ACCESS_HINT)
        if action == "home":
            return self.home(actor)
        if action in ("issuer_access", "set_issuer"):
            require(actor, self.b.staff.owner)
            if hasattr(staff, "roles"):
                raise Denied("Откройте «Сотрудники»")
            if action == "set_issuer":
                user_id = p.get("user_id")
                if isinstance(user_id, str) and user_id.strip().isascii() and user_id.strip().isdecimal():
                    user_id = int(user_id.strip())
                self.b.set_issuer(actor, user_id, p.get("enabled"), p.get("revision"))
            return self.issuer_access()
        order_picker = action in ("pick_month", "pick_year") and p.get("scope") == "orders"
        if action in ("report", "pick_month", "pick_year") and not order_picker:
            if not self.can_report(actor) or (("issuer_id" in p or "manager_page" in p)
                    and not (hasattr(staff, "roles") and self.can_reconcile(actor))):
                raise Denied()
        if action in ("pick_month", "pick_year") and not order_picker:
            return self.period_picker(action, p)
        if action == "report":
            month = p.get("month")
            if month is None:
                month = datetime.fromtimestamp(self.b.clock(), MOSCOW).strftime("%Y-%m")
            filters = {"month": month}
            if "issuer_id" in p:
                filters["issuer_id"] = p["issuer_id"]
            if "manager_page" in p:
                return self.manager_breakdown(actor, month, p["manager_page"])
            if p.get("legend") is True:
                return screen("Помощь · Отчёт за месяц", [self.report_guide(actor), "", self.total_guide(actor),
                                                         "", status_guide(REPORT_MARKS)],
                              [button("К отчёту", "report", {**filters, "page": p.get("page", 0)})])
            with measure("report"):
                scope = {"actor": actor, "issuer_id": p.get("issuer_id")} if hasattr(staff, "roles") else {}
                result = self.b.monthly_report(month, p.get("page", 0), **scope)
            page, pages = result["page"], result["pages"]
            controls = []
            marks = dict(REPORT_MARKS.values())
            if page > 0:
                controls.append(button(f"‹ Стр. {page}", "report", {**filters, "page":page-1}))
            if page+1 < pages:
                controls.append(button(f"Стр. {page+2} ›", "report", {**filters, "page":page+1}))
            if hasattr(staff, "roles") and self.can_reconcile(actor):
                controls.append(button("По менеджерам", "report", {"month": month, "manager_page": 0}))
                if "issuer_id" in filters:
                    controls.append(button("Все менеджеры", "report", {"month": month}))
            controls.extend([button("Обновить", "report", {**filters, "page":page}),
                             button("Выбрать другой месяц", "pick_month", {**filters, "page": page})])
            controls.append(button(HELP, "report", {**filters, "page":page, "legend":True}))
            label = f"Счетов в списке: {result['count']}" if result["count"] else "Счетов за месяц нет."
            if pages > 1:
                label += f" · Страница {page+1} из {pages}"
            return screen(REPORT_LABEL, [result["summary"], label, *result["lines"]],
                          controls, report=result["summary"], report_month=month, status_labels=marks)
        if action in ("sim_bill","status","set_fault","network","webhook","receipt_event","delivered"):
            if not self.b.browser_demo:
                raise Denied("Действие имитатора недоступно")
            require(actor, SIM)
            return self.sim_action(action,p)
        if action == "orders" or order_picker:
            if not self.can_view_all(actor) and not issuer:
                raise Denied("Нет доступа к счетам")
            if ("issuer_id" in p or "manager_page" in p) and not self.can_filter_managers(actor):
                raise Denied()
            if order_picker:
                return self.period_picker(action, p, target="orders")
            if "manager_page" in p:
                return self.order_manager_picker(actor, p)
            if p.get("legend") is True:
                title = "Все счета" if self.can_view_all(actor) else "Мои счета"
                back = {k: p[k] for k in ("month", "page", "issuer_id") if k in p}
                return screen("Помощь · " + title, [
                    "Выберите месяц выставления вверху списка. «Все месяцы» снимает фильтр по месяцу.",
                    *([ORDER_FILTER_HELP] if self.can_filter_managers(actor) else []),
                    "Откройте счёт, чтобы узнать подробности и проверить статус.", "", status_guide(ORDER_MARKS)],
                              [button("К списку счетов", "orders", back)])
            return self.order_list(actor, p.get("month"), p.get("page", 0), p.get("issuer_id"))
        if action == "new":
            return self.choices(actor, self.b.draft(actor, request_key=update.get("request_key")))
        if action == "approved_issue":
            return self.order_screen(actor, self.b.approved_order(actor, p.get("reference")))
        if action in ("price","text","open","confirm","cancel_bill","copy","choices","manual_receipt",
                      "attach","release","mock_email","reconcile_payment","simulate_paid"):
            if not self.b.browser_demo and action in ("attach", "release", "mock_email"):
                raise Denied("Действие имитатора недоступно")
            if action in ("manual_receipt","attach","release","mock_email","reconcile_payment","simulate_paid"):
                if not self.can_reconcile(actor):
                    raise Denied("Нет доступа к сверке")
            elif action in ("open", "cancel_bill"):
                if not self.can_view_all(actor) and not issuer:
                    raise Denied("Нет доступа к счетам")
            elif not issuer:
                raise Denied("Выставление ссылок отключено")
            if action == "text" and not p.get("order_id"):
                return self.choices(actor, self.b.draft(actor, request_key=update.get("request_key")), "Выберите сумму кнопкой")
            order_id = need_id(p.get("order_id"))
            order, attempts = self.b.details(actor, order_id)
            paid_attempt_id = p.get("paid_attempt_id") if action in ("open", "reconcile_payment") else None
            if paid_attempt_id is not None:
                if not self.can_reconcile(actor):
                    raise Denied("Нет доступа к сверке")
                paid_attempt_id = need_id(paid_attempt_id)
            if action in ("price","text","confirm","choices","copy") and order["trainer"] != actor:
                raise Denied("Доступ к этому заказу закрыт")
            if action in ("price","text","choices"):
                self.b.require_issuance()
                if order["approval_ref"] is not None:
                    raise Denied("Сумма согласованного счёта задана при согласовании")
                variant = p.get("variant")
                if action != "price" or type(variant) is not str or variant not in self.b.prices:
                    return self.choices(actor, order_id, "" if action=="choices" else "Выберите сумму кнопкой")
                self.b.choose(actor,order_id,p["variant"],p.get("note",""))
            if action == "open" and p.get("refresh") and hasattr(self.b, "refresh"):
                self.b.refresh(actor, order, attempts, need_id(p["refresh"]))
            if action == "simulate_paid":
                self.b.simulate_payment(actor, order_id, p.get("number"))
            if action == "confirm":
                self.b.confirm(actor,order_id,p.get("generation",0))
            if action == "cancel_bill":
                if not hasattr(self.b, "request_cancel"):
                    raise Denied("Отмена недоступна")
                self.b.request_cancel(actor, order, attempts, p.get("cancel_target"))
            if action in ("attach","release"):
                self.b.reconcile(order_id,action,p.get("number",""), expected_attempt_id=p.get("expected_attempt_id"))
            if action == "reconcile_payment":
                paid = next((a for a in attempts if a["state"] == "paid"
                             and paid_attempt_id in (None, a["id"])), None)
                if (self.b.is_demo or not paid or paid["number"] != p.get("number")
                        or paid["paid_at"] is not None):
                    raise Denied("Сверка даты недоступна для этого счёта")
                self.b.reconcile_payment(actor, paid["number"], p.get("amount"), p.get("paid_at"))
            if action in ("manual_receipt","mock_email"):
                if action == "manual_receipt" and hasattr(self.b, "manual_receipt"):
                    self.b.manual_receipt(actor, order_id, need_id(p.get("attempt_id")),
                                          p.get("previous_receipt"), p.get("result"))
                else:
                    self.admin_action(order_id,action,p)
                if action == "manual_receipt":
                    paid_attempt_id = p.get("attempt_id")
            if action == "open" and order["amount"] is None:
                if issuer and order["trainer"] == actor:
                    self.b.require_issuance()
                    return self.choices(actor, order_id)
                raise Denied("Выставление ссылок отключено")
            target = p.get("cancel_target") if action == "open" else None
            result = self.order_screen(actor, order_id, paid_attempt_id=paid_attempt_id, cancel_target=target)
            origin = {key: p[key] for key in LIST_ORIGIN_KEYS if key in p}
            for option in result["buttons"]:
                if option["action"] == "orders":
                    option["params"].update({k.removeprefix("list_"): v for k, v in origin.items()})
                elif origin:
                    option["params"].update(origin)
            if action == "copy":
                if not result["order"]["can_copy"]:
                    raise ValueError("Ссылка недоступна")
                result["copy"] = result["order"]["url"]
            return result
        raise Denied("Команда недоступна")

    def issuer_access(self):
        issuers, revision = self.b.issuer_snapshot()
        roles = self.role_names()
        roles[self.b.staff.trainer] = "Менеджер"
        active = [uid for uid, enabled in issuers.items() if enabled]
        staff = dict.fromkeys((*roles, *active))
        if self.b.browser_demo:
            staff.pop(SIM, None)
        options = []
        for user_id in staff:
            enabled = issuers.get(user_id, False)
            name = roles.get(user_id, f"ID {user_id}")
            verb = "Отключить" if enabled else "Разрешить"
            options.append(button(f"{verb} · {name}", "set_issuer",
                                  {"user_id":user_id, "enabled":not enabled, "revision":revision}))
        options.append(button("Разрешить по Telegram ID", "set_issuer", {"enabled":True, "revision":revision},
                              fields=[field("user_id","Telegram ID сотрудника",required=True)]))
        names = [roles.get(uid, f"ID {uid}") for uid in active]
        return screen("Кто может выставлять ссылки",
                      ["Сейчас могут: " + (", ".join(names) if names else "никто")], options,
                      demo_staff=[uid for uid in active if uid not in roles],
                      issuer_count=len(active), issuer_revision=revision)

    def home(self, actor):
        if self.b.browser_demo and actor == SIM:
            return self.sim_home()
        issuer = self.b.issuer_status(actor)
        options = []
        message = []
        approval = self.b.approved_issue
        if issuer and not self.b.issuance_paused:
            options.append(button("Новый счёт", "new"))
        elif issuer and approval is not None and approval.issuer_id == actor and not approval.is_expired(self.b.clock()):
            options.append(button(f"Согласованный счёт · {rubles(approval.amount)}", "approved_issue",
                                  {"reference": approval.reference}))
            message.append("Согласована одна попытка выставления этого счёта.")
        elif issuer:
            message.append("Выставление счетов приостановлено до сверки.")
        if self.can_view_all(actor):
            options.append(button("Все счета", "orders"))
        elif issuer:
            now = self.b.clock()
            recent = [order_button(row, now, {}) for row in self.b.orders(actor, limit=3)]
            options.extend(recent)
            if recent:
                message.append("Последние счета")
            elif not self.b.issuance_paused:
                message.append("Выберите сумму в новом счёте, чтобы получить первую ссылку на оплату.")
            options.append(button("Мои счета", "orders"))
        if self.can_report(actor):
            options.append(button(REPORT_LABEL, "report"))
        if actor == self.b.staff.owner:
            if hasattr(self.b.staff, "roles"):
                options.append(button("Сотрудники", "employees"))
            else:
                options.append(button("Кто может выставлять ссылки", "issuer_access"))
        if not options:
            return access_request(actor)
        return screen("Счета за занятия", message, options, trainer_home=bool(issuer and not self.can_reconcile(actor)))

    def sim_home(self):
        with connection(self.b.path) as db:
            bills = db.execute("""SELECT b.number,b.status,o.id AS order_id,o.amount FROM sim_bills b
                JOIN sim_requests r ON r.id=b.request_id JOIN attempts a ON a.id=r.attempt_id
                JOIN orders o ON o.id=a.order_id ORDER BY r.id DESC""").fetchall()
            mode = db.execute("SELECT fault FROM sim_settings").fetchone()[0]
        options = [button(f"{r['number']} · {order_number(r['order_id'])} · {rubles(r['amount'])}",
                          "sim_bill",{"number":r["number"]}) for r in bills]
        options.extend(button(label,"set_fault",{"fault":value}) for value,label in FAULTS.items())
        return screen("Имитатор LIFE PAY",
                      ["Выберите счёт или поведение следующего запроса создания.",
                       "Следующий ответ: "+FAULTS[mode]], options)

    def choices(self, actor, order_id, message=""):
        order, _ = self.b.details(actor, order_id)
        options = [button(rubles(amount),"price",{"order_id":order_id,"variant":variant},
                          fields=[field("note","Пометка о занятии",placeholder="По желанию")])
                   for variant,amount in self.b.prices.items()]
        return screen("Новый счёт",[x for x in (message,order["description"],"Выберите сумму.") if x],
                      options,order={"id":order_id})

    def manager_breakdown(self, actor, month, page):
        page, pages, groups = self.b.manager_totals(actor, month, page)
        year, m = map(int, month.split("-"))
        lines, controls = [], []
        for group in groups:
            label = group["label"]
            suffix = " · итог неполный" if group["partial"] else ""
            lines.append(f"{label}\nОплат — {group['paid']} · {rubles(group['amount'])}{suffix}")
            controls.append(button(label, "report", {"month": month, "issuer_id": group["id"]}))
        if not groups:
            lines.append("За месяц нет счетов и назначенных менеджеров.")
        if pages > 1:
            controls.append([button(label, "report", {"month": month, "manager_page": dest})
                             for label, dest in (("‹ Назад", page-1), ("Дальше ›", page+1)) if 0 <= dest < pages])
        controls.append(button("Все менеджеры", "report", {"month": month}))
        return screen(f"По менеджерам · {MONTHS[m-1]} {year}", lines, controls, report_month=month)

    def period_picker(self, action, params, target="report"):
        current = datetime.fromtimestamp(self.b.clock(), MOSCOW)
        month = params.get("month", current.strftime("%Y-%m"))
        if not isinstance(month, str) or not re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", month):
            raise ValueError("Некорректный месяц")
        year = params.get("year", int(month[:4]))
        if type(year) is not int or not 1 <= year <= 9999:
            raise ValueError("Некорректный год")
        is_orders = target == "orders"
        filters = {"issuer_id": params["issuer_id"]} if "issuer_id" in params else {}
        origin = {**filters, "page": params.get("page", 0)}
        if not is_orders or "month" in params:
            origin["month"] = month
        picker = {**origin, **({"scope": "orders"} if is_orders else {})}
        calendar = {**picker, "year": year}
        if params.get("legend"):
            scope = "выставления счёта" if is_orders else "оплаты по Москве"
            part = "года" if action == "pick_year" else "месяца"
            return screen("Выбор " + part, [
                f"Здесь выбирают период {scope}. Сначала выберите год, затем месяц.",
                "«Все месяцы» снимает только фильтр по месяцу." if is_orders else
                "Если счёт выставили в одном месяце, а оплатили в другом, сумма войдёт в месяц оплаты."],
                [button("К выбору " + part, action, {k: v for k, v in params.items() if k != "legend"})])
        if action == "pick_month":
            choices = []
            for i, label in enumerate(MONTHS, 1):
                period = f"{year:04d}-{i:02d}"
                choices.append(button(label, target, {**filters, "month":period}, selected=period == origin.get("month")))
            controls = [button("Изменить год", "pick_year", calendar)]
            if is_orders and "month" in origin:
                controls.append(button("Все месяцы", "orders", filters))
            controls.append(button(HELP, action, {**calendar, "legend": True}))
            controls.append(button("К списку счетов" if is_orders else "К отчёту", target, origin))
            title = "Месяц выставления" if is_orders else "Месяц отчёта"
            return screen(f"{title} · {year}", [], choices + controls, period_choices=len(choices))

        first = params.get("first", max(1, min(year-4, 9994)))
        if type(first) is not int or not 1 <= first <= 9994:
            raise ValueError("Некорректный диапазон лет")
        choices = [button(str(y), "pick_month", {**picker, "year":y}, selected=y == year)
                   for y in range(first, first+6)]
        controls = []
        if first > 1:
            controls.append(button("‹ Раньше", "pick_year", {**calendar, "first":max(1, first-6)}))
        if first < 9994:
            controls.append(button("Позже ›", "pick_year", {**calendar, "first":min(9994, first+6)}))
        controls.append(button(HELP, action, {**calendar, "first": first, "legend": True}))
        controls.append(button("К месяцам", "pick_month", calendar))
        return screen("Год выставления" if is_orders else "Год отчёта", [], choices + controls, period_choices=len(choices))

    def order_manager_picker(self, actor, params):
        month, selected = params.get("month"), params.get("issuer_id")
        page, pages, total, members = self.b.order_managers(actor, month, params["manager_page"], selected)
        period = {"month": month} if month else {}
        origin = {k: v for k, v in params.items() if k != "manager_page"}
        options = []
        for uid, name, count in [(None, "Все менеджеры", total), *members]:
            label = ("✓ " if uid == selected else "") + f"{name} ({count})"
            target = {**period, "issuer_id": uid} if uid is not None else period
            options.append(button(label, "orders", target))
        if pages > 1:
            options.append([button(label, "orders", {**origin, "manager_page": dest})
                            for label, dest in ((f"‹ Стр. {page}", page-1), (f"Стр. {page+2} ›", page+1))
                            if 0 <= dest < pages])
        options.append(button("‹ Назад", "orders", origin))
        return screen("Выберите менеджера", ["В скобках — число счетов за выбранный период."],
                      options, order_list=True)

    def order_list(self, actor, month, page, issuer_id=None):
        scope = {"issuer_id": issuer_id} if issuer_id is not None else {}
        result = self.b.order_page(actor, month, page, **scope)
        page, count = result["page"], result["count"]
        filters = {**scope, **({"month": month} if month else {})}
        location = {**filters, "page": page}
        period = f"{MONTHS[int(month[5:])-1]} {month[:4]}" if month else "Все месяцы"
        options = [button(f"{period} ▾", "pick_month", {**location, "scope": "orders"})]
        if self.can_filter_managers(actor):
            name = self.b.staff.order_label(issuer_id) if issuer_id is not None else "Все менеджеры"
            options.append(button(f"{name} ▾", "orders", {**location, "manager_page": 0}))
        origin = {"list_" + k: v for k, v in location.items()}
        now = self.b.clock()
        for row in result["rows"]:
            options.append(order_button(row, now, origin))
        first = page * ORDER_PAGE_SIZE + 1
        last = first + len(result["rows"]) - 1
        if page > 0:
            options.append(button(f"‹ Стр. {page}", "orders", {**filters, "page": page-1}))
        if page + 1 < result["pages"]:
            options.append(button(f"Стр. {page+2} ›", "orders", {**filters, "page": page+1}))
        if count:
            caption = f"{first}–{last} из {count}" if result["pages"] > 1 else f"Счетов: {count}"
        else:
            caption = "За этот месяц счетов нет." if month else "Пока нет счетов."
        options.append(button(HELP, "orders", {**location, "legend":True}))
        options.append(button("В меню", "home"))
        title = "Все счета" if self.can_view_all(actor) else "Мои счета"
        return screen(title, [caption], options, order_list=True, list_page=page)

    def order_screen(self, actor, order_id, *, paid_attempt_id=None, cancel_target=None):
        order, history = self.b.details(actor, order_id)
        # Preserve evidence if a previously closed attempt is confirmed late.
        active = next((a for a in history if a["active"]), None)
        paid_attempts = [a for a in history if a["state"] == "paid"]
        paid = next((a for a in paid_attempts if paid_attempt_id in (None, a["id"])), None)
        if paid_attempt_id is not None and paid is None:
            raise Denied("Оплаченная попытка недоступна")
        a = paid or active or (history[0] if order["approval_ref"] is not None and history else None)
        state = a["state"] if a else "draft"
        ref = {"order_id":order_id}
        title = f"{order_number(order_id)} · {rubles(order['amount'])}"
        target = self.b.cancel_target(actor, order, history) if hasattr(self.b, "cancel_target") else None
        if cancel_target is not None and cancel_target == target:
            lines = [f"Номер LIFE PAY · {target['number']}", f"Сотрудник · ID {order['trainer']}",
                     "", "Отменить счёт? После отмены оплатить по ссылке будет нельзя."]
            return screen(title, lines, [button(CANCEL_LABEL, "cancel_bill", dict(ref, cancel_target=target)),
                                         button("‹ Назад", "open", ref)],
                          order={"id": order_id}, cancel_target=target)
        now = self.b.clock()
        mark = status_mark(a, now) if a else ORDER_MARKS["draft"]
        status = mark[1] if a else STATE["draft"]
        lines = [] if status == ORDER_MARKS["expired"][1] else ["Оплата: " + status]
        if self.can_filter_managers(actor):
            lines.append("Менеджер · " + self.b.staff.order_label(order["trainer"]))
        if a and a.get("cancel_requested") and state in ("review", "unknown"):
            lines.append("Отмена не подтверждена. Обновите статус перед дальнейшими действиями.")
        if order["note"]:
            lines.append("Пометка: " + order["note"])
        if a:
            lines.append(" · ".join(bill_dates(a)))
            if a["number"] and self.can_view_all(actor):
                lines.append("Номер LIFE PAY: "+a["number"])
            if a["code"] is not None and self.can_reconcile(actor):
                lines.append(f"Код статуса: {a['code']}")
            if now >= a["expires"] and state != "paid":
                lines.append("Срок ссылки истёк. Проверьте результат оплаты.")
            if state=="paid" or a["receipt"]!="pending":
                lines.append("Чек сверен" if a["receipt"] == "manual_ok" and hasattr(self.b.staff, "roles")
                             else "Чек: "+RECEIPTS[a["receipt"]])
            if a["url"] and self.can_reconcile(actor):
                lines.append("Ссылка: "+DELIVERY[a["delivery"]])
        if len(history)>1:
            for old in history:
                if not a or old["id"] != a["id"]:
                    lines.append(f"Попытка {old['id']} · {old['number'] or 'номер неизвестен'} · "
                                 + status_mark(old, now)[1])
        options = []
        active_link = bool(a and a["url"] and state=="waiting" and now < a["expires"])
        own_issuer = order["trainer"] == actor and self.b.issuer_status(actor)
        issuing = own_issuer and self.b.can_issue_order(actor, order)
        can_copy = bool(active_link and own_issuer and (not self.b.issuance_paused or issuing))
        admin_link = active_link and not hasattr(self.b.staff, "roles") and self.can_reconcile(actor) and not self.b.issuance_paused
        confirmation = False
        if actor == order["trainer"]:
            if not a and issuing:
                if order["approval_ref"] is not None and self.b.approved_issue.is_expired(self.b.clock()):
                    lines.append("Срок согласованной выдачи истёк.")
                elif not valid_invoice_description(order["description"]):
                    lines.insert(0, "Назначение не помещается в подтверждение. Создайте новый счёт.")
                else:
                    generation = history[0]["id"] if history else 0
                    options.append(button(CONFIRM_LABEL,"confirm",{**ref,"generation":generation}))
                    confirmation = True
            if can_copy:
                options.append(button("Скопировать ссылку","copy",ref,copy=True))
        can_refresh = actor == order["trainer"] and state != "paid"
        if a and hasattr(self.b, "can_refresh"):
            can_refresh = self.b.can_refresh(actor, order, a)
        local_refresh = not own_issuer and self.can_view_all(actor) and (
            not a or (not a["number"] and hasattr(self.b, "issue_in_progress")
                      and self.b.issue_in_progress(order, a)))
        if a and can_refresh:
            options.append(button("Обновить статус", "open", {**ref, "refresh": a["id"]}))
        elif local_refresh:
            options.append(button("Обновить статус", "open", ref))
        if target:
            options.append(button(CANCEL_OFFER_LABEL, "open", dict(ref, cancel_target=target)))
        if self.can_reconcile(actor) and a:
            if self.b.rehearsal and admin_link:
                options.append(button("Имитировать оплату", "simulate_paid", {**ref, "number": a["number"]}))
            if state == "paid":
                receipt_ref = {**ref,"attempt_id":a["id"],"previous_receipt":a["receipt"]}
                options.extend(button(label, "manual_receipt", {**receipt_ref, "result": result})
                               for result, label in RECEIPT_LABELS.items())
                for other in paid_attempts:
                    if other["id"] != a["id"]:
                        number = other["number"] or f"попытка №{other['id']}"
                        options.append(button(f"Чек · {number}", "open", {**ref, "paid_attempt_id": other["id"]}))
            elif self.b.browser_demo:
                options.extend([button("Привязать проверенный номер","attach",{**ref, "expected_attempt_id": a["id"]},fields=[
                    field("number","Номер по истории имитатора",required=True)]),
                    button("Подтвердить отсутствие доступного к оплате счёта","release",{**ref, "expected_attempt_id": a["id"]})])
            if not self.b.is_demo and state == "paid" and a["number"] and a["paid_at"] is None:
                created, confirmed = a["created_at"], a["confirmed_at"]
                same_month = (created is not None and confirmed is not None and created <= confirmed
                              and datetime.fromtimestamp(created, MOSCOW).strftime("%Y-%m")
                              == datetime.fromtimestamp(confirmed, MOSCOW).strftime("%Y-%m"))
                lines.append("Дату платежа можно уточнить в кабинете LIFE PAY." if same_month else
                             "Месяц платежа требует сверки в кабинете LIFE PAY.")
                payment_ref = {**ref, "number": a["number"]}
                if paid_attempt_id is not None:
                    payment_ref["paid_attempt_id"] = paid_attempt_id
                options.append(button("Сверить дату платежа", "reconcile_payment", payment_ref, fields=[
                                          field("amount", "Сумма в рублях, например 340.00", required=True),
                                          field("paid_at", "Дата и время с часовым поясом, например 2026-11-28T17:15:00+03:00", required=True)]))
            if self.b.browser_demo and admin_link and a["delivery"]=="manual":
                options.append(button("Имитировать отправку письма","mock_email",ref))
        options.append(button("К списку счетов","orders"))
        public = {"id":order_id,"amount_kopecks":order["amount"],"state":state,
                  "number":a["number"] if a else None,"can_copy":can_copy,
                  "url":a["url"] if admin_link or can_copy else None,
                  "receipt":a["receipt"] if a else "pending",
                  "delivery":a["delivery"] if a else None}
        if confirmation:
            lines.insert(0, order["description"])
        else:
            lines.append(order["description"])
        return screen(title, lines, options, order=public, invoice_confirmation=confirmation,
                      order_mark=mark, cancel_pending=bool(a and a.get("cancel_requested") and state in ("review", "unknown")),
                      paid_attempt_id=paid_attempt_id, cancel_offer=target, local_refresh=local_refresh)

    def admin_action(self, order_id, action, p):
        with connection(self.b.path,write=True) as db:
            if action=="manual_receipt":
                if p.get("result") not in ("manual_ok","problem"):
                    raise ValueError("Выберите результат сверки")
                if self.b.browser_demo and "attempt_id" not in p:
                    paid = db.execute("SELECT id FROM attempts WHERE order_id=? AND state='paid' LIMIT 2",
                                      (order_id,)).fetchall()
                    current = paid[0] if len(paid) == 1 else None
                else:
                    previous = p.get("previous_receipt")
                    if not isinstance(previous, str) or previous not in RECEIPTS:
                        raise ValueError("Откройте счёт для сверки снова")
                    current = db.execute("""SELECT id FROM attempts WHERE order_id=? AND id=?
                        AND state='paid' AND receipt=?""",
                        (order_id, need_id(p.get("attempt_id")), previous)).fetchone()
                if not current:
                    raise ValueError("Данные чека изменились. Откройте счёт для сверки снова")
                cursor = db.execute("UPDATE attempts SET receipt=? WHERE id=?", (p["result"], current["id"]))
            else:
                cursor = db.execute("""UPDATE attempts SET delivery=CASE WHEN delivery='manual'
                    THEN 'queued' ELSE delivery END WHERE order_id=? AND active=1 AND url IS NOT NULL
                    AND state='waiting' AND expires>?""", (order_id,self.b.clock()))
            if not cursor.rowcount:
                raise ValueError("Действие недоступно в этом состоянии")

    def sim_action(self, action, p):
        if action == "set_fault":
            if p.get("fault") not in FAULTS:
                raise ValueError("Неизвестный режим")
            with connection(self.b.path, write=True) as db:
                db.execute("UPDATE sim_settings SET fault=?", (p["fault"],))
            return self.home(SIM)
        number = p.get("number")
        if action == "receipt_event" and number is None:
            transaction = p.get("lifepay_transaction")
            if isinstance(transaction, dict):
                number = transaction.get("number")
        if not isinstance(number,str):
            # Missing/malformed synthetic fiscal event has no authority.
            if action == "receipt_event":
                return self.home(SIM)
            raise ValueError("Укажите номер счёта")
        if action == "status":
            code = p.get("code")
            if type(code) is not int or not 0 <= code <= 999:
                raise ValueError("Некорректный статус")
            date = payment_time(p["paid_at"]) if p.get("paid_at") and code==10 else None
            self.b.provider.set_status(number,code,date)
            if p.get("notify",True):
                if code == 10:
                    self.b.record_sim_notification(self.b.provider.notification(number))
                self.b.poll(number)
        if action == "network":
            with connection(self.b.path,write=True) as db:
                db.execute("UPDATE sim_bills SET unreachable=? WHERE number=?",
                           (int(p.get("offline") is True),number))
        if action == "webhook":
            event = self.b.provider.notification(number) if len(p) == 1 else p
            self.b.record_sim_notification(event)
            self.b.payment_webhook(number,p.get("type","payment"),p.get("amount"))
        if action == "receipt_event":
            self.b.receipt_event(number,p)
        if action == "delivered":
            with connection(self.b.path,write=True) as db:
                db.execute("UPDATE attempts SET delivery='delivered' WHERE number=? AND delivery='queued'",
                           (number,))
        with connection(self.b.path) as db:
            row = db.execute("""SELECT b.*,o.amount,a.id AS attempt_id FROM sim_bills b
                JOIN sim_requests r ON r.id=b.request_id JOIN attempts a ON a.id=r.attempt_id
                JOIN orders o ON o.id=a.order_id WHERE b.number=?""", (number,)).fetchone()
        if row is None:
            if action in ("receipt_event","webhook"):
                return self.home(SIM)
            raise ValueError("Неизвестный номер")
        ref = {"number":number}
        date = datetime.fromtimestamp(self.b.clock(),MOSCOW).strftime("%Y-%m-%dT%H:%M:%S")
        payment_fields = [field("paid_at","Дата платежа по Москве","datetime-local",value=date,
                                step=1,required=True)]
        options = [button("Подтвердить оплату","status",{**ref,"code":10},fields=payment_fields),
                   button("Оплатить, уведомление позже","status",{**ref,"code":10,"notify":False},
                          fields=payment_fields)]
        options.extend(button(label,"status",{**ref,"code":code}) for label,code in
                       (("Ожидает оплаты",0),("В обработке",15),("Неуспешно",20),
                        ("Отмена",30),("Неизвестный статус",99)))
        options.extend([button("Доставить уведомление","webhook",ref),
                        button("Чек с полными реквизитами","receipt_event",
                               {**ref,"status":"printed","verified":True,"type":"payment","command":"fiscalPrint",
                                "purchase_amount":str(row["amount"] // 100),
                                "lifepay_transaction":{"number":number},
                                "fiscal_data":{"fnSn":"100","fdNum":str(row["attempt_id"]),"fdValue":"300"}}),
                        button("Чек без номера платежа","receipt_event",
                               {**ref,"status":"printed","verified":True}),
                        button("Подтвердить доставку письма","delivered",ref),
                        button("Восстановить связь" if row["unreachable"] else "Имитировать ошибку связи",
                               "network",{**ref,"offline":not bool(row["unreachable"])}),
                        button("К списку имитатора","home")])
        return screen(number,[f"Статус в имитаторе: {row['status']}",
                              "Связь: "+("ошибка" if row["unreachable"] else "доступна")],options)
