"""Order and payment records used inside one YDB transaction. No network effects."""
from collections import Counter
from datetime import datetime

from billing import (Billing, Denied, ORDER_PAGE_SIZE, REPORT_PAGE_SIZE, format_report, month_bounds, page_bounds,
                     api_amount, issued_bill, matches_amount, valid_invoice_description, zoned_timestamp)
from simulator import MOSCOW
from employees import Employees
from invoice_store import key
from cloud_state import StateUnavailable


def sequence(number):
    return f"{number:020d}"


def month_of(stamp):
    return datetime.fromtimestamp(stamp, MOSCOW).strftime("%Y-%m")


def schedule_key(attempt):
    return f"{int(attempt['next_poll'] * 1000000):020d}:{sequence(attempt['id'])}"


def queue(attempt):
    if not attempt["number"] or attempt["contract_conflict"]:
        return None
    if attempt["state"] != "paid":
        return "status"
    if attempt["paid_at"] is None and attempt["code"] == 10:
        return "history"


def periods(a):
    issue = a["issued_at"] or a["created_at"]
    result = {month_of(issue)} if issue else set()
    if a["state"] == "paid" and a["paid_at"]:
        result.add(month_of(a["paid_at"]))
    if (not issue or (a["state"] == "paid" and not a["paid_at"]) or
            (a["active"] and a["state"] in ("review", "unknown") and a["code"] not in (0, 15))):
        result.add("unresolved")
    return result


class RowBilling:
    browser_demo = is_demo = rehearsal = False
    require_issuance = Billing.require_issuance
    can_issue_order = Billing.can_issue_order

    def __init__(self, unit, config, clock):
        self.db, self.clock = unit, clock
        self.staff = Employees(unit, config.staff.owner, clock)
        self.approved_issue = config.approved_issue
        self.issuance_paused = config.issuance_paused
        self.prices = {f"rubles-{n}": n * 100 for n in config.invoice.prices_rubles}
        self.description, self.ttl = config.invoice.description, config.ttl
        self.effect = None

    def issuer_status(self, actor):
        return actor in self.staff.issuers

    def can_reconcile(self, actor):
        return actor is not None and actor in (self.staff.owner, self.staff.manager)

    def require_issuer(self, actor):
        if not self.issuer_status(actor):
            raise Denied("Выставление ссылок отключено")

    def check_approval(self, *, bind=False):
        approval = self.approved_issue
        ref = approval.reference
        record, index = key("approvals", "ref", ref), key("refs", "approval", ref)
        self.db.prefetch(record, index)
        bound, oid = self.db.get(*record), self.db.get(*index)
        terms = [approval.issuer_id, approval.amount, approval.deadline]
        if bind and bound is None and oid is None:
            self.db.put(*record, {"terms": terms, "order_id": None})
        elif bound != {"terms": terms, "order_id": oid}:
            raise StateUnavailable("Не подтверждены условия или заказ согласования")

    def _report_rows(self, month):
        start, end = month_bounds(month)
        now = self.clock()
        rows = dict(self.db.scan("reports", month))
        rows.update(self.db.scan("reports", "unresolved"))
        listed = []
        for a in rows.values():
            issue = a["issued_at"] or a["created_at"]
            paid, confirmed = a["paid_at"], a["confirmed_at"]
            settled = a["state"] == "paid"
            counted = settled and (start <= paid < end if paid is not None else
                                   issue is not None and confirmed is not None and start <= issue <= confirmed < end)
            undated = settled and paid is None and not counted and (
                (issue is not None and confirmed is not None and confirmed < issue)
                or ((confirmed is None or confirmed >= start) and (issue is None or issue < end)))
            disputed = (a["active"] and a["state"] in ("review", "unknown") and a["code"] not in (0, 15)
                        and now >= start and (issue is None or issue < end))
            if (counted or undated or disputed or (issue is not None and start <= issue < end)
                    or (not issue and not paid and not confirmed and now >= start)):
                listed.append(dict(a, counted=counted, undated=undated, disputed=disputed))
        # Older report indexes contain an order reference but no author. Read in batches,
        # without rewriting history or attributing a sale to the current roster.
        missing = sorted({a["order_id"] for a in listed if "trainer" not in a})
        for i in range(0, len(missing), 50):
            self.db.prefetch(*(key("orders", "id", oid) for oid in missing[i:i+50]))
        for a in listed:
            if "trainer" not in a:
                order = self.db.get("orders", "id", a["order_id"])
                a["trainer"] = order and order.get("trainer")
            if type(a["trainer"]) is not int or not 0 < a["trainer"] < 2**52:
                raise StateUnavailable("Не подтверждён автор счёта")
        return listed

    def manager_totals(self, actor, month, page):
        if not self.can_reconcile(actor):
            raise Denied()
        totals = {uid: {"amount": 0, "paid": 0, "partial": False} for uid in self.staff.issuers}
        for a in self._report_rows(month):
            group = totals.setdefault(a["trainer"], {"amount": 0, "paid": 0, "partial": False})
            if a["counted"]:
                group["paid"] += 1
                group["amount"] += a["amount"]
            if a["undated"] or a["disputed"]:
                group["partial"] = True
        page, pages, window = page_bounds(page, len(totals), 8)
        members = list(totals)[window]
        self.db.prefetch(*(key("access", "former", uid) for uid in members if uid not in self.staff.issuers))
        return page, pages, [dict(totals[uid], id=uid, label=self.staff.report_label(uid)) for uid in members]

    def monthly_report(self, month, page=0, *, actor, issuer_id=None):
        if not self.can_reconcile(actor):
            self.require_issuer(actor)
            if issuer_id is not None and issuer_id != actor:
                raise Denied()
            issuer_id = actor
        listed = self._report_rows(month)
        if issuer_id is not None:
            listed = [a for a in listed if a["trainer"] == issuer_id]
        listed.sort(key=lambda r: (r["issued_at"] or r["created_at"] or r["paid_at"] or
                                    r["confirmed_at"] or 0, r["id"]), reverse=True)
        counts = Counter(a["order_id"] for a in listed)
        page, pages, window = page_bounds(page, len(listed), REPORT_PAGE_SIZE)
        summary = {"n": len(listed), "undated": sum(a["undated"] for a in listed),
                   "disputed": sum(a["disputed"] for a in listed)}
        paid = [a for a in listed if a["counted"]]
        result = format_report("менеджеров" if issuer_id is None else None, *map(int, month.split("-")), self.clock(),
                               sum(a["amount"] for a in paid), summary,
                               [dict(a, attempts_in_list=counts[a["order_id"]]) for a in listed[window]], page, pages)
        if issuer_id is not None:
            title = self.staff.report_label(issuer_id) if self.can_reconcile(actor) else "Мои оплаты"
            result["summary"] = title + "\n" + result["summary"]
        result["summary"] += f"\nОплат за месяц — {len(paid)}"
        return result

    def counter(self, name):
        return self.read_counter(self.db, name)

    @staticmethod
    def read_counter(db, name):
        value = db.get("control", "counter", name)
        if type(value) is not int or not 0 <= value < 2**63 - 1:
            raise StateUnavailable("Не подтверждена последовательность номеров")
        return value

    def allocate(self, name):
        value = self.counter(name) + 1
        self.db.put("control", "counter", name, value)
        return value

    def draft(self, trainer, request_key=None):
        self.require_issuance()
        self.require_issuer(trainer)
        return self.new_order(trainer, request_key=request_key)

    def approved_order(self, trainer, reference):
        approval = self.approved_issue
        self.require_issuer(trainer)
        if not approval or (trainer, reference) != (approval.issuer_id, approval.reference):
            raise Denied("Выдача не согласована")
        return self.new_order(trainer, approval=approval)

    def new_order(self, trainer, *, request_key=None, approval=None):
        ref = approval.reference if approval else None
        index = key("refs", "approval" if approval else f"draft:{trainer}", ref or request_key)
        existing = self.db.get(*index) if ref or request_key else None
        if existing:
            order, _ = self.details(trainer, existing)
            if not self.can_issue_order(trainer, order):
                raise Denied("Условия изменились")
            return existing
        if approval and approval.is_expired(self.clock()):
            raise Denied("Срок согласования истёк")
        oid = self.allocate("order")
        if self.db.get("orders", "id", oid) is not None:
            raise StateUnavailable("Номер заказа уже занят")
        self.save_order(dict(id=oid, trainer=trainer, amount=approval.amount if approval else None,
                             description=self.description, note="", request_key=request_key,
                             drafted_at=int(self.clock()), approval_ref=ref))
        if ref or request_key:
            self.db.put(*index, oid)
        if approval:
            # Keep the original order even if the secondary index is lost.
            bound = self.db.get("approvals", "ref", ref)
            self.db.put("approvals", "ref", ref, dict(bound, order_id=oid))
        return oid

    def choose(self, trainer, oid, variant, note):
        self.require_issuance()
        self.require_issuer(trainer)
        order, _ = self.details(trainer, oid)
        if (order["trainer"] != trainer or order["approval_ref"] or not isinstance(note, str)
                or len(note) > 80 or order["amount"] not in (None, self.prices[variant])):
            raise Denied("Нельзя менять этот заказ")
        if order["amount"] is None:
            self.save_order(dict(order, amount=self.prices[variant], note=note.strip()))

    def can_view_all(self, actor):
        return self.can_reconcile(actor)

    def can_view_order(self, actor, order):
        return actor == order["trainer"] or self.can_view_all(actor)

    def details(self, actor, order_id):
        order = self.db.get("orders", "id", order_id)
        if order is None or not self.can_view_order(actor, order):
            raise Denied("Нет доступа к заказу")
        attempts = [a for _, a in self.db.scan("attempts", order_id)]
        return order, attempts[::-1]

    def save_order(self, order):
        oid = order["id"]
        self.db.put("orders", "id", oid, order)
        if order["amount"] is None:
            return
        _, history = self.details(order["trainer"], oid)
        latest = next((a for a in history if a["state"] == "paid"),
                      next((a for a in history if a["active"]), {}))
        brief = {name: latest.get(name) for name in ("state", "code", "expires", "issued_at", "created_at", "paid_at", "number")}
        brief.update({k: order[k] for k in ("id", "amount", "note", "trainer", "drafted_at")})
        for owner in ("all", order["trainer"]):
            self.db.put("orders", owner, sequence(2**63 - oid), brief)

    def orders(self, actor, *, limit=None, issuer_id=None):
        owner = "all" if self.can_view_all(actor) else actor
        if issuer_id is not None:
            if not self.can_view_all(actor) or type(issuer_id) is not int or not 0 < issuer_id < 2**52:
                raise Denied()
            owner = issuer_id
        return [r for _, r in self.db.scan("orders", owner, limit=limit)]

    def _orders_in_month(self, actor, month, issuer_id=None):
        rows = self.orders(actor, issuer_id=issuer_id)
        if month is not None:
            start, end = month_bounds(month)
            rows = [r for r in rows if start <= (r["issued_at"] or r["created_at"] or r["drafted_at"] or 0) < end]
        return rows

    def order_managers(self, actor, month, page, selected):
        if not self.can_view_all(actor):
            raise Denied()
        rows = self._orders_in_month(actor, month)
        counts = Counter(dict.fromkeys(self.staff.issuers, 0))
        counts.update(row["trainer"] for row in rows)
        if selected is not None:
            # Keep a former author selectable after switching to an empty month.
            counts.setdefault(selected, 0)
        page, pages, window = page_bounds(page, len(counts), ORDER_PAGE_SIZE)
        members = list(counts)[window]
        self.db.prefetch(*(key("access", "former", uid) for uid in members if uid not in self.staff.issuers))
        return page, pages, len(rows), [(uid, self.staff.order_label(uid), counts[uid]) for uid in members]

    def order_page(self, actor, month=None, page=0, *, issuer_id=None):
        rows = self._orders_in_month(actor, month, issuer_id)
        page, pages, window = page_bounds(page, len(rows), ORDER_PAGE_SIZE)
        return dict(rows=rows[window], page=page, pages=pages, count=len(rows))

    def save_attempt(self, order, a):
        idx = sequence(a["id"])
        old = self.db.get("attempts", order["id"], idx)
        if old:
            if queue(old):
                self.db.delete("schedule", queue(old), schedule_key(old))
            for bucket in periods(old):
                self.db.delete("reports", bucket, idx)
        if a["number"]:
            other = self.db.get("refs", "number", a["number"])
            if other and other != [order["id"], a["id"]]:
                raise StateUnavailable("Повтор номера провайдера")
            self.db.put("refs", "number", a["number"], [order["id"], a["id"]])
        self.db.put("attempts", order["id"], idx, a)
        if queue(a):
            self.db.put("schedule", queue(a), schedule_key(a), [order["id"], a["id"]])
        # Membership is fixed at issue time. The old schema indexed only its primary issuer.
        included = a.get("manager_issue", order["trainer"] == self.staff.control.get("legacy_trainer"))
        if included and (a["number"] or a["active"] or a["state"] == "paid"):
            summary = {k: a[k] for k in ("order_id", "id", "number", "state", "code", "active", "created_at",
                                          "issued_at", "paid_at", "confirmed_at", "expires")}
            for bucket in periods(a):
                self.db.put("reports", bucket, idx, dict(summary, amount=order["amount"], trainer=order["trainer"]))
        self.save_order(order)

    def confirm(self, actor, oid, generation=0):
        self.require_issuer(actor)
        order, history = self.details(actor, oid)
        if not self.can_issue_order(actor, order) or not valid_invoice_description(order["description"]):
            raise Denied("Недоступная выдача")
        if not order["amount"] or any(a["active"] or a["state"] == "paid" for a in history):
            return
        if (history and order["approval_ref"]) or generation != (history[0]["id"] if history else 0):
            return
        created = int(self.clock())
        if order["approval_ref"] and self.approved_issue.is_expired(created):
            raise Denied("Срок истёк")
        aid = self.allocate("attempt")
        if history and history[0]["id"] >= aid:
            raise StateUnavailable("Номер попытки уже занят")
        a = dict(id=aid, order_id=oid, manager_issue=True, active=1, number=None, url=None, state="review", code=None,
                 paid_at=None, created_at=created, issued_at=None, confirmed_at=None, notice_paid_at=None,
                 next_poll=0, delay=0, expires=created + self.ttl * 60, receipt="pending", delivery="manual",
                 history_day=None, history_offset=None, contract_conflict=0, status_conflicts=0,
                 receipt_document=None, receipt_signature=None, approval_ref=order["approval_ref"])
        self.save_attempt(order, a)
        self.effect = {"kind": "create", "grant": self.staff.grant(actor), "order_id": oid, "attempt": aid,
                       "payload": {"method": "sbp", "amount": api_amount(order["amount"]),
                                   "description": order["description"], "ttl": self.ttl, "send_sms": False}}

    def created(self, actor, effect, response):
        order, history = self.details(actor, effect["order_id"])
        a = next(a for a in history if a["id"] == effect["attempt"])
        result = issued_bill(response, order["amount"], a["created_at"], self.clock())
        if result is None or a["number"] or self.db.get("refs", "number", result[0]):
            return
        number, url, issued, delay, conflict = result
        if issued:
            a["expires"] = issued + effect["payload"]["ttl"] * 60
        data = response["data"]
        if url and data.get("paymentUrlWeb") and data.get("paymentUrl"):
            a["qr_url"] = data["paymentUrl"]
        a.update(number=number, url=url, issued_at=issued, delay=delay, state="waiting" if url else "review",
                 next_poll=self.clock() + delay, contract_conflict=int(conflict))
        self.save_attempt(order, a)

    def shareable_bill(self, actor, oid, aid):
        if not self.issuer_status(actor):
            return
        order, history = self.details(actor, oid)
        if not self.can_issue_order(actor, order) or any(a["state"] == "paid" for a in history):
            return
        a = next((a for a in history if a["active"]), None)
        if (a and a["id"] == aid and a["state"] == "waiting" and not a.get("cancel_requested")
                and a.get("qr_url") and a["url"] and self.clock() < a["expires"]):
            return dict(amount=order["amount"], web=a["url"], direct=a["qr_url"],
                        start=a["issued_at"] or a["created_at"], expires=a["expires"])

    def cancel_target(self, actor, order, attempts):
        if self.issuance_paused or any(a["state"] == "paid" for a in attempts):
            return None
        a = next((a for a in attempts if a["active"]), None)
        if (not a or a["state"] != "waiting" or not a["number"] or not a["url"]
                or a["contract_conflict"] or a["status_conflicts"] or self.clock() >= a["expires"]
                or a.get("cancel_requested")):
            return None
        revision = None
        if actor != self.staff.owner:
            if actor != order["trainer"] or not self.issuer_status(actor):
                return None
            revision = self.staff.grant(actor)
        return dict(attempt=a["id"], number=a["number"], amount=order["amount"],
                    trainer=order["trainer"], revision=revision)

    def request_cancel(self, actor, order, attempts, target):
        if not target or target != self.cancel_target(actor, order, attempts):
            return  # A newer status or a different actor may have resolved it already.
        # Share the status lease with both the timer and manual refresh.
        check = self.claim_poll("status", order["id"], target["attempt"], for_cancel=True)
        if check:
            self.effect = dict(check, kind="cancel", target=target)

    def claim_cancel(self, actor, effect, result, history):
        order, attempts = self.details(actor, effect["order_id"])
        if result[0] != "waiting" or effect["target"] != self.cancel_target(actor, order, attempts):
            self.finish_poll(effect, result, history)
            return False
        a = next(a for a in attempts if a["id"] == effect["attempt"])
        if a["next_poll"] != effect["row"]["next_poll"] or a["next_poll"] <= self.clock():
            return False
        # Reserve the one POST and retire the link atomically. Older readers
        # also keep a pending bill without a URL in review after rollback.
        a.update(cancel_requested=True, state="review", code=None, url=None)
        a.pop("qr_url", None)
        self.save_attempt(order, a)
        return True

    def can_refresh(self, actor, order, attempt):
        return self.can_view_order(actor, order) and attempt["active"] and queue(attempt) == "status"

    def issue_in_progress(self, order, attempt):
        # A missing number also occurs after a lost response. Only the creating chat
        # can still supply it, and only while it owns this attempt.
        flight = self.db.get("control", "chat", order["trainer"])
        return bool(flight and flight.get("issuing_attempt") == attempt["id"] and flight["until"] > self.clock())

    def refresh(self, actor, order, attempts, attempt_id):
        if not self.can_view_order(actor, order):
            raise Denied("Доступ к счёту закрыт")
        if any(a["active"] and a["id"] == attempt_id for a in attempts):
            self.effect = self.claim_poll("status", order["id"], attempt_id)

    def claim_poll(self, kind, oid, aid, *, for_cancel=False):
        a = self.db.get("attempts", oid, sequence(aid))
        now = self.clock()
        if not a or queue(a) != kind or (a["next_poll"] > now and (not for_cancel or a.get("polling"))):
            return
        order = self.db.get("orders", "id", oid)
        self.db.delete("schedule", kind, schedule_key(a))
        a["next_poll"] = now + 65
        a["polling"] = True
        self.db.put("schedule", kind, schedule_key(a), [oid, aid])
        self.db.put("attempts", oid, sequence(aid), a)
        return dict(kind=kind, attempt=aid, order_id=oid, row=dict(a, amount=order["amount"]))

    def finish_poll(self, effect, result, history):
        oid, aid = effect["order_id"], effect["attempt"]
        a = self.db.get("attempts", oid, sequence(aid))
        if not a or queue(a) != effect["kind"] or a["next_poll"] != effect["row"]["next_poll"]:
            return
        a.pop("polling", None)
        if effect["kind"] == "history":
            if result is None:
                return
            paid, day, offset, retry = result
            a.update(paid_at=paid, history_day=day, history_offset=offset, next_poll=retry)
        else:
            state, code, conflicts, delay, finished, _ = result
            if a.get("cancel_requested") and state == "waiting":
                state = "review"
            a.update(state=state, code=code, status_conflicts=conflicts, delay=delay, next_poll=finished + delay)
            if state == "paid":
                a.update(paid_at=a["notice_paid_at"], confirmed_at=int(finished))
                if history:
                    a["next_poll"] = finished
                if a["receipt_document"] is not None:
                    a["receipt"] = "printed"
        self.save_attempt(self.db.get("orders", "id", oid), a)

    def manual_receipt(self, actor, oid, aid, previous, result):
        if not self.can_reconcile(actor):
            raise Denied("Сверка доступна владельцу и Управляющему")
        order, history = self.details(actor, oid)
        a = next((a for a in history if a["id"] == aid and a["state"] == "paid"), None)
        if not a or a["receipt"] != previous or result not in ("manual_ok", "problem"):
            raise ValueError("Откройте счёт для сверки снова")
        self.save_attempt(order, dict(a, receipt=result))

    def reconcile_payment(self, actor, number, amount, paid_at):
        if not self.can_reconcile(actor):
            raise Denied("Дату операции сверяет владелец или Управляющий")
        ref = self.db.get("refs", "number", number)
        stamp = zoned_timestamp(paid_at)
        if not ref or stamp is None:
            raise ValueError("Проверьте номер и дату с часовым поясом")
        order, history = self.details(actor, ref[0])
        a = next((a for a in history if a["id"] == ref[1]), None)
        if (not a or a["state"] != "paid" or a["code"] != 10 or a["paid_at"] is not None
                or a["number"] != number or not matches_amount(amount, order["amount"])):
            raise ValueError("Проверьте данные операции")
        upper = a["confirmed_at"] or self.clock()
        lower = a["issued_at"] or a["created_at"]
        if lower and lower > upper:
            lower = a["created_at"]
        if stamp > upper or (lower and stamp < lower):
            raise ValueError("Дата выходит за период оплаты")
        self.save_attempt(order, dict(a, paid_at=stamp))
