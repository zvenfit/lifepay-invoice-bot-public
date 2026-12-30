"""One owner, multiple invoice issuers, one supervisor. Stored with the YDB control row."""
import unicodedata

from billing import Denied, page_bounds
from cloud_state import StateUnavailable
from staff import validate_staff_ids


ROLES = {"issuer": "Менеджер", "supervisor": "Управляющий"}
CONTROL = ("control", "runtime", "")


def vacant():
    return {"issuer": {"revision": 0, "members": []},
            "supervisor": {"id": None, "name": "", "revision": 0}}


def upgrade_roster(roles):
    """Wrap the old assignment without changing existing issuer:<revision> grants."""
    row = roles["issuer"]
    if row["id"] is None and row["name"] != "":
        raise ValueError
    return {**roles, "issuer": {"revision": row["revision"], "members": [] if row["id"] is None else [row]}}


def validate_assignment(row):
    if (type(row["revision"]) is not int or row["revision"] < 0 or not isinstance(row["name"], str)
            or bool(row["name"]) != (row["id"] is not None)):
        raise ValueError


def remember_start(db, actor, sender, now):
    # Only the sender of a private /start supplies a name. Never trust a forwarded user or a caption.
    parts = [sender.get(k) for k in ("first_name", "last_name")]
    name = " ".join(s for s in parts if isinstance(s, str))
    name = " ".join("".join(c if not unicodedata.category(c).startswith("C") else " " for c in name).split())[:80]
    if name:
        db.put("events", "staff-start", actor, {"name": name, "expires_at": now + 2 * 86400})


class Employees:
    def __init__(self, db, owner, clock):
        self.db, self.owner, self.clock = db, owner, clock
        self.control = db.get(*CONTROL)
        try:
            self.roles = self.control["employees"]
            if self.control["schema"] == 2:
                self.roles = upgrade_roster(self.roles)
            if self.roles.keys() != ROLES.keys():
                raise ValueError
            team = self.roles["issuer"]
            revision = team["revision"]
            if (type(revision) is not int or revision < 0 or not isinstance(team["members"], list)
                    or set(team) != {"members", "revision"}):
                raise ValueError
            validate_assignment(self.roles["supervisor"])
            validate_staff_ids(None, owner, self.manager, None, allow_missing=True)
            self.issuers = {}
            for row in team["members"]:
                validate_assignment(row)
                uid = row["id"]
                validate_staff_ids(uid, owner, self.manager, None, allow_missing=True)
                if uid is None or uid in self.issuers or row["revision"] > revision:
                    raise ValueError
                self.issuers[uid] = row
        except (ValueError, KeyError, TypeError, AttributeError):
            raise StateUnavailable("Не подтверждены роли сотрудников") from None

    @property
    def manager(self):
        return self.roles["supervisor"]["id"]

    def report_label(self, uid):
        row = self.issuers.get(uid) or self.db.get("access", "former", uid)
        return issuer_label(dict(row, id=uid)) if row else f"ID {uid}"

    def order_label(self, uid):
        row = self.issuers.get(uid)
        if row:
            name = row["name"][:32]
            if not any(other != uid and r["name"][:32] == name for other, r in self.issuers.items()):
                return name
        return self.report_label(uid)

    def grant(self, actor):
        if actor == self.owner:
            return "owner"
        if actor in self.issuers:
            return f"issuer:{self.issuers[actor]['revision']}"
        if actor is not None and actor == self.manager:
            return f"supervisor:{self.roles['supervisor']['revision']}"
        return "guest"

    def check(self, actor, role, revision, **params):
        if (actor != self.owner or role not in ROLES or type(revision) is not int
                or revision != self.roles[role]["revision"]):
            raise Denied("Откройте «Сотрудники» заново")
        if role == "issuer":
            # Old single-slot confirmations did not identify whom they would remove.
            if "target" not in params or (params["target"] is not None and params["target"] not in self.issuers):
                raise Denied("Выберите менеджера заново")
            return self.issuers.get(params["target"])
        return self.roles[role] if self.manager is not None else None

    def candidate(self, user_id):
        if type(user_id) is not int or not 0 < user_id < 2**52:
            raise ValueError("Введите числовой Telegram ID.")
        if self.grant(user_id) != "guest":
            raise ValueError("У этого аккаунта уже есть роль. Для каждой роли нужен отдельный аккаунт.")
        profile = self.db.get("events", "staff-start", user_id)
        if not profile or profile["expires_at"] <= self.clock():
            raise ValueError("Попросите сотрудника отправить /start в личном чате с ботом и проверьте ID.")
        return profile["name"]

    def change(self, actor, role, revision, user_id, name, **params):
        previous = self.check(actor, role, revision, **params)
        if user_id is None:
            if not previous or name:
                raise Denied()
        elif name != self.candidate(user_id):
            raise ValueError("Имя изменилось. Проверьте сотрудника заново.")
        row = {"id": user_id, "name": name, "revision": revision + 1}
        if role == "issuer":
            if previous:
                del self.issuers[previous["id"]]
                self.db.put("access", "former", previous["id"], {"name": previous["name"]})
            if user_id is not None:
                self.issuers[user_id] = row
            self.roles[role] = {"revision": revision + 1, "members": list(self.issuers.values())}
        else:
            self.roles[role] = row
        self.db.put(*CONTROL, dict(self.control, employees=self.roles, rollback=False))


def identity(row):
    return f"{row['name']} · ID {row['id']}"


def issuer_label(row):
    return f"{row['name'][:32]} · ID {row['id']}"


def employee_screen(bot, actor, action, params):
    from chat import button, field, screen
    from telegram_help import help_button

    staff = bot.chat.b.staff
    if actor != staff.owner:
        raise Denied()
    if action == "staff_change":
        staff.change(actor, **params)
        action = "employees"
    if action == "employees":
        team = list(staff.issuers.values())
        supervisor = staff.roles["supervisor"]
        lines = [f"Менеджеры · {len(team)}", *[identity(r) for r in team[:5]]]
        if len(team) > 5:
            lines.append("Все сотрудники в разделе «Менеджеры».")
        if not team:
            lines.append("Менеджеры не назначены.")
        lines.extend(["", "Управляющий", identity(supervisor) if staff.manager else "Сотрудник не назначен."])
        return screen("Сотрудники", lines, [
            button("Менеджеры", "staff_role", {"role": "issuer"}),
            button("Управляющий", "staff_role", {"role": "supervisor"}),
            button("🔄 Обновить", "employees"), help_button("permissions"), button("В меню", "home")])

    role = params["role"]
    title = ROLES[role]
    ref = {"role": role, "revision": staff.roles[role]["revision"]}
    if role == "issuer":
        if action == "staff_role" and "target" not in params:
            members = list(staff.issuers.values())
            page, pages, window = page_bounds(params.get("staff_page", 0), len(members), 8)
            buttons = [button(issuer_label(r), "staff_role", dict(ref, target=r["id"])) for r in members[window]]
            if pages > 1:
                buttons.append([button(label, "staff_role", {"role": role, "staff_page": dest})
                                for label, dest in (("‹ Назад", page-1), ("Дальше ›", page+1)) if 0 <= dest < pages])
            buttons.extend([button("Добавить менеджера", "staff_preview", dict(ref, target=None),
                                   fields=[field("user_id", "Telegram ID", required=True)]),
                            help_button("permissions", role=role), button("К сотрудникам", "employees")])
            return screen("Менеджеры", [f"С доступом — {len(members)}." if members else "Менеджеры не назначены.",
                                        "Каждый видит только свои счета и свой отчёт."], buttons)
        if "target" not in params:
            raise Denied()
        ref["target"] = params["target"]
    if action == "staff_role":
        row = staff.check(actor, **params) if role == "issuer" else staff.check(actor, **ref)
        description = ("Выставляет счета, проверяет свои оплаты и отменяет свои неоплаченные счета."
                       if role == "issuer" else "Видит все счета и отчёты, обновляет статусы и сверяет чеки.")
        label = "Заменить сотрудника" if row else "Назначить по Telegram ID"
        buttons = [button(label, "staff_preview", ref, fields=[field("user_id", "Telegram ID", required=True)])]
        if row:
            buttons.append(button("Отозвать доступ", "staff_preview", ref))
        back = button("К менеджерам", "staff_role", {"role": role}) if role == "issuer" else button("‹ Назад", "employees")
        buttons.extend([help_button("permissions", role=role), back])
        return screen(title, [identity(row) if row else "Сотрудник не назначен.", "", description], buttons)

    row = staff.check(actor, **{k: v for k, v in params.items() if k != "user_id"})
    user_id = params.get("user_id")
    if user_id is not None:
        name = staff.candidate(user_id)
        lines = [f"Назначить сотрудника на роль «{title}»?", name, f"Telegram ID · {user_id}"]
        if row:
            lines.extend(["", "Доступ потеряет сотрудник", identity(row)])
        confirm = "Подтвердить назначение"
    elif row:
        name = ""
        lines = [f"Отозвать доступ к роли «{title}»?", identity(row), "", "Счета и выданные ссылки сохранятся."]
        confirm = "Подтвердить отзыв"
    else:
        raise Denied()
    return screen(title, lines, [button(confirm, "staff_change", dict(ref, user_id=user_id, name=name)),
                                 help_button("permissions", role=role), button("‹ Назад", "staff_role", {"role": role})])
