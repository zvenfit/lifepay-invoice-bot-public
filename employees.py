"""One owner and independent lists of issuers and supervisors in the YDB control row."""
import unicodedata

from billing import Denied, page_bounds
from cloud_state import StateUnavailable
from staff import validate_staff_ids


ROLES = {"issuer": "Менеджер", "supervisor": "Управляющий"}
TEAMS = {"issuer": "Менеджеры", "supervisor": "Управляющие"}
CONTROL = ("control", "runtime", "")


def vacant():
    return {role: {"revision": 0, "members": []} for role in ROLES}


def upgrade_roster(roles, schema):
    """Keep the original per-person grant and revision, including for vacant roles."""
    result = dict(roles)
    for role in ("issuer", "supervisor") if schema == 2 else ("supervisor",):
        row = roles[role]
        validate_assignment(row)
        if set(row) != {"id", "name", "revision"}:
            raise ValueError
        result[role] = {"revision": row["revision"], "members": [] if row["id"] is None else [row]}
    return result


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
            if self.control["schema"] in (2, 3):
                self.roles = upgrade_roster(self.roles, self.control["schema"])
            if self.roles.keys() != ROLES.keys():
                raise ValueError
            self.members = {}
            assigned = {owner}
            for role, team in self.roles.items():
                revision = team["revision"]
                if (type(revision) is not int or revision < 0 or not isinstance(team["members"], list)
                        or set(team) != {"members", "revision"}):
                    raise ValueError
                self.members[role] = {}
                for row in team["members"]:
                    validate_assignment(row)
                    uid = row["id"]
                    validate_staff_ids(uid, owner, None, None, allow_missing=True)
                    if uid is None or uid in assigned or row["revision"] > revision:
                        raise ValueError
                    assigned.add(uid)
                    self.members[role][uid] = row
        except (ValueError, KeyError, TypeError, AttributeError):
            raise StateUnavailable("Не подтверждены роли сотрудников") from None

    @property
    def issuers(self):
        return self.members["issuer"]

    def report_label(self, uid):
        row = self.issuers.get(uid) or self.db.get("access", "former", uid)
        return employee_label(dict(row, id=uid)) if row else f"ID {uid}"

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
        for role, members in self.members.items():
            if actor in members:
                return f"{role}:{members[actor]['revision']}"
        return "guest"

    def check(self, actor, role, revision, **params):
        if (actor != self.owner or role not in ROLES or type(revision) is not int
                or revision != self.roles[role]["revision"]):
            raise Denied("Откройте «Сотрудники» заново")
        # Old single-slot confirmations did not identify whom they would remove.
        if "target" not in params or (params["target"] is not None and params["target"] not in self.members[role]):
            raise Denied("Выберите сотрудника заново")
        return self.members[role].get(params["target"])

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
        members = self.members[role]
        if previous:
            del members[previous["id"]]
            if role == "issuer":
                self.db.put("access", "former", previous["id"], {"name": previous["name"]})
        if user_id is not None:
            members[user_id] = {"id": user_id, "name": name, "revision": revision + 1}
        self.roles[role] = {"revision": revision + 1, "members": list(members.values())}
        self.db.put(*CONTROL, dict(self.control, employees=self.roles, rollback=False))


def identity(row):
    return f"{row['name']} · ID {row['id']}"


def employee_label(row):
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
        lines, buttons = [], []
        for role, title in TEAMS.items():
            members = list(staff.members[role].values())
            if lines:
                lines.append("")
            lines.append(f"{title} · {len(members)}" if members else f"{title} не назначены.")
            lines.extend(identity(r) for r in members[:5])
            if len(members) > 5:
                lines.append(f"Все сотрудники в разделе «{title}».")
            buttons.append(button(title, "staff_role", {"role": role}))
        buttons.extend([button("🔄 Обновить", "employees"), help_button("permissions"), button("В меню", "home")])
        return screen("Сотрудники", lines, buttons)

    role = params["role"]
    title = ROLES[role]
    ref = {"role": role, "revision": staff.roles[role]["revision"]}
    if action == "staff_role" and "target" not in params:
        members = list(staff.members[role].values())
        page, pages, window = page_bounds(params.get("staff_page", 0), len(members), 8)
        buttons = [button(employee_label(r), "staff_role", dict(ref, target=r["id"])) for r in members[window]]
        if pages > 1:
            buttons.append([button(label, "staff_role", {"role": role, "staff_page": dest})
                            for label, dest in (("‹ Назад", page-1), ("Дальше ›", page+1)) if 0 <= dest < pages])
        add = "Добавить менеджера" if role == "issuer" else "Добавить управляющего"
        buttons.extend([button(add, "staff_preview", dict(ref, target=None),
                               fields=[field("user_id", "Telegram ID", required=True)]),
                        help_button("permissions", role=role), button("К сотрудникам", "employees")])
        scope = ("Каждый видит только свои счета и свой отчёт." if role == "issuer"
                 else "Каждый видит все счета и отчёты, обновляет статусы и уточняет даты платежей.")
        return screen(TEAMS[role], [f"С доступом — {len(members)}." if members else f"{TEAMS[role]} не назначены.",
                                    scope], buttons)
    if "target" not in params:
        raise Denied()
    ref["target"] = params["target"]
    row = staff.check(actor, **params)
    if action == "staff_role":
        if not row:
            raise Denied()
        description = ("Выставляет счета, проверяет свои оплаты и отменяет свои неоплаченные счета."
                       if role == "issuer" else "Видит все счета и отчёты, обновляет статусы и уточняет даты платежей.")
        back = "К менеджерам" if role == "issuer" else "К управляющим"
        buttons = [button("Заменить сотрудника", "staff_preview", ref,
                          fields=[field("user_id", "Telegram ID", required=True)]),
                   button("Отозвать доступ", "staff_preview", ref),
                   help_button("permissions", role=role), button(back, "staff_role", {"role": role})]
        return screen(title, [identity(row), "", description], buttons)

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
