"""One owner, one invoice issuer, one supervisor. Stored with the YDB control row."""
import unicodedata

from billing import Denied
from cloud_state import StateUnavailable
from staff import validate_staff_ids


ROLES = {"issuer": "Менеджер", "supervisor": "Управляющий"}
CONTROL = ("control", "runtime", "")


def vacant():
    return {role: {"id": None, "name": "", "revision": 0} for role in ROLES}


def remember_start(db, actor, sender, now):
    # Only the sender of a private /start supplies a name. Never trust a forwarded user or a caption.
    parts = [sender.get(k) for k in ("first_name", "last_name")]
    name = " ".join(s for s in parts if isinstance(s, str))
    name = " ".join("".join(c if not unicodedata.category(c).startswith("C") else " " for c in name).split())[:80]
    if name:
        db.put("events", "staff-start", actor, {"name": name, "expires_at": now + 2 * 86400})


class Employees:
    trainer_report_name = "менеджеров"

    def __init__(self, db, owner, clock):
        self.db, self.owner, self.clock = db, owner, clock
        self.control = db.get(*CONTROL)
        self.roles = self.control.get("employees") if self.control else None
        try:
            if not isinstance(self.roles, dict) or self.roles.keys() != ROLES.keys():
                raise ValueError
            for row in self.roles.values():
                if (type(row["revision"]) is not int or row["revision"] < 0 or not isinstance(row["name"], str)
                        or bool(row["name"]) != (row["id"] is not None)):
                    raise ValueError
            validate_staff_ids(self.trainer, owner, self.manager, None, allow_missing=True)
        except (ValueError, KeyError, TypeError):
            raise StateUnavailable("Не подтверждены роли сотрудников") from None

    @property
    def trainer(self):
        return self.roles["issuer"]["id"]

    @property
    def manager(self):
        return self.roles["supervisor"]["id"]

    def grant(self, actor):
        if actor == self.owner:
            return "owner"
        for role, row in self.roles.items():
            if row["id"] == actor:
                return f"{role}:{row['revision']}"
        return "guest"

    def check(self, actor, role, revision):
        if (actor != self.owner or role not in ROLES or type(revision) is not int
                or revision != self.roles[role]["revision"]):
            raise Denied("Откройте «Сотрудники» заново")

    def candidate(self, user_id):
        if type(user_id) is not int or not 0 < user_id < 2**52:
            raise ValueError("Введите числовой Telegram ID.")
        if user_id in (self.owner, self.trainer, self.manager):
            raise ValueError("У этого аккаунта уже есть роль. Для каждой роли нужен отдельный аккаунт.")
        profile = self.db.get("events", "staff-start", user_id)
        if not profile or profile["expires_at"] <= self.clock():
            raise ValueError("Попросите сотрудника отправить /start в личном чате с ботом и проверьте ID.")
        return profile["name"]

    def change(self, actor, role, revision, user_id, name):
        self.check(actor, role, revision)
        row = self.roles[role]
        if user_id is None:
            if row["id"] is None or name:
                raise Denied()
        elif name != self.candidate(user_id):
            raise ValueError("Имя изменилось. Проверьте сотрудника заново.")
        self.roles[role] = {"id": user_id, "name": name, "revision": revision + 1}
        self.db.put(*CONTROL, dict(self.control, rollback=False))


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
        for role, label in ROLES.items():
            row = staff.roles[role]
            lines.extend([label, identity(row) if row["id"] else "Сотрудник не назначен.", ""])
            buttons.append(button(label, "staff_role", {"role": role}))
        buttons.extend([button("🔄 Обновить", "employees"), help_button("permissions"), button("В меню", "home")])
        return screen("Сотрудники", lines[:-1], buttons)

    role = params["role"]
    row, title = staff.roles[role], ROLES[role]
    ref = {"role": role, "revision": row["revision"]}
    if action == "staff_role":
        description = ("Выставляет счета, проверяет свои оплаты и отменяет свои неоплаченные счета."
                       if role == "issuer" else "Видит все счета и отчёт, обновляет статусы и сверяет чеки.")
        label = "Заменить сотрудника" if row["id"] else "Назначить по Telegram ID"
        buttons = [button(label, "staff_preview", ref, fields=[field("user_id", "Telegram ID", required=True)])]
        if row["id"]:
            buttons.append(button("Отозвать доступ", "staff_preview", ref))
        buttons.extend([help_button("permissions", role=role), button("‹ Назад", "employees")])
        return screen(title, [identity(row) if row["id"] else "Сотрудник не назначен.", "", description], buttons)

    staff.check(actor, role, params["revision"])
    user_id = params.get("user_id")
    if user_id is not None:
        name = staff.candidate(user_id)
        lines = [f"Назначить сотрудника на роль «{title}»?", name, f"Telegram ID · {user_id}"]
        if row["id"]:
            lines.extend(["", "Доступ потеряет сотрудник", identity(row)])
        confirm = "Подтвердить назначение"
    elif row["id"]:
        name = ""
        lines = [f"Отозвать доступ к роли «{title}»?", identity(row), "", "Счета и выданные ссылки сохранятся."]
        confirm = "Подтвердить отзыв"
    else:
        raise Denied()
    return screen(title, lines, [button(confirm, "staff_change", dict(ref, user_id=user_id, name=name)),
                                 help_button("permissions", role=role), button("‹ Назад", "staff_role", {"role": role})])


def identity(row):
    return f"{row['name']} · ID {row['id']}"
