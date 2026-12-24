"""Telegram identities for one club. The demo uses separate, synthetic accounts."""
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class Club:
    owner: int

    def __post_init__(self):
        if type(self.owner) is not int or not 0 < self.owner < 2**52:
            raise ValueError("Укажите Telegram ID владельца")


@dataclass(frozen=True)
class Staff:
    trainer: int
    owner: int
    manager: int
    admin: Optional[int] = None
    trainer_name: str = "Тренер"
    trainer_report_name: str = "тренера"

    def __post_init__(self):
        validate_staff_ids(self.trainer, self.owner, self.manager, self.admin)
        for name in (self.trainer_name, self.trainer_report_name):
            if not isinstance(name, str) or not name.strip() or name.splitlines() != [name]:
                raise ValueError("Укажите подписи тренера без переносов строк")


def validate_staff_ids(trainer, owner, manager, admin, *, allow_missing=False):
    people = (trainer, owner, manager)
    assigned = [person for person in people if person is not None]
    identifiers = assigned if admin is None else [*assigned, admin]
    if (not allow_missing and len(assigned) != len(people)) or any(
            type(user_id) is not int or not 0 < user_id < 2**52 for user_id in identifiers):
        raise ValueError("Укажите положительный числовой Telegram ID для каждой роли")
    if len(set(assigned)) != len(assigned) or (trainer is not None and trainer == admin):
        raise ValueError("Тренеру, владельцу и управляющему нужны отдельные аккаунты. Сверку ведёт сотрудник клуба.")


DEMO_STAFF = Staff(trainer=101, owner=301, manager=302, admin=201)
