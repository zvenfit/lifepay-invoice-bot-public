"""Private Telegram conversations on a disposable rows store."""
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import test_cloud as old
from cloud_state import StateBusy, StateUnavailable
from employees import CONTROL
from invoice_billing import periods, sequence
from test_rows import MemoryRows
from test_telegram import OWNER, TRAINER, MANAGER, OTHER
from invoice_runtime import run_event


class EmployeeTests(unittest.TestCase):
    make_store = staticmethod(MemoryRows)

    def setUp(self):
        old.CloudTest.setUp(self)
        self.now = int(time.time())
        self.settings.pop("trainer_id")
        self.settings.pop("manager_id")
        self.store = self.make_store()
        self.version = "a" * 32
        self.invoke({"operation": "initialize"})

    def invoke(self, event, version=None):
        return run_event(event, self.store, self.settings.copy(), self.api, self.provider, self.login,
                         version or self.version, clock=lambda: self.now)

    def event(self, actor, label=None, text="/start", name="Ирина"):
        event = old.CloudTest.telegram(self, actor, text=text, label=label)
        (event.get("callback_query") or event["message"])["from"]["first_name"] = name
        return event

    def send(self, actor, label=None, **options):
        self.invoke(self.event(actor, label, **options))
        return self.api.last(actor)

    def access(self, role):
        self.send(OWNER)
        self.send(OWNER, "Сотрудники")
        return self.send(OWNER, {"Менеджер": "Менеджеры", "Управляющий": "Управляющие"}.get(role, role))

    def nominate(self, role, user, name="Ирина"):
        self.send(user, name=name)
        section = self.access(role)
        people = [b["text"] for r in section["reply_markup"]["inline_keyboard"] for b in r if " · ID " in b["text"]]
        if people:
            previous, = people
            self.send(OWNER, previous)
            self.send(OWNER, "Заменить сотрудника")
        else:
            self.send(OWNER, "Добавить менеджера" if role == "Менеджер" else "Добавить управляющего")
        return self.send(OWNER, text=str(user))

    def assign(self, role, user, name="Ирина"):
        self.nominate(role, user, name)
        return self.send(OWNER, "Подтвердить назначение")

    def open_issuing(self):
        self.settings["issuance_paused"] = False
        state = self.invoke({"operation": "health"}, "b"*32)
        self.invoke({"operation": "activate", "previous": state["active"],
                     "generation": state["generation"]}, "b"*32)
        self.version = "b"*32

    def test_single_issuer_upgrade_and_addition_preserve_existing_access(self):
        def previous_release(db):
            control = db.get(*CONTROL)
            control.update(schema=2, employees={
                "issuer": {"id": TRAINER, "name": "Ирина", "revision": 7},
                "supervisor": {"id": MANAGER, "name": "Лев", "revision": 2}})
            db.put(*CONTROL, control)

        self.transaction(previous_release)
        before = self.transaction(lambda db: db.get(*CONTROL))
        version = "c"*32
        with patch.dict(self.settings, issuance_paused=False), self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, version)
        health = self.invoke({"operation": "health"}, version)
        self.assertEqual(self.transaction(lambda db: db.get(*CONTROL)), before)
        self.invoke({"operation": "activate", "previous": health["active"],
                     "generation": health["generation"]}, version)
        self.version = version
        self.open_issuing()
        self.issue(TRAINER)
        self.send(TRAINER)
        existing = self.event(TRAINER, "Мои счета")
        self.add_second_issuer()
        self.assertIn("Новый счёт", str(self.send(OTHER, "🔄 Проверить доступ")))
        self.issue(OTHER)
        self.invoke(existing)
        self.assertIn("Счёт №1", str(self.api.last(TRAINER)))
        self.assertNotIn("Счёт №2", str(self.api.last(TRAINER)))
        self.assertNotIn("Счёт №1", str(self.send(OTHER)))
        self.assertIn("Все счета", str(self.send(MANAGER)))
        self.assertEqual(len(self.provider.creations), 2)

    def test_paused_upgrade_keeps_supervisor_and_rejects_untargeted_replacement(self):
        self.assign("Менеджер", TRAINER)
        self.assign("Управляющий", MANAGER, "Тимур")
        self.send(MANAGER)
        report = self.event(MANAGER, "Отчёт за месяц")
        self.nominate("Управляющий", OTHER, "Кира")
        replace = self.event(OWNER, "Подтвердить назначение")

        def previous_release(db):
            control = db.get(*CONTROL)
            control["schema"] = 3
            control["employees"]["supervisor"] = {"id": MANAGER, "name": "Тимур", "revision": 1}
            db.put(*CONTROL, control)
            key = ("buttons", OWNER, replace["callback_query"]["data"])
            button = db.get(*key)
            del button["spec"]["params"]["target"]
            db.put(*key, button)
            return control

        before = self.transaction(previous_release)
        version = "c"*32
        with patch.dict(self.settings, issuance_paused=False), self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, version)
        health = self.invoke({"operation": "health"}, version)
        self.assertEqual(self.transaction(lambda db: db.get(*CONTROL)), before)
        self.invoke({"operation": "activate", "previous": health["active"],
                     "generation": health["generation"]}, version)
        self.version = version
        self.invoke(replace)
        self.assertIn("Доступ выдаёт", self.send(OTHER)["text"])
        self.invoke(report)
        self.assertIn("По менеджерам", str(self.api.last(MANAGER)))
        self.assertIn(f"Тимур · ID {MANAGER}", str(self.access("Управляющие")))
        self.assertIn("Мои счета", str(self.send(TRAINER)))

    def test_supervisors_share_review_access_and_revoke_independently(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.issue(TRAINER)
        self.assign("Управляющий", MANAGER, "Тимур")
        self.send(MANAGER)
        existing = self.event(MANAGER, "Все счета")

        self.send(OTHER, name="Кира")
        self.access("Управляющие")
        self.send(OWNER, "Добавить управляющего")
        preview = self.send(OWNER, text=str(OTHER))
        self.assertNotIn("Доступ потеряет", preview["text"])
        self.send(OWNER, "Подтвердить назначение")
        self.invoke(existing)
        self.assertIn("Счёт №1", str(self.api.last(MANAGER)))
        for actor in (MANAGER, OTHER):
            menu = self.send(actor)
            self.assertNotIn("Новый счёт", str(menu))
            self.assertNotIn("Сотрудники", str(menu))
            self.assertIn("По менеджерам", str(self.send(actor, "Отчёт за месяц")))
            self.send(actor)
            self.assertIn("Счёт №1", str(self.send(actor, "Все счета")))

        choice = self.event(OTHER, "Все менеджеры ▾")
        self.access("Управляющие")
        self.send(OWNER, f"Тимур · ID {MANAGER}")
        self.send(OWNER, "Отозвать доступ")
        self.send(OWNER, "Подтвердить отзыв")
        self.assertIn("Доступ выдаёт", self.send(MANAGER)["text"])
        self.invoke(choice)
        self.assertIn("Ирина (1)", str(self.api.last(OTHER)))
        self.assertIn("Мои счета", str(self.send(TRAINER)))

    def test_employee_opens_current_role_from_original_access_button(self):
        self.open_issuing()
        for role, actor, allowed, denied in (
                ("Менеджер", TRAINER, "Новый счёт", "Все счета"),
                ("Управляющий", MANAGER, "Все счета", "Новый счёт")):
            with self.subTest(role=role):
                guest = self.send(actor)
                self.assertIn("После назначения роли нажмите «Проверить доступ»", guest["text"])
                self.access(role)
                self.send(OWNER, "Добавить менеджера" if role == "Менеджер" else "Добавить управляющего")
                self.send(OWNER, text=str(actor))
                self.send(OWNER, "Подтвердить назначение")
                self.assertIs(self.api.last(actor), guest)
                menu = self.send(actor, "🔄 Проверить доступ")
                self.assertIn(allowed, str(menu["reply_markup"]))
                self.assertNotIn(denied, str(menu["reply_markup"]))
                self.assertNotIn("Сотрудники", str(menu["reply_markup"]))
                self.assertNotIn("Проверить доступ", str(menu))
                self.assertNotIn("text", self.api.history[-1][1])  # No stale-button alert.
        self.assertFalse(self.provider.creations)

    def test_guest_can_recheck_until_owner_confirms_without_restarting(self):
        self.nominate("Менеджер", TRAINER)
        for _ in range(2):
            guest = self.send(TRAINER, "🔄 Проверить доступ")
            self.assertIn("Доступ пока не предоставлен.", guest["text"])
            rows = guest["reply_markup"]["inline_keyboard"]
            self.assertEqual([[b["text"] for b in row] for row in rows],
                             [["Скопировать Telegram ID"], ["🔄 Проверить доступ"]])
            self.assertEqual(rows[0][0]["copy_text"]["text"], str(TRAINER))
        self.send(OWNER, "Подтвердить назначение")
        menu = self.send(TRAINER, "🔄 Проверить доступ")
        self.assertIn("Мои счета", str(menu))
        self.assertIn("приостановлено", menu["text"])
        self.assertNotIn("Новый счёт", str(menu))
        self.assertFalse(self.provider.creations)

    def test_owner_assigns_only_registered_employee_after_confirmation(self):
        self.open_issuing()
        self.assertIn("Сотрудники", str(self.send(OWNER)))
        self.assertNotIn("Новый счёт", str(self.api.last(OWNER)))
        self.assertIn("не назначен", self.access("Менеджер")["text"])
        self.send(OWNER, "Добавить менеджера")
        self.assertIn("/start", self.send(OWNER, text=str(TRAINER))["text"])
        self.assertIn(str(TRAINER), self.send(TRAINER)["text"])
        preview = self.send(OWNER, text=str(TRAINER))
        self.assertIn("Ирина", preview["text"])
        self.assertIn(str(TRAINER), preview["text"])
        self.assertIn("Доступ выдаёт", self.send(TRAINER)["text"])
        self.send(OWNER, "Подтвердить назначение")
        self.assertIn("Новый счёт", str(self.send(TRAINER)))
        self.assertIn("Мои счета", str(self.api.last(TRAINER)))
        self.assertNotIn("Все счета", str(self.api.last(TRAINER)))
        self.assertNotIn("Сотрудники", str(self.api.last(TRAINER)))
        self.assertFalse(self.provider.creations)

    def test_replace_revoke_and_supervisor(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.assign("Управляющий", MANAGER, "Тимур")
        self.send(TRAINER)
        self.send(TRAINER, "Новый счёт")
        self.send(TRAINER, "875 ₽")
        self.send(TRAINER, "Без пометки")
        old_confirm = self.event(TRAINER, "Получить ссылку")
        self.nominate("Менеджер", OTHER, "Кира")
        old_assignment = self.event(OWNER, "Подтвердить назначение")
        self.send(OWNER, "‹ Назад")
        self.invoke(old_assignment)
        self.assertIn("Доступ выдаёт", self.send(OTHER)["text"])
        self.assign("Менеджер", OTHER, "Кира")
        self.assertIn("Доступ выдаёт", self.send(TRAINER)["text"])
        self.assertIn("Новый счёт", str(self.send(OTHER)))
        self.assertNotIn("Счёт №1", str(self.api.last(OTHER)))
        self.assertIn("Все счета", str(self.send(MANAGER)))
        self.assertNotIn("Новый счёт", str(self.api.last(MANAGER)))
        self.assertIn("Счёт №1", str(self.send(MANAGER, "Все счета")))
        self.assign("Менеджер", TRAINER)
        self.invoke(old_confirm)
        self.assertFalse(self.provider.creations)
        self.access("Управляющий")
        self.send(OWNER, f"Тимур · ID {MANAGER}")
        self.send(OWNER, "Отозвать доступ")
        self.send(OWNER, "Подтвердить отзыв")
        self.assertIn("Доступ выдаёт", self.send(MANAGER)["text"])

    def issue(self, user):
        self.send(user)
        for label in ("Новый счёт", "875 ₽", "Без пометки", "Получить ссылку"):
            self.send(user, label)

    def add_second_issuer(self):
        self.send(OTHER, name="Кира")
        self.access("Менеджеры")
        self.send(OWNER, "Добавить менеджера")
        preview = self.send(OWNER, text=str(OTHER))
        self.assertNotIn("Доступ потеряет", preview["text"])
        self.send(OWNER, "Подтвердить назначение")

    def report(self, actor):
        self.send(actor)
        return self.send(actor, "Отчёт за месяц")

    def test_orders_filter_counts_before_paging_and_combines_with_issue_month(self):
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.add_second_issuer()
        self.issue(TRAINER)
        self.issue(OTHER)
        self.now += 180  # December in Moscow.
        for _ in range(8):
            self.issue(OTHER)
        self.send(OWNER)
        listing = self.send(OWNER, "Все счета")
        self.assertIn("Все менеджеры ▾", str(listing))
        picker = self.send(OWNER, "Все менеджеры ▾")
        self.assertIn("Кира (9)", str(picker))
        filtered = self.send(OWNER, "Ирина (1)")
        self.assertIn("Счёт №1 ·", str(filtered))
        self.assertNotIn("Счёт №10", str(filtered))
        self.send(OWNER, "Все месяцы ▾")
        empty = self.send(OWNER, "Декабрь")
        self.assertIn("Ирина ▾", str(empty))
        self.assertNotIn("Счёт №", str(empty))
        picker = self.send(OWNER, "Ирина ▾")
        self.assertIn("✓ Ирина (0)", str(picker))
        self.assertIn("Кира (8)", str(picker))
        self.send(OWNER, "Кира (8)")
        self.send(OWNER, "Декабрь 2030 ▾")
        self.send(OWNER, "Все месяцы")
        self.send(OWNER, "Кира ▾")
        self.assertIn("из 10", self.send(OWNER, "Все менеджеры (10)")["text"])

    def test_manager_filter_distinguishes_namesakes_and_expires_with_supervisor_access(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER, "Кира")
        self.add_second_issuer()
        self.assign("Управляющий", MANAGER)
        self.issue(TRAINER)
        self.issue(OTHER)
        self.send(MANAGER)
        self.send(MANAGER, "Все счета")
        picker = self.send(MANAGER, "Все менеджеры ▾")
        self.assertIn(f"Кира · ID {TRAINER} (1)", str(picker))
        chosen = f"Кира · ID {OTHER} (1)"
        listing = self.send(MANAGER, chosen)
        self.assertIn("Счёт №2", str(listing))
        self.assertNotIn("Счёт №1", str(listing))
        self.send(MANAGER, f"Кира · ID {OTHER} ▾")
        old_choice = self.event(MANAGER, f"Кира · ID {TRAINER} (1)")
        self.access("Управляющий")
        self.send(OWNER, f"Ирина · ID {MANAGER}")
        self.send(OWNER, "Отозвать доступ")
        self.send(OWNER, "Подтвердить отзыв")
        self.invoke(old_choice)
        self.assertIn("Доступ выдаёт", self.api.last(MANAGER)["text"])
        self.send(TRAINER)
        own = self.send(TRAINER, "Мои счета")
        self.assertNotIn("Все менеджеры", str(own))
        self.assertNotIn("Счёт №2", str(own))

    def test_two_issuers_private_and_combined_totals_including_an_old_report_row(self):
        self.now = int(datetime(2030, 11, 30, 20, 58, tzinfo=timezone.utc).timestamp())
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.assign("Управляющий", MANAGER)
        self.add_second_issuer()
        self.issue(TRAINER)
        self.issue(OTHER)
        self.provider.paid.update(("1", "2"))
        self.now += 60
        self.invoke({"messages": [{}]})

        def historical(db):
            key = ("reports", "2030-11", sequence(1))
            entry = db.get(*key)
            entry.pop("trainer", None)
            db.put(*key, entry)

        self.transaction(historical)
        for actor, own, other in ((TRAINER, 1, 2), (OTHER, 2, 1)):
            report = self.report(actor)
            self.assertIn("875 ₽", report["text"])
            self.assertIn(f"Счёт №{own}", report["text"])
            self.assertNotIn(f"Счёт №{other}", report["text"])
            self.assertNotIn("По менеджерам", str(report))
        for actor in (OWNER, MANAGER):
            result = self.report(actor)["text"]
            self.assertIn("1 750 ₽", result)
            self.assertIn("Оплат за месяц — 2", result)
            breakdown = self.send(actor, "По менеджерам")["text"]
            self.assertEqual(breakdown.count("Оплат — 1 · 875 ₽"), 2)
            one = self.send(actor, f"Ирина · ID {TRAINER}")["text"]
            self.assertIn("Оплат за месяц — 1", one)
            self.assertIn("Счёт №1", one)
            self.assertNotIn("Счёт №2", one)
            self.send(actor, "❓ Помощь")
            self.send(actor, "К отчёту")
            self.send(actor, "Выбрать другой месяц")
            self.assertIn("Ирина", self.send(actor, "Декабрь")["text"])
            self.assertIn("Оплат за месяц — 0", self.api.last(actor)["text"])
            self.send(actor, "Выбрать другой месяц")
            self.send(actor, "Ноябрь")
            self.assertNotIn("Счёт №2", self.send(actor, "Обновить")["text"])
            self.assertIn("1 750 ₽", self.send(actor, "Все менеджеры")["text"])

    def test_revoke_only_selected_issuer_and_keep_late_payment_with_original_author(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.add_second_issuer()
        self.issue(OTHER)
        self.send(OTHER)
        revoked = self.event(OTHER, "Отчёт за месяц")
        self.send(TRAINER)
        retained = self.event(TRAINER, "Отчёт за месяц")
        self.access("Менеджеры")
        self.send(OWNER, f"Кира · ID {OTHER}")
        self.send(OWNER, "Отозвать доступ")
        self.send(OWNER, "Подтвердить отзыв")
        self.provider.paid.add("1")
        self.now += 60
        self.invoke({"messages": [{}]})
        self.invoke(revoked)
        self.assertIn("Доступ выдаёт", self.api.last(OTHER)["text"])
        self.invoke(retained)
        self.assertIn("Оплат за месяц — 0", self.api.last(TRAINER)["text"])
        self.assertIn("875 ₽", self.report(OWNER)["text"])
        self.send(OWNER, "По менеджерам")
        self.assertIn("Счёт №1", self.send(OWNER, f"Кира · ID {OTHER}")["text"])
        self.add_second_issuer()
        self.assertIn("875 ₽", self.report(OTHER)["text"])

    def test_late_payment_after_replacement_counts_once_for_both_roles(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.assign("Управляющий", MANAGER)
        self.issue(TRAINER)
        self.assign("Менеджер", OTHER, "Кира")
        self.issue(OTHER)
        self.provider.paid.update(("1", "2"))
        self.now += 60
        self.invoke({"messages": [{}]})
        self.invoke({"messages": [{}]})
        for actor in (OWNER, MANAGER):
            self.send(actor)
            self.assertIn("1 750 ₽", self.send(actor, "Отчёт за месяц")["text"])
            self.send(actor)
            listing = self.send(actor, "Все счета")
            first = next(b["text"] for r in listing["reply_markup"]["inline_keyboard"]
                         for b in r if "Счёт №1" in b["text"])
            card = self.send(actor, first)
            self.assertIn("Оплачено", card["text"])
            self.assertNotIn("чек", str(card).lower())
        self.assertEqual(len(self.provider.creations), 2)

    def transaction(self, fn):
        return self.store.transact(fn, time.monotonic() + 10)

    def test_owner_binding_and_roster_fail_closed(self):
        for invalid in ({"owner_id": None}, {"owner_id": True}, {"owner_id": str(OWNER)},
                        {"trainer_id": TRAINER}, {"manager_id": MANAGER}, {"admin_id": OWNER},
                        {"trainer_report_name": "employee"}):
            with self.subTest(invalid=invalid), patch.dict(self.settings, invalid), self.assertRaises(ValueError):
                self.invoke({"operation": "health"})
        with patch.dict(self.settings, owner_id=OTHER), self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"})
        self.assign("Менеджер", TRAINER)
        data = self.transaction(lambda db: db.get(*CONTROL))
        data["employees"]["supervisor"] = data["employees"]["issuer"]
        self.transaction(lambda db: db.put(*CONTROL, data))
        with self.assertRaises(StateUnavailable):
            self.send(TRAINER)

    def test_conflicts_private_start_and_confirmation_bound_to_employee(self):
        self.assign("Менеджер", TRAINER)
        self.access("Управляющий")
        self.send(OWNER, "Добавить управляющего")
        for value in (str(OWNER), str(TRAINER)):
            self.assertIn("уже есть роль", self.send(OWNER, text=value)["text"])
        self.assertIn("только цифры", self.send(OWNER, text="@club")["text"])
        self.send(OTHER, text="Это не команда")
        self.assertIn("/start", self.send(OWNER, text=str(OTHER))["text"])
        self.send(OTHER, name="Аня\n\u202eТест")
        preview = self.send(OWNER, text=str(OTHER))
        self.assertIn("Аня Тест", preview["text"])
        self.send(OTHER, name="Новое имя")
        self.send(OWNER, "Подтвердить назначение")
        self.assertIn("Доступ выдаёт", self.send(OTHER)["text"])
        self.send(OWNER)
        self.send(OWNER, "Сотрудники")
        self.assertIn(str(TRAINER), self.send(OWNER, "🔄 Обновить")["text"])
        self.assertNotIn(str(OTHER), str(self.api.last(OWNER)))
        self.now += 2 * 86400
        self.access("Управляющий")
        self.send(OWNER, "Добавить управляющего")
        self.assertIn("/start", self.send(OWNER, text=str(OTHER))["text"])
        self.assertNotIn("Подтвердить", str(self.api.last(OWNER)))

    def test_superseded_replacement_and_revoke_cannot_apply(self):
        self.assign("Менеджер", TRAINER)
        self.access("Менеджер")
        self.send(OWNER, f"Ирина · ID {TRAINER}")
        self.send(OWNER, "Отозвать доступ")
        old = self.event(OWNER, "Подтвердить отзыв")
        self.assertIn("Сотрудники", self.send(OWNER, "❓ Помощь")["text"])
        self.assertIn(str(TRAINER), str(self.send(OWNER, "К роли")))
        self.nominate("Менеджер", OTHER)
        new = self.event(OWNER, "Подтвердить назначение")
        self.invoke(old)
        self.assertIn("Мои счета", str(self.send(TRAINER)))
        self.invoke(new)
        self.invoke(new)
        self.assertIn("Мои счета", str(self.send(OTHER)))
        self.assertIn("Доступ выдаёт", str(self.send(TRAINER)))
        data = self.transaction(lambda db: db.get(*CONTROL))
        self.assertEqual(data["employees"]["issuer"]["revision"], 2)

    def test_owner_only_controls_and_form_expiry(self):
        self.assign("Управляющий", MANAGER)
        self.nominate("Менеджер", TRAINER)
        confirm = self.event(OWNER, "Подтвердить назначение")
        for actor in (MANAGER, TRAINER):
            event = self.event(actor, text="test")
            event.pop("message")
            event["callback_query"] = dict(confirm["callback_query"], id=str(event["update_id"]),
                                           message={"chat": {"type": "private", "id": actor}, "message_id": 17},
                                           **{"from": {"is_bot": False, "id": actor}})
            self.invoke(event)
        self.now += 1801
        self.invoke(confirm)
        self.assertIn("Доступ выдаёт", self.send(TRAINER)["text"])
        self.assertNotIn("Сотрудники", str(self.send(MANAGER)))

    def test_paused_upgrade_preserves_orders_but_drops_access_and_old_actions(self):
        self.open_issuing()
        self.assign("Менеджер", TRAINER)
        self.issue(TRAINER)
        self.assign("Менеджер", OTHER)
        self.issue(OTHER)
        old = self.event(OTHER, "Отменить счёт")

        def legacy(db):
            data = db.get(*CONTROL)
            data["schema"] = 1
            data["binding"][1] = TRAINER
            del data["employees"]
            db.put(*CONTROL, data)
            for actor in (TRAINER, OTHER):
                db.put("access", "issuers", actor, {"enabled": True, "revision": 0})
            for number in (1, 2):
                key = ("attempts", number, sequence(number))
                attempt = db.get(*key)
                del attempt["manager_issue"]
                db.put(*key, attempt)
                if number == 2:
                    for bucket in periods(attempt):
                        db.delete("reports", bucket, sequence(number))
            token = old["callback_query"]["data"]
            button = db.get("buttons", OTHER, token)
            del button["grant"]
            db.put("buttons", OTHER, token, button)
            return data

        before = self.transaction(legacy)
        version = "c" * 32
        with self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, version)
        self.settings["issuance_paused"] = True
        with patch.object(self, "login", "other"), self.assertRaises(StateUnavailable):
            self.invoke({"operation": "health"}, version)
        health = self.invoke({"operation": "health"}, version)
        self.assertEqual(self.transaction(lambda db: db.get(*CONTROL)), before)
        activation = {"operation": "activate", "previous": health["active"], "generation": health["generation"]}
        with self.assertRaises(StateUnavailable):
            self.invoke(dict(activation, generation="stale"), version)
        self.transaction(lambda db: db.put("control", "chat", OTHER, {"until": self.now + 10}))
        with self.assertRaises(StateBusy):
            self.invoke(activation, version)
        self.now += 60
        self.invoke(activation, version)
        self.version = version
        for actor in (TRAINER, OTHER, MANAGER):
            self.assertIn("Доступ выдаёт", self.send(actor)["text"])
        self.assign("Менеджер", OTHER)
        self.invoke(activation)
        self.invoke(old)
        self.assertNotIn("Подтвердить отмену", str(self.api.last(OTHER)))
        self.assertIn("Мои счета", str(self.send(OTHER)))
        self.provider.paid.update(("1", "2"))
        self.invoke({"messages": [{}]})
        self.send(OWNER)
        self.assertIn("Счетов: 2", self.send(OWNER, "Все счета")["text"])
        self.send(OWNER)
        report = self.send(OWNER, "Отчёт за месяц")["text"]
        self.assertIn("875 ₽", report)
        self.assertNotIn("1 750 ₽", report)
        self.assertIn("Счетов в списке: 1", report)
        self.assertEqual(len(self.provider.creations), 2)

    def test_retried_roster_tracks_replacement_even_when_headcount_is_unchanged(self):
        from telegram_transport import TelegramAPIError
        self.assign("Менеджер", TRAINER)
        old = self.event(OWNER, "Менеджеры")
        old["callback_query"]["message"]["message_id"] = 18
        self.api.failure = TelegramAPIError(503)
        with self.assertRaises(TelegramAPIError):
            self.invoke(old)
        self.assign("Менеджер", OTHER, "Кира")
        self.invoke(old)
        keyboard = str(self.api.last(OWNER)["reply_markup"])
        self.assertIn(f"Кира · ID {OTHER}", keyboard)
        self.assertNotIn(f"ID {TRAINER}", keyboard)
        self.assertIn("Отозвать доступ", str(self.send(OWNER, f"Кира · ID {OTHER}")))

    def test_undelivered_assignment_does_not_cover_new_confirmation(self):
        from telegram_transport import TelegramNotSent
        self.send(TRAINER)
        self.access("Менеджер")
        self.send(OWNER, "Добавить менеджера")
        first = self.event(OWNER, text=str(TRAINER))
        self.api.failure = TelegramNotSent()
        with self.assertRaises(TelegramNotSent):
            self.invoke(first)
        self.nominate("Менеджер", OTHER, "Андрей")
        count = len(self.api.history)
        self.invoke(first)
        self.assertEqual(len(self.api.history), count)
        self.assertIn(str(OTHER), self.api.last(OWNER)["text"])
        self.send(OWNER, "Подтвердить назначение")
        self.assertIn("Мои счета", str(self.send(OTHER)))
        self.assertIn("Доступ выдаёт", self.send(TRAINER)["text"])
