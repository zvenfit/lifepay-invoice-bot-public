"""Telegram help pages. Return buttons only open existing screens."""
from billing import Denied, ORDER_MARKS, REPORT_MARKS
from chat import ACCESS_HINT, HELP, ORDER_FILTER_HELP, AccessRequired, button, screen, status_guide

CONFIRM = ("Проверьте сумму, назначение и пометку. «Получить ссылку» создаёт счёт в LIFE PAY. "
           "Нажмите один раз. Если ответа нет, проверьте этот же счёт.")
SHARE = ("Нажмите «Скопировать ссылку». Если кнопки нет, скопируйте адрес из текста карточки "
         "или из кнопки «Открыть ссылку для клиента». Проверьте адресата и отправьте только ссылку. "
         "Бот не отправляет её за вас.")
SHARE_QR = ("Срок оплаты нового счёта — 24 часа с момента выставления. "
            "Время в подписи к QR-коду указано по Москве.\n\n"
            "После «Получить ссылку» проверьте сумму, срок и адресата. Перешлите клиенту только "
            "сообщение с QR-кодом и подписью. В карточке счёта может быть внутренняя пометка.\n"
            "Если QR не пришёл, нажмите «Скопировать ссылку» в том же счёте. "
            "Повторно выставлять счёт не нужно. После истечения срока сначала проверьте оплату.")
CANCEL = ("Сверьте номер LIFE PAY, сумму и сотрудника. «Подтвердить отмену» запускает отмену. "
          "Если клиент уже заплатил, вернитесь к счёту и проверьте оплату. "
          "Дождитесь статуса «Отменён». При сомнении не повторяйте отмену.")
RECEIPT = ("Найдите связанный чек в LIFE PAY. Проверьте сумму, приход, успешную печать и реквизиты. "
           "Затем выберите «Чек сверен» или «Ошибка в чеке». Получение чека клиентом проверьте отдельно.")
UNCERTAIN = ("Не выставляйте счёт повторно и не просите клиента платить ещё раз. "
             "Передайте сверяющему номер счёта, сумму и время.")
ACCESS = ("Откройте «Кто может выставлять ссылки». «Отключить» означает, что право уже есть. "
          "«Разрешить» выдаёт право. Для другого сотрудника сначала проверьте его Telegram ID.\n"
          "Отзыв доступа не отменяет созданные ссылки и не удаляет историю.")
EMPLOYEE_ACCESS = ("В «Сотрудниках» откройте «Менеджеры» → «Добавить менеджера». Остальные сохранят доступ. "
                   "Для замены или отзыва выберите конкретного человека по имени и ID. "
                   "Отзыв доступа сохраняет счета, выданные ссылки и историю оплат.\n\n"
                   "Менеджеры видят только свои счета и отчёт. Управляющий один, видит все счета и отчёты, "
                   "обновляет статусы и сверяет чеки. Владелец также меняет состав команды и может отменять счета. "
                   "Для каждой роли нужен отдельный аккаунт.\n\n"
                   "Попросите сотрудника отправить /start боту в личном чате и передать вам ID. "
                   "Введите ID, сверьте имя и цифры, затем подтвердите назначение. "
                   "Сотрудник может нажать «🔄 Проверить доступ» под сообщением с ID. "
                   "«Обновить» показывает текущие назначения.")
STAFF_ID_HELP = ("Попросите сотрудника отправить /start в личном чате с ботом и скопировать Telegram ID. "
                 "Введите ID в течение двух дней. Сверьте имя и цифры. "
                 "Доступ изменится только после подтверждения.")
MISSING = ("Проверьте месяц оплаты и автора ссылки. Если итог неполный, попросите сверяющего "
           "проверить статус и дату оплаты в LIFE PAY. Затем обновите отчёт.")
FIELD_HELP = {
    "note": ("Пометка к счёту", "До 80 символов в одну строку. Пометку видят автор, владелец и сверяющий. "
             "Например, «Занятие утром». Не указывайте данные клиента. Можно выбрать «Без пометки»."),
    "user_id": ("Telegram ID сотрудника", "Попросите сотрудника открыть /start и скопировать свой Telegram ID. "
                "Сверьте цифры и выбранное действие. После отправки ID право изменится сразу."),
    "amount": ("Сумма платежа", "Найдите операцию по номеру LIFE PAY. Введите полную сумму платежа в рублях "
               "из истории операций. Если суммы расходятся, остановите сверку."),
    "paid_at": ("Дата платежа", "Укажите время оплаты с часовым поясом из истории LIFE PAY. "
                "Например, 2026-11-28 14:30:00+03:00. От этой даты зависит месяц в отчёте."),
}


def directory(bot, actor, topic):
    b = bot.chat.b
    staff = b.staff
    issuer = b.issuer_status(actor)
    all_orders = bot.chat.can_view_all(actor)
    reports = bot.chat.can_report(actor)
    if not (issuer or all_orders or reports):
        raise AccessRequired(ACCESS_HINT)
    pages = {}
    if issuer and not b.issuance_paused:
        pages["create"] = ("Как выставить счёт", "Откройте «Новый счёт», выберите сумму. "
                           "Добавьте пометку или нажмите «Без пометки».\n" + CONFIRM)
        pages["share"] = ("Как отправить ссылку", SHARE_QR if hasattr(staff, "roles") else SHARE)
    if issuer or all_orders:
        listing = "Все счета" if all_orders else "Мои счета"
        if bot.chat.can_filter_managers(actor):
            pages["order_managers"] = ("Как найти счета менеджера",
                                       "Откройте «Все счета». При желании выберите месяц выставления. "
                                       + ORDER_FILTER_HELP + "\n\nПри возврате из карточки сохраняются оба фильтра и страница.")
        pages["check"] = ("Как проверить оплату", f"Откройте «{listing}», выберите счёт и нажмите "
                          "«Обновить статус». Дождитесь «Оплачено». Если клиент сообщил о списании, "
                          "а оплаты нет, сначала сверьте операцию.")
        if (issuer or actor == staff.owner) and not b.issuance_paused and hasattr(b, "request_cancel"):
            scope = "нужный" if actor == staff.owner else "свой"
            pages["cancel"] = ("Как отменить счёт", f"Откройте {scope} неоплаченный счёт до истечения ссылки "
                               "и нажмите «Отменить счёт».\n" + CANCEL)
    if reports:
        pages["monthly"] = ("Как работает отчёт", bot.chat.report_guide(actor))
        pages["total"] = ("Как считается сумма", bot.chat.total_guide(actor))
        pages["missing"] = ("Почему оплаты нет в отчёте", MISSING)
    if actor == staff.owner:
        pages["access"] = ("Как изменить доступ", EMPLOYEE_ACCESS if hasattr(staff, "roles") else ACCESS)
    if bot.chat.can_reconcile(actor):
        pages["receipt"] = ("Как сверить чек", "Откройте оплаченный счёт в разделе «Все счета». " + RECEIPT)
    marks = ORDER_MARKS if issuer or all_orders else REPORT_MARKS
    pages["marks"] = ("Что означают значки", status_guide(marks))
    if issuer or all_orders:
        pages["problem"] = ("Что делать, если нет ответа", f"Откройте /start → «{listing}» и найдите "
                            "исходный заказ. " + UNCERTAIN)
    if topic == "menu":
        options = [button(label, "help", {"topic": key}) for key, (label, _) in pages.items()]
        return screen(HELP, ["Выберите вопрос."], [*options, button("В меню", "home")])
    if topic not in pages:
        raise Denied("Раздел недоступен")
    title, text = pages[topic]
    return screen(title, [text], [button("К разделам помощи", "help", {"topic": "menu"})])


def card_help(card, ref, share):
    if card.get("cancel_target"):
        return screen("Отмена счёта", [CANCEL, "«‹ Назад» в подтверждении оставляет счёт без изменений."],
                      [button("К подтверждению отмены", "open", ref)])
    if not card.get("order_mark"):
        raise Denied("Откройте счёт снова")
    mark = card["order_mark"]
    title = " ".join(mark)
    lines = []
    actions = {option["action"] for option in card["buttons"]}
    if card.get("invoice_confirmation"):
        lines.append(CONFIRM)
    elif mark == ORDER_MARKS["draft"]:
        lines.append("Ссылка пока не создана. Получить её может автор с правом выставления.")
    elif mark == ORDER_MARKS["paid"]:
        lines.append("Оплата подтверждена. Повторно отправлять ссылку не нужно.")
        if "manual_receipt" in actions:
            lines.append(RECEIPT)
        if "reconcile_payment" in actions:
            lines.append("Для уточнения месяца нажмите «Сверить дату платежа» и перенесите данные из LIFE PAY.")
    elif mark == ORDER_MARKS["canceled"]:
        lines.append("Отмена подтверждена. Не отправляйте эту ссылку клиенту.")
    elif card["cancel_pending"]:
        lines.extend(["Отмена не подтверждена. Не повторяйте её и не отправляйте ссылку.", UNCERTAIN])
    elif mark in (ORDER_MARKS["expired"], ORDER_MARKS["failed"]):
        lines.append("Не отправляйте старую ссылку. Сначала уточните результат оплаты.")
    elif mark in (ORDER_MARKS["unknown"], ORDER_MARKS["review"]):
        lines.append(UNCERTAIN)
    elif mark == ORDER_MARKS["processing"]:
        lines.append("Дождитесь результата. Не просите клиента платить повторно.")
    elif card["order"]["can_copy"] and ref.get("own_link", True):
        lines.append(share)
    else:
        lines.append("Подтверждения оплаты пока нет.")
    if any(option["label"] == "Обновить статус" for option in card["buttons"]):
        lines.append("«Обновить статус» покажет изменения в боте." if card.get("local_refresh") else
                     "Нажмите «Обновить статус» в карточке, чтобы проверить оплату.")
    if card.get("cancel_offer"):
        lines.append("Если в счёте ошибка, выберите «Отменить счёт» и проверьте данные до подтверждения.")
    return screen(title, lines, [button("К счёту", "open", ref)])


def help_button(topic, *, problem=False, **params):
    return button("Что делать?" if problem else HELP, "help", {"topic": topic, **params})


def help_screen(bot, actor, params):
    topic = params["topic"]
    if topic == "permissions":
        if actor != bot.chat.b.staff.owner:
            raise Denied("Доступом управляет владелец")
        if hasattr(bot.chat.b.staff, "roles"):
            back = (button("К роли", "staff_role", {"role": params["role"]}) if "role" in params
                    else button("К сотрудникам", "employees"))
            return screen("Сотрудники", [EMPLOYEE_ACCESS], [back])
        return screen("Кто может выставлять ссылки", [ACCESS],
                      [button("К доступам", "issuer_access", {"page": params["page"]})])
    if topic == "amount":
        ref = {"order_id": params["order_id"]}
        bot.call_chat(actor, "choices", ref)
        return screen("Выбор суммы", [
            "Выберите сумму занятия. Дальше можно добавить пометку и проверить счёт.",
            "Если нужной суммы нет, уточните стоимость у владельца.",
        ], [button("К выбору суммы", "open", ref)])
    if topic == "card":
        ref = params["card"]
        card = bot.call_chat(actor, "open", ref)
        return card_help(card, ref, SHARE_QR if hasattr(bot.chat.b.staff, "roles") else SHARE)
    return directory(bot, actor, topic)
