"""Forwardable SBP photo for the issuing manager. No network or file I/O."""
from datetime import datetime
from io import BytesIO

from billing import rubles
from simulator import MOSCOW


def payment_photo(actor, *, amount, web, direct, start, expires):
    import segno

    def moscow(stamp):
        return datetime.fromtimestamp(stamp, MOSCOW).strftime("%d.%m.%Y %H:%M:%S")

    caption = (f"ZvenFit · Оплата по СБП · {rubles(amount)}\n{web}\n\n"
               "Если ссылка не открывается, отсканируйте QR-код в приложении банка. "
               "Если банк поддерживает оплату по фото, можно выбрать QR из галереи.\n\n"
               f"Время оплаты (МСК)\nс {moscow(start)}\nдо {moscow(expires)}\n\n"
               "После этого времени не оплачивайте счёт. Свяжитесь с менеджером.")
    if len(caption) > 1024:
        raise ValueError("Ссылка не помещается в подпись к QR")
    png = BytesIO()
    segno.make_qr(direct, error="q").save(png, kind="png", scale=12, border=4)
    return {"chat_id": actor, "caption": caption, "photo": png.getvalue()}
