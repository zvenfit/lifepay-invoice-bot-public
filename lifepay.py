"""LIFE PAY Bill API for the separately enabled pilot. No requests on construction."""
from decimal import Decimal
import http.client
import json
import re
from urllib.parse import parse_qs, urlencode


API_KEY_FIELD = "apikey"


class ProviderError(ConnectionError):
    """Uncertain provider result. Safe to display without request details."""


def _exchange(method, path, payload):
    # Use the fixed TLS host directly. Do not follow redirects, retry a POST,
    # write request URLs to logs, or pass credentials to configured proxies.
    conn = http.client.HTTPSConnection("api.life-pay.ru", timeout=10)
    try:
        headers = {"Accept": "application/json"}
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload).encode("utf-8")
        conn.request(method, path, body=data, headers=headers)
        response = conn.getresponse()
        if response.status != 200:
            raise ProviderError("Не удалось подтвердить ответ LIFE PAY")
        max_size = 1048576 if path.startswith("/v1/transactions?") else 65536
        raw = response.read(max_size + 1)
        if len(raw) > max_size:
            raise ProviderError("Некорректный ответ LIFE PAY")
        return json.loads(raw.decode("utf-8"), parse_float=Decimal)
    except (http.client.HTTPException, OSError, ValueError, RecursionError):
        pass
    finally:
        conn.close()
    raise ProviderError("Не удалось прочитать ответ LIFE PAY")


def _number(value):
    if type(value) not in (str, int):
        return None
    value = str(value)
    return value if re.fullmatch(r"[0-9]{1,40}", value) else None


def _sbp_links(data, amount):
    """Keep the original provider URLs. A mismatched pair needs reconciliation by number."""
    web, direct = data.get("paymentUrlWeb"), data.get("paymentUrl")
    target = None
    for url, host in ((web, "web.qr.nspk.ru"), (direct, "qr.nspk.ru")):
        if url is None or url == "":
            continue
        prefix = "https://" + host + "/"
        if (not isinstance(url, str) or len(url) > 4096 or not url.startswith(prefix)
                or not re.fullmatch(r"[A-Za-z0-9]+(?:\?[A-Za-z0-9&=+%_.~-]+)?", url[len(prefix):])):
            return None, None
        if target is not None and target != url[len(prefix):]:
            return None, None
        target = url[len(prefix):]
    if target:
        params = parse_qs(target.partition("?")[2], keep_blank_values=True)
        if (("sum" in params and params["sum"] != [str(int(Decimal(amount) * 100))])
                or ("cur" in params and params["cur"] != ["RUB"])):
            return None, None
    return web or None, direct or None


class LifePay:
    """See https://apidoc.life-pay.ru/bill/index for create and status schemas."""

    def __init__(self, login, api_key, *, transport=None):
        if not all(isinstance(s, str) and s.strip() for s in (login, api_key)):
            raise ValueError("Требуются реквизиты доступа к LIFE PAY")
        self._credentials = {"login": login, API_KEY_FIELD: api_key}
        self._transport = transport or _exchange

    def _data(self, method, path, payload=None):
        result = self._transport(method, path, payload)
        if (not isinstance(result, dict) or type(result.get("code")) is not int
                or result["code"] != 0 or not isinstance(result.get("data"), dict)):
            raise ProviderError("LIFE PAY не подтвердил операцию")
        return result["data"]

    def create(self, body, attempt_id):
        if (set(body) != {"method", "amount", "description", "ttl", "send_sms"}
                or body["method"] != "sbp" or body["send_sms"] is not False
                or type(body["ttl"]) is not int or not 5 <= body["ttl"] <= 4320):
            raise ValueError("Некорректные параметры ручного счёта СБП")
        # attempt_id is a local claim, not a provider idempotency key.
        data = self._data("POST", "/v1/bill", {**body, **self._credentials})
        status = data.get("status", 0)
        web, direct = None, None
        if type(status) is int and status in (0, 15):
            web, direct = _sbp_links(data, body["amount"])
        return {"code": 0, "data": {
            "number": _number(data.get("number")),
            "paymentUrlWeb": web,
            "paymentUrl": direct,
            "interval": data.get("interval"),
            "created": data.get("created"),
            **{key: data[key] for key in ("amount", "method") if key in data},
        }}

    def transactions(self, day, offset, limit):
        query = {**self._credentials, "offset": offset, "limit": limit}
        if day is not None:
            query["date"] = day
        rows = self._data("GET", "/v1/transactions?" + urlencode(query)).get("transactions")
        if not isinstance(rows, list) or len(rows) > limit:
            raise ProviderError("Не удалось прочитать журнал транзакций")
        return rows

    def cancel(self, number):
        if not isinstance(number, str) or _number(number) is None:
            raise ProviderError("Некорректный номер счёта LIFE PAY")
        self._data("POST", "/v1/bill/cancellation", {**self._credentials, "number": number})

    def status(self, number):
        if not isinstance(number, str) or _number(number) is None:
            raise ProviderError("Некорректный номер счёта LIFE PAY")
        path = "/v1/bill/status?" + urlencode({**self._credentials, "number": number})
        entry = self._data("GET", path).get(number)
        if not isinstance(entry, dict) or type(entry.get("status")) is not int:
            raise ProviderError("Статус точного номера не подтверждён")
        # This endpoint provides neither settlement amount nor payment date.
        explicit_number = "number" in entry
        return {"number": _number(entry["number"]) if explicit_number else number,
                "number_explicit": explicit_number, "status": entry["status"],
                **{key: entry[key] for key in ("type", "amount") if key in entry}}
