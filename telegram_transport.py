"""HTTPS transport for the Telegram Bot API. Constructing a client is offline."""
import json
import re
from http.client import HTTPException
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


class TelegramAPIError(Exception):
    def __init__(self, code, retry_after=None, *, not_modified=False):
        super().__init__("Ошибка обращения к Telegram Bot API")
        self.code = code
        self.retry_after = retry_after
        self.not_modified = not_modified

    @property
    def retryable(self):
        return self.code in (None, 408, 429) or self.code >= 500


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *_):
        return None


class TelegramAPI:
    def __init__(self, token):
        if not isinstance(token, str) or not re.fullmatch(r"[1-9][0-9]{0,19}:[A-Za-z0-9_-]+", token):
            raise ValueError("Некорректный токен Telegram-бота")
        self.bot_id = token.split(":", 1)[0]
        self._base = "https://api.telegram.org/bot" + token
        self._opener = build_opener(NoRedirect())

    def call(self, method, params):
        if method not in ("getUpdates", "sendMessage", "editMessageText", "answerCallbackQuery"):
            raise ValueError("Неизвестный метод Telegram Bot API")
        request = Request(self._base + "/" + method, data=json.dumps(params).encode(),
                          headers={"Content-Type": "application/json"}, method="POST")
        timeout = params["timeout"] + 10 if method == "getUpdates" else 10
        code = 502
        try:
            with self._opener.open(request, timeout=timeout) as reply:
                raw = reply.read(2**20)
        except HTTPError as error:
            code = error.code
            try:
                with error:
                    raw = error.read(16384)
            except (OSError, HTTPException):
                raise TelegramAPIError(code) from None
        except (OSError, URLError, HTTPException):
            raise TelegramAPIError(None) from None
        try:
            payload = json.loads(raw)
        except (ValueError, UnicodeError, RecursionError):
            raise TelegramAPIError(code) from None
        if not isinstance(payload, dict):
            raise TelegramAPIError(code)
        if payload.get("ok") is True and "result" in payload:
            return payload["result"]
        parameters = payload.get("parameters")
        retry = parameters.get("retry_after") if isinstance(parameters, dict) else None
        description = payload.get("description", "")
        code = payload.get("error_code", code)
        raise TelegramAPIError(code if type(code) is int else 502,
                               retry if type(retry) is int and retry > 0 else None,
                               not_modified=code == 400 and isinstance(description, str)
                               and "message is not modified" in description.lower())
