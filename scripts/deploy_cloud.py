"""Publish and probe an immutable, private Cloud Functions release from GitHub Actions."""
import argparse
from base64 import b64encode
from datetime import timezone
from email.utils import parsedate_to_datetime
from hashlib import sha256
from ipaddress import IPv4Address
import json
import os
from pathlib import Path
import re
from socket import timeout as SocketTimeout
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener
from uuid import NAMESPACE_URL, uuid5

FUNCTIONS = "https://serverless-functions.api.cloud.yandex.net/functions/v1"
TRIGGERS = "https://serverless-triggers.api.cloud.yandex.net/triggers"
OPERATIONS = "https://operation.api.cloud.yandex.net/operations"
CREATE_VERSION_METADATA = "type.googleapis.com/yandex.cloud.serverless.functions.v1.CreateFunctionVersionMetadata"
RUNTIME_SECRET_KEYS = ("ZVENFIT_CLOUD_CONFIG", "ZVENFIT_TELEGRAM_BOT_TOKEN",
                       "ZVENFIT_LIFEPAY_LOGIN", "ZVENFIT_LIFEPAY_API_KEY")
CANDIDATE = "candidate"
ISSUANCE_MODES = ("paused", "one-time", "open")
RETRY_DELAYS = (2, 5)
MAX_THROTTLE_DELAY = 30


class DeploymentError(RuntimeError):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def throttle_delay(header, minimum):
    try:
        seconds = int(header)
    except ValueError:
        try:
            date = parsedate_to_datetime(header)
            if date.tzinfo is None:
                date = date.replace(tzinfo=timezone.utc)
            seconds = date.timestamp() - time.time()
        except (TypeError, ValueError, OverflowError, OSError):
            seconds = minimum
    return max(minimum, seconds)


def request(url, *, stage, token=None, payload=None, form=None, missing_ok=False,
            timeout=30, retry_token_exchange=False, idempotency_key=None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = str(idempotency_key)
    data = None
    if form is not None:
        data = urlencode(form).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"
    elif payload is not None:
        data = json.dumps(payload, separators=(",", ":")).encode()
        headers["Content-Type"] = "application/json"
    opener = build_opener(NoRedirect())
    delays = RETRY_DELAYS if data is None or retry_token_exchange else ()
    for minimum in (*delays, None):
        try:
            with opener.open(Request(url, headers=headers, data=data), timeout=timeout) as response:
                if response.headers.get("X-Function-Error", "").lower() == "true":
                    raise DeploymentError(f"{stage}: проверочный вызов функции завершился ошибкой")
                result = json.loads(response.read(2**20))
            break
        except HTTPError as error:
            error.close()
            if missing_ok and error.code == 404:
                return None
            if error.code == 429 and minimum is not None:
                delay = throttle_delay((error.headers or {}).get("Retry-After", ""), minimum)
                if delay <= MAX_THROTTLE_DELAY:
                    print(f"{stage}: HTTP 429, повтор через {delay:.1f} с", file=sys.stderr, flush=True)
                    time.sleep(delay)
                    continue
            raise DeploymentError(f"{stage}: API отклонил запрос (HTTP {error.code})") from None
        except (OSError, ValueError) as error:
            reason = error.reason if isinstance(error, URLError) else error
            if retry_token_exchange and isinstance(reason, (TimeoutError, SocketTimeout)):
                if minimum is not None:
                    print(f"{stage}: тайм-аут, повтор через {minimum} с", file=sys.stderr, flush=True)
                    time.sleep(minimum)
                    continue
                raise DeploymentError(f"{stage}: тайм-аут ожидания ответа API") from None
            detail = "не удалось получить корректный ответ API"
            if retry_token_exchange:
                cause = reason if isinstance(reason, BaseException) else error
                detail += f" ({type(cause).__name__})"
            raise DeploymentError(f"{stage}: {detail}") from None
    if not isinstance(result, dict):
        raise DeploymentError(f"{stage}: некорректный формат ответа API")
    return result


def exchange(service_account):
    url = os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    delimiter = "&" if "?" in url else "?"
    audience = "https://github.com/" + os.environ["GITHUB_REPOSITORY_OWNER"]
    jwt = request(url + delimiter + urlencode({"audience": audience}), stage="Получение GitHub OIDC",
                  token=os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"])["value"]
    return request("https://auth.yandex.cloud/oauth/token", stage="Обмен OIDC на Yandex IAM",
                   retry_token_exchange=True, form={
        "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
        "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "audience": service_account,
        "subject_token": jwt,
        "subject_token_type": "urn:ietf:params:oauth:token-type:id_token",
    })["access_token"]


def operation_result(operation, token, stage):
    for _ in range(90):
        if operation.get("done") is True:
            if "error" in operation or not isinstance(operation.get("response"), dict):
                raise DeploymentError(f"{stage}: операция Cloud Functions завершилась ошибкой")
            return operation["response"]
        time.sleep(5)
        operation = request(f"{OPERATIONS}/{operation['id']}", token=token, stage=f"{stage}, ожидание операции")
    raise DeploymentError(f"{stage}: операция Cloud Functions ещё не завершена")


def verify_private(function_id, token):
    page = {"pageSize": "100"}
    while True:
        result = request(f"{FUNCTIONS}/functions/{function_id}:listAccessBindings?" + urlencode(page),
                         token=token, stage="Чтение прав функции")
        for binding in result.get("accessBindings", []):
            if binding["subject"]["id"].removeprefix("system:") in ("allUsers", "allAuthenticatedUsers"):
                raise DeploymentError("У функции обнаружен публичный доступ")
        if not result.get("nextPageToken"):
            return
        page["pageToken"] = result["nextPageToken"]


def verify_target(folder, function_id, token):
    if not re.fullmatch(r"[a-z0-9-]{1,50}", function_id):
        raise DeploymentError("Укажите ID существующей функции в YC_FUNCTION_ID")
    function = request(f"{FUNCTIONS}/functions/{function_id}", token=token, stage="Чтение функции")
    if (function.get("id") != function_id or function.get("folderId") != folder
            or function.get("status") != "ACTIVE"):
        raise DeploymentError("Не подтверждена активная функция в указанном каталоге")
    verify_private(function_id, token)


def function_targets(value):
    # v1 nests the timer action inside rule. v2 has an array of actions.
    if isinstance(value, dict):
        if "functionId" in value:
            yield value
        for child in value.values():
            yield from function_targets(child)
    elif isinstance(value, list):
        for child in value:
            yield from function_targets(child)


def verify_pinned_triggers(folder, function_id, versions, token):
    # Creating a version automatically moves $latest, even before our health check.
    pinned = {tag for version in versions if version.get("status") == "ACTIVE"
              for tag in (version.get("tags") or []) if tag == "live" or re.fullmatch(r"release-[0-9a-f]{32}", tag)}
    for api in ("v1", "v2"):
        page = {"folderId": folder, "pageSize": "100"}
        while True:
            result = request(f"{TRIGGERS}/{api}/triggers?" + urlencode(page), token=token,
                             stage="Проверка тегов триггеров")
            for target in function_targets(result.get("triggers", [])):
                if target["functionId"] == function_id and target.get("functionTag") not in pinned:
                    raise DeploymentError("Триггер не закреплён за доступным тегом выпуска")
            if not result.get("nextPageToken"):
                break
            page["pageToken"] = result["nextPageToken"]


def list_versions(function_id, token):
    page = {"functionId": function_id, "pageSize": "100"}
    while True:
        result = request(f"{FUNCTIONS}/versions?" + urlencode(page), token=token, stage="Чтение списка версий")
        yield from result.get("versions", [])
        if not result.get("nextPageToken"):
            return
        page["pageToken"] = result["nextPageToken"]


def candidate_version(function_id, token):
    query = urlencode({"functionId": function_id, "tag": CANDIDATE})
    version = request(f"{FUNCTIONS}/versions:byTag?{query}", token=token, missing_ok=True,
                      stage="Чтение версии по тегу")
    if version is not None and (not version.get("id") or version.get("functionId") != function_id
                                or version.get("status") != "ACTIVE" or CANDIDATE not in (version.get("tags") or [])):
        raise DeploymentError("Не подтверждена активная версия candidate")
    return version


def operation_time(operation):
    stamp = operation.get("createdAt")
    match = re.fullmatch(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z", stamp) if isinstance(stamp, str) else None
    if not match:
        raise DeploymentError("Операция создания версии требует сверки. Не подтверждено время")
    return match[1] + (match[2] or "").ljust(9, "0")


def version_creation_key(function_id, reference, token, deploy_account, known_ids):
    resource = f"{FUNCTIONS}/functions/{function_id}"
    page = {"pageSize": "100"}
    latest = None
    latest_time = ""
    ambiguous = False
    newest_visible = newest_missing = ""
    while True:
        result = request(f"{resource}/operations?" + urlencode(page), token=token,
                         stage="Чтение операций создания версии")
        for operation in result.get("operations", []):
            metadata = operation.get("metadata") or {}
            if metadata.get("@type") != CREATE_VERSION_METADATA:
                continue
            if operation.get("createdBy") != deploy_account:
                raise DeploymentError("В истории функции обнаружена операция создания версии с другим инициатором")
            # Moving candidate can leave old versions untagged and subject to GC.
            # A missing latest creation still blocks another write.
            version_id = metadata.get("functionVersionId")
            if operation.get("done") is True and "error" not in operation and version_id:
                if version_id not in known_ids:
                    newest_missing = max(newest_missing, operation_time(operation))
                elif operation.get("createdAt"):
                    newest_visible = max(newest_visible, operation_time(operation))
                continue
            error = operation.get("error")
            if (operation.get("done") is not True or "response" in operation or not isinstance(error, dict)
                    or type(error.get("code")) is not int or error["code"] <= 0):
                raise DeploymentError("Операция создания версии требует сверки. Повторите проверку позже")
            if not isinstance(operation.get("id"), str) or not operation["id"]:
                raise DeploymentError("Не удалось определить последнюю операцию создания версии")
            order = operation_time(operation)
            if order > latest_time:
                latest, latest_time, ambiguous = operation, order, False
            elif order == latest_time and operation["id"] != latest["id"]:
                ambiguous = True
        if not result.get("nextPageToken"):
            break
        page["pageToken"] = result["nextPageToken"]

    if newest_missing and newest_missing >= newest_visible:
        raise DeploymentError("Операция создания версии требует сверки. Повторите проверку позже")
    identity = f"{resource}/versions/{reference}"
    if ambiguous:
        raise DeploymentError("Не удалось определить последнюю операцию создания версии")
    if latest is not None:
        # A stale view reuses the key of the next operation after the last visible, confirmed failure.
        identity += f"/after/{latest['id']}"
    return uuid5(NAMESPACE_URL, identity)


def select_candidate(function_id, description, environment, versions, token, expected_reference=None):
    # The alias moves. The release identity in YDB and the proof must not.
    if any(v.get("status") == "CREATING" for v in versions):
        raise DeploymentError("Версия ещё создаётся. Повторите запуск после завершения операции")
    existing = candidate_version(function_id, token)
    listed = [v["id"] for v in versions if CANDIDATE in (v.get("tags") or [])]
    if listed != ([existing["id"]] if existing else []):
        raise DeploymentError("Список версий и поиск по тегу расходятся. Повторите проверку позже")
    if existing:
        settings = existing.get("environment") or {}
        ref = settings.get("ZVENFIT_RELEASE_REF", "")
        if existing.get("description") == description and settings == {**environment, "ZVENFIT_RELEASE_REF": ref}:
            if not isinstance(ref, str) or not re.fullmatch(r"[0-9a-f]{32}", ref):
                raise DeploymentError("Не удалось подтвердить метку версии")
            if expected_reference is None or expected_reference == ref:
                return ref, existing
    if expected_reference:
        raise DeploymentError("Версия из согласованного version-proof недоступна для проверки")
    # Retries see the same predecessor until the new candidate is visible.
    previous = existing["id"] if existing else ""
    identity = f"{FUNCTIONS}/functions/{function_id}/{CANDIDATE}/{description}/{previous}"
    return uuid5(NAMESPACE_URL, identity).hex, None


def publish(sha, package, token, *, initialize, issuance_mode="paused", version_proof="", prepare_rows=False):
    if prepare_rows and (initialize or issuance_mode != "paused" or version_proof):
        raise DeploymentError("Подготовка таблиц требует отдельного запуска на паузе без инициализации и version-proof")
    if issuance_mode not in ISSUANCE_MODES or (initialize and issuance_mode != "paused"):
        raise DeploymentError("Инициализация доступна только при паузе выдачи")
    if initialize and version_proof:
        raise DeploymentError("Проверка по version-proof требует выключенной инициализации")
    if version_proof and not re.fullmatch(r"[0-9a-f]{32}\.[0-9a-f]{64}", version_proof):
        raise DeploymentError("Укажите полный version-proof из согласованного запуска")
    folder = os.environ["YC_FOLDER_ID"].strip()
    function_id = os.environ.get("YC_FUNCTION_ID", "").strip()
    deploy_account = os.environ["YC_DEPLOY_SA_ID"].strip()
    runtime_account = os.environ["YC_RUNTIME_SA_ID"].strip()
    endpoint = os.environ["YC_YDB_ENDPOINT"].strip()
    database = os.environ["YC_YDB_DATABASE"].strip()
    if (not all((folder, deploy_account, runtime_account))
            or not endpoint.startswith("grpcs://") or not database.startswith("/")):
        raise DeploymentError("Заполните параметры Cloud Functions и YDB")
    secrets = {key: os.environ.get(key, "") for key in RUNTIME_SECRET_KEYS}
    if not all(value.strip() for value in secrets.values()):
        raise DeploymentError("Заполните секреты окружения production в GitHub")
    version = {
        "runtime": "python312", "entrypoint": "cloud_function.handler",
        "resources": {"memory": str(256 * 1024 * 1024)}, "executionTimeout": "60s",
        "serviceAccountId": runtime_account,
        "environment": {"ZVENFIT_RELEASE_SHA": sha, "ZVENFIT_ISSUANCE_MODE": issuance_mode,
                        "ZVENFIT_YDB_ENDPOINT": endpoint, "ZVENFIT_YDB_DATABASE": database},
    }
    fallback_ipv4 = os.environ.get("ZVENFIT_TELEGRAM_API_FALLBACK_IPV4", "").strip()
    if fallback_ipv4:
        try:
            version["environment"]["ZVENFIT_TELEGRAM_API_FALLBACK_IPV4"] = str(IPv4Address(fallback_ipv4))
        except ValueError:
            raise DeploymentError("Укажите один IPv4-адрес в ZVENFIT_TELEGRAM_API_FALLBACK_IPV4") from None
    package_digest = sha256(package).hexdigest()
    # Keep runtime credentials out of release tags and descriptions.
    config_digest = sha256(json.dumps(version, sort_keys=True).encode()).hexdigest()
    description = f"Git {sha}, ZIP {package_digest}, configuration {config_digest}"
    environment = {**version["environment"], **secrets}
    verify_target(folder, function_id, token)
    versions = list(list_versions(function_id, token))
    reference, existing = select_candidate(function_id, description, environment, versions, token,
                                          version_proof.partition(".")[0] or None)
    environment["ZVENFIT_RELEASE_REF"] = reference
    if sum(len(key.encode()) + len(value.encode()) for key, value in environment.items()) > 4096:
        raise DeploymentError("Размер переменных окружения функции превышает 4 КиБ")

    if existing is None:
        verify_pinned_triggers(folder, function_id, versions, token)
        version_key = version_creation_key(function_id, reference, token, deploy_account, {v["id"] for v in versions})
        stage = "Создание версии"
        created = operation_result(request(f"{FUNCTIONS}/versions", token=token, stage=stage,
                                           idempotency_key=version_key, payload={
            **version, "tag": [CANDIDATE], "environment": environment, "functionId": function_id, "description": description,
            "content": b64encode(package).decode("ascii"),
        }), token, stage)
        existing = candidate_version(function_id, token)
        if existing is None or existing.get("id") != created.get("id"):
            raise DeploymentError("Созданная версия ещё не подтверждена по тегу")
    version_id = existing.get("id")
    if (not isinstance(version_id, str) or not version_id or existing.get("status") != "ACTIVE"
            or existing.get("description") != description or existing.get("functionId") != function_id
            or existing.get("environment") != environment):
        raise DeploymentError("Версия не подтверждена по тегу с ожидаемыми настройками")

    fingerprint = sha256(f"{reference}:{version_id}".encode()).hexdigest()
    selected_proof = f"{reference}.{fingerprint}"
    if version_proof and selected_proof != version_proof:
        raise DeploymentError("Выбранная версия не совпадает с согласованным version-proof")
    print(f"Кандидат выбран. SHA {sha}, режим {issuance_mode}, version-proof {selected_proof}", flush=True)
    operation = "prepare" if prepare_rows else "initialize" if initialize else "health"
    probe = request(f"https://functions.yandexcloud.net/{function_id}?tag={CANDIDATE}&integration=raw", token=token,
                    stage="Подготовка таблиц" if prepare_rows else "Инициализация YDB" if initialize else "Проверка health",
                    payload={"operation": operation, "expected_version": version_id}, timeout=65)
    if (probe.get("ok") is not True or probe.get("release") != sha or probe.get("operation") != operation
            or probe.get("storage") != "rows-v1" or probe.get("function_version") != version_id
            or probe.get("release_ref") != reference or probe.get("issuance_mode") != issuance_mode):
        raise DeploymentError("Функция не подтвердила готовность точной версии")
    if prepare_rows:
        print("Проверен источник и подготовлены таблицы. Перенос и переключение не выполнялись.")
    else:
        print("Кандидат прошёл проверку")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("package", type=Path)
    parser.add_argument("--initialize", action="store_true")
    parser.add_argument("--prepare-rows", action="store_true")
    parser.add_argument("--issuance-mode", choices=ISSUANCE_MODES, default="paused")
    parser.add_argument("--version-proof", default="", help="Only verify the original version for this proof")
    args = parser.parse_args()
    sha = os.environ.get("RELEASE_SHA", "")
    account = os.environ.get("YC_DEPLOY_SA_ID", "").strip()
    if (os.environ.get("GITHUB_EVENT_NAME") != "workflow_dispatch"
            or os.environ.get("GITHUB_REF") != "refs/heads/main"
            or sha != os.environ.get("GITHUB_SHA")
            or not re.fullmatch(r"[0-9a-f]{40}", sha) or not account):
        parser.error("Нужен явный запуск с точным SHA ветки main и аккаунтом выкладки")
    if args.initialize and args.issuance_mode != "paused":
        parser.error("Инициализация доступна только при паузе выдачи")
    if args.initialize and args.version_proof:
        parser.error("Проверка по version-proof требует выключенной инициализации")
    try:
        publish(sha, args.package.read_bytes(), exchange(account), initialize=args.initialize,
                issuance_mode=args.issuance_mode, version_proof=args.version_proof, prepare_rows=args.prepare_rows)
    except (DeploymentError, KeyError, OSError) as error:
        parser.exit(1, f"{error if isinstance(error, DeploymentError) else 'Не заданы параметры выкладки или недоступен пакет'}\n")


if __name__ == "__main__":
    main()
