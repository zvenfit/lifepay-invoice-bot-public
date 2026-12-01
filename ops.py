"""Offline snapshots and a local health check for the Telegram service."""
import argparse
from contextlib import closing, contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import sqlite3
import sys
import tempfile
import time

from database import DATABASES, connection, readonly, verify_runtime_pair
from pilot import BILL_STATUS_ERROR, Config
from telegram_bot import poll_lock

MANIFEST = "snapshot.json"


def digest(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"Отсутствует обычный файл {path.name}")
    checksum = sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(2**20), b""):
            checksum.update(chunk)
    return checksum.hexdigest()


def verify_databases(directory, mode):
    billing, telegram = (directory / name for name in DATABASES)
    with readonly(billing) as bills, readonly(telegram) as updates:
        for db in (bills, updates):
            if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise ValueError("SQLite не прошла проверку целостности")
            if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
                raise ValueError("SQLite содержит нарушенные связи")
        verify_runtime_pair(bills, updates, mode)


@contextmanager
def fresh_directory(destination):
    destination = destination.absolute()
    if destination.exists() or destination.is_symlink():
        raise ValueError("Выберите новый каталог: текущий уже существует")
    with tempfile.TemporaryDirectory(prefix=".lifepay-", dir=destination.parent) as temporary:
        staging = Path(temporary)
        yield staging
        if destination.exists() or destination.is_symlink():
            raise ValueError("Текущий каталог уже существует")
        # Both paths are on the same filesystem. Readers see only the completed set.
        staging.rename(destination)


def fsync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def runtime_directory(base, mode):
    return base / "rehearsal" if mode == "rehearsal" else base


def backup(base, destination, mode):
    source = runtime_directory(base, mode)
    if destination.resolve().is_relative_to(base.resolve()):
        raise ValueError("Храните снимок вне каталога данных")
    if not source.is_dir():
        raise ValueError("Каталог данных не найден")
    with poll_lock(base / ".maintenance.lock"):
        started_at = int(time.time())
        verify_databases(source, mode)
        with fresh_directory(destination) as staging:
            for name in DATABASES:
                # SQLite folds all committed WAL frames into the standalone file.
                with readonly(source / name) as live, closing(sqlite3.connect(staging / name)) as copy:
                    live.backup(copy)
                    if copy.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                        raise ValueError("Не удалось закрыть журнал SQLite в снимке")
                # Some SQLite builds leave shared-memory files after switching modes.
                (staging / (name + "-shm")).unlink(missing_ok=True)
            verify_databases(staging, mode)
            metadata = {"version": 1, "mode": mode, "created_at": started_at,
                        "sha256": {name: digest(staging / name) for name in DATABASES}}
            (staging / MANIFEST).write_text(json.dumps(metadata) + "\n", encoding="utf-8")
            sync_snapshot(staging, MANIFEST)
        fsync_directory(destination.absolute().parent)
        (source / ".backup-at").touch()


def sync_snapshot(directory, marker):
    for name in (*DATABASES, marker):
        with (directory / name).open("rb") as file:
            os.fsync(file.fileno())
    fsync_directory(directory)


def read_snapshot(directory, mode):
    manifest = directory / MANIFEST
    if manifest.is_symlink() or not manifest.is_file():
        raise ValueError("Манифест снимка не найден")
    metadata = json.loads(manifest.read_text(encoding="utf-8"))
    if (not isinstance(metadata, dict) or metadata.get("version") != 1 or metadata.get("mode") != mode
            or type(metadata.get("created_at")) is not int or not 0 < metadata["created_at"] <= time.time()
            or not isinstance(metadata.get("sha256"), dict) or set(metadata["sha256"]) != set(DATABASES)):
        raise ValueError("Манифест не соответствует формату или выбранному режиму")
    for name in DATABASES:
        if any(os.path.lexists(directory / (name + suffix)) for suffix in ("-wal", "-shm", "-journal")):
            raise ValueError("Снимок должен содержать самостоятельные файлы SQLite без журналов")
        if digest(directory / name) != metadata["sha256"][name]:
            raise ValueError(f"Контрольная сумма {name} не совпадает с манифестом")
    return metadata


def verify(directory, mode):
    metadata = read_snapshot(directory, mode)
    verify_databases(directory, mode)
    return metadata


def invalidate_telegram_actions(path):
    with connection(path, write=True) as state:
        state.execute("DELETE FROM telegram_buttons")
        state.execute("DELETE FROM telegram_forms")
        state.execute("UPDATE telegram_updates SET reply=NULL")


def restore(source, destination, mode):
    metadata = read_snapshot(source, mode)
    with fresh_directory(destination) as staging:
        for name in DATABASES:
            shutil.copyfile(source / name, staging / name)
            if digest(staging / name) != metadata["sha256"][name]:
                raise ValueError("Снимок изменился во время копирования")
        verify_databases(staging, mode)
        marker = ".restore-hold"
        (staging / marker).write_text(f"{metadata['created_at']}\n", encoding="ascii")
        invalidate_telegram_actions(staging / "telegram.sqlite3")
        sync_snapshot(staging, marker)
    fsync_directory(destination.absolute().parent)


def health(directory, minimum_free, maximum_backup_age):
    problems = []
    now = time.time()
    for name, limit, description in (
        (".telegram-heartbeat", 180, "Telegram не подтверждает опрос"),
        (".billing-heartbeat", 300, "Остановилось обновление статусов LIFE PAY"),
        (".backup-at", maximum_backup_age * 3600, "Нет свежего снимка SQLite"),
    ):
        path = directory / name
        if not path.is_file() or now - path.stat().st_mtime > limit:
            problems.append(description)
    if (directory / BILL_STATUS_ERROR).is_file():
        problems.append("LIFE PAY не вернул корректный ответ ни на один запрос статуса в последнем цикле запросов")
    if shutil.disk_usage(directory).free < minimum_free * 2**20:
        problems.append("Мало свободного места на диске")
    with readonly(directory / "billing.sqlite3") as db:
        disputes, receipts, dates = db.execute("""SELECT
            COUNT(CASE WHEN active=1 AND (state='unknown' OR (state='review' AND
                (url IS NULL OR code IS NULL OR code NOT IN (0,15)))) THEN 1 END),
            COUNT(CASE WHEN state='paid' AND (receipt='problem' OR (receipt='pending'
                AND confirmed_at<=?)) THEN 1 END),
            COUNT(CASE WHEN state='paid' AND paid_at IS NULL THEN 1 END)
            FROM attempts""", (now - 86400,)).fetchone()
    if disputes or receipts:
        problems.append(f"На сверке счетов: {disputes}. Чеков с ошибкой или ожидающих более суток: {receipts}")
    print(f"Оплаты с неуточнённой датой: {dates}")
    for problem in problems:
        print(problem, file=sys.stderr)
    return bool(problems)


def positive(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("Ожидается положительное число")
    return number


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action in ("backup", "verify", "restore", "health"):
        command = actions.add_parser(action)
        command.add_argument("--rehearsal", action="store_true")
        if action in ("backup", "health"):
            command.add_argument("--config", required=True, type=Path)
        if action in ("backup", "restore"):
            command.add_argument("--destination", required=True, type=Path)
        if action in ("verify", "restore"):
            command.add_argument("--source", required=True, type=Path)
        if action == "health":
            command.add_argument("--minimum-free-mib", type=positive, default=512)
            command.add_argument("--maximum-backup-age-hours", type=positive, default=26)
    args = parser.parse_args(argv)
    mode = "rehearsal" if args.rehearsal else "pilot"
    os.umask(0o077)
    try:
        if args.action in ("backup", "health"):
            config = Config.read(args.config)
        if args.action == "backup":
            backup(config.data_dir, args.destination, mode)
        elif args.action == "restore":
            restore(args.source, args.destination, mode)
        elif args.action == "verify":
            verify(args.source, mode)
        else:
            return int(health(runtime_directory(config.data_dir, mode), args.minimum_free_mib,
                              args.maximum_backup_age_hours))
    except (sqlite3.Error, OSError, ValueError) as exc:
        print(f"Проверка: {exc}", file=sys.stderr)
        return 1
    print("Комплект SQLite проверен.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
