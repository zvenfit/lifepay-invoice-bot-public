"""Exercise paired snapshots and restoring a read-only issuance window offline."""
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
import json
from pathlib import Path
import sqlite3
import tempfile
from threading import Event
import unittest
from unittest.mock import patch

from billing import AMOUNTS, ApprovedIssue, Billing, Denied
from chat import Chat
from database import connection
from ops import DATABASES, MANIFEST, backup, digest, health, restore, verify
from pilot import BILL_STATUS_ERROR, Config, bind_accounts, bind_transport, poll_bills, start
from simulator import payment_time
from staff import Staff
from telegram_bot import TelegramBot, poll_lock


class SnapshotAcceptance(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.base = self.root / "live"
        self.runtime = self.base / "rehearsal"
        self.runtime.mkdir(parents=True)
        self.staff = Staff(101, 102, 103, 102)
        self.clock = lambda: payment_time("2026-11-30T22:00:00+03:00")
        self.billing = Billing(self.runtime / DATABASES[0], clock=self.clock, staff=self.staff, rehearsal=True)
        self.state = self.runtime / DATABASES[1]
        bind_transport(self.state, bind_accounts(self.billing.path, "local-simulator", "9901"))
        self.api = type("Telegram", (), {"bot_id": "9901", "call": lambda *args: None})()
        TelegramBot(Chat(self.billing), self.api, self.state, clock=self.clock)

    def test_backup_recovers_wal_permissions_payments_and_update_claims(self):
        trainer, owner, manager = self.staff.trainer, self.staff.owner, self.staff.manager
        for path in (self.billing.path, self.state):
            reader = sqlite3.connect(path)
            self.addCleanup(reader.close)
            reader.execute("BEGIN")
            reader.execute("SELECT * FROM sqlite_master").fetchall()
        first = self.billing.draft(trainer)
        self.billing.choose(trainer, first, f"rubles-{AMOUNTS[1]}", "Утро")
        self.billing.confirm(trainer, first)
        number = self.billing.details(trainer, first)[1][0]["number"]
        self.billing.simulate_payment(owner, first, number)
        second = self.billing.draft(trainer)
        self.billing.choose(trainer, second, f"rubles-{AMOUNTS[1]}", "Вечер")
        self.billing.set_issuer(owner, 104, True)
        self.billing.set_issuer(owner, 104, False)
        update = {"update_id":42,"message":{"text":"/start","chat":{"id":trainer,"type":"private"},
                  "from":{"id":trainer,"is_bot":False}}}

        TelegramBot(Chat(self.billing), self.api, self.state, clock=self.clock).process_update(update)
        for path in (self.billing.path, self.state):
            self.assertGreater(Path(str(path) + "-wal").stat().st_size, 0)

        snapshot = self.root / "snapshot"
        backup(self.base, snapshot, "rehearsal")
        self.assertEqual({file.name for file in snapshot.iterdir()}, {*DATABASES, "snapshot.json"})
        verify(snapshot, "rehearsal")
        (snapshot / (DATABASES[0] + "-wal")).touch()
        with self.assertRaisesRegex(ValueError, "без журналов"):
            verify(snapshot, "rehearsal")
        (snapshot / (DATABASES[0] + "-wal")).unlink()

        recovered_base = self.root / "recovered"
        recovered_base.mkdir()
        recovered = recovered_base / "rehearsal"
        restore(snapshot, recovered, "rehearsal")
        self.assertTrue((recovered / ".restore-hold").is_file())
        def check_hold(chat, api, state, *, on_poll):
            self.assertEqual(state, recovered / DATABASES[1])
            self.assertIsNone(chat.b.approved_issue)
            with self.assertRaises(Denied):
                chat.b.confirm(trainer, second)
            with self.assertRaises(Denied):
                chat.b.draft(trainer)
            with self.assertRaises(Denied):
                chat.b.approved_order(trainer, approval.reference)
        approval = ApprovedIssue("approved-before-restore", trainer, 875)
        with patch("pilot.bot_lock_directory", return_value=self.root / "locks"), \
                patch("telegram_bot.run_polling", side_effect=check_hold) as runner:
            start(Config(self.staff, recovered_base, 60, issuance_paused=True, approved_issue=approval),
                  "9901:fixture", rehearsal=True)
            runner.assert_called_once()
        billing = Billing(recovered / DATABASES[0], clock=self.clock, staff=self.staff, rehearsal=True)
        for actor in (owner, manager):
            report = Chat(billing).handle({"user_id":actor,"chat_id":actor,"chat_type":"private",
                                          "action":"report"})["report"]
            self.assertTrue(report.endswith("875 ₽"))
        self.assertFalse(billing.issuer_status(104))
        with connection(recovered / DATABASES[1]) as db:
            self.assertEqual([tuple(row) for row in db.execute("SELECT update_id,reply FROM telegram_updates")],
                             [(42, None)])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM telegram_buttons").fetchone()[0], 0)
        with connection(recovered / DATABASES[0]) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM sim_requests").fetchone()[0], 1)
        with self.assertRaisesRegex(ValueError, "уже существует"):
            restore(snapshot, recovered, "rehearsal")
        with (snapshot / DATABASES[1]).open("ab") as stream:
            stream.write(b"corruption")
        other = self.root / "other"
        with self.assertRaisesRegex(ValueError, "Контрольная сумма"):
            restore(snapshot, other, "rehearsal")
        self.assertFalse(other.exists())

    def test_legacy_runtime_column_is_read_without_rewriting_it(self):
        with connection(self.billing.path, write=True) as db:
            db.execute("ALTER TABLE club_runtime RENAME COLUMN initial_issuer TO previous_issuer")
        reopened = Billing(self.billing.path, clock=self.clock, staff=self.staff, rehearsal=True)
        self.assertTrue(reopened.issuer_status(self.staff.trainer))
        snapshot = self.root / "legacy"
        backup(self.base, snapshot, "rehearsal")
        verify(snapshot, "rehearsal")
        with connection(snapshot / DATABASES[0]) as db:
            columns = [row["name"] for row in db.execute("PRAGMA table_info(club_runtime)")]
        self.assertEqual(columns, ["id", "mode", "previous_issuer"])

    def test_incomplete_billing_history_is_rejected_before_backup_restore_or_start(self):
        snapshot = self.root / "snapshot"
        backup(self.base, snapshot, "rehearsal")
        with connection(self.billing.path, write=True) as db:
            db.execute("DROP TABLE attempts")
        with self.assertRaisesRegex(ValueError, "таблицы заказов или попыток"):
            backup(self.base, self.root / "bad-backup", "rehearsal")
        with self.assertRaisesRegex(ValueError, "таблицы заказов или попыток"):
            Billing(self.billing.path, clock=self.clock, staff=self.staff, rehearsal=True)
        with connection(self.billing.path) as db:
            self.assertIsNone(db.execute("SELECT 1 FROM sqlite_master WHERE name='attempts'").fetchone())
        self.assertFalse((self.root / "bad-backup").exists())

        with connection(snapshot / DATABASES[0], write=True) as db:
            db.execute("ALTER TABLE attempts RENAME COLUMN number TO missing_number")
        manifest = snapshot / MANIFEST
        metadata = json.loads(manifest.read_text())
        metadata["sha256"][DATABASES[0]] = digest(snapshot / DATABASES[0])
        manifest.write_text(json.dumps(metadata))
        recovered = self.root / "recovered"
        with self.assertRaisesRegex(ValueError, "столбцы истории"):
            verify(snapshot, "rehearsal")
        with self.assertRaisesRegex(ValueError, "столбцы истории"):
            restore(snapshot, recovered, "rehearsal")
        self.assertFalse(recovered.exists())

    def test_snapshot_without_account_fingerprint_fails_verify_and_restore(self):
        snapshot = self.root / "backup"
        backup(self.base, snapshot, "rehearsal")
        with connection(snapshot / DATABASES[0], write=True) as db:
            db.execute("ALTER TABLE pilot_account RENAME COLUMN fingerprint TO lost")
        manifest = snapshot / MANIFEST
        metadata = json.loads(manifest.read_text())
        metadata["sha256"][DATABASES[0]] = digest(snapshot / DATABASES[0])
        manifest.write_text(json.dumps(metadata))
        recovered = self.root / "recovered"
        with self.assertRaisesRegex(ValueError, "данные привязки"):
            verify(snapshot, "rehearsal")
        with self.assertRaisesRegex(ValueError, "данные привязки"):
            restore(snapshot, recovered, "rehearsal")
        self.assertFalse(recovered.exists())

    def test_backup_refuses_a_running_service_and_health_detects_missing_polls(self):
        snapshot = self.root / "snapshot"
        with poll_lock(self.base / ".maintenance.lock"):
            with self.assertRaisesRegex(ValueError, "уже запущен"):
                backup(self.base, snapshot, "rehearsal")
        self.assertFalse(snapshot.exists())
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as errors:
            self.assertTrue(health(self.runtime, 1, 26))
        self.assertIn("Telegram", errors.getvalue())
        self.assertIn("LIFE PAY", errors.getvalue())
        backup(self.base, snapshot, "rehearsal")
        for name in (".telegram-heartbeat", ".billing-heartbeat"):
            (self.runtime / name).touch()
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            self.assertFalse(health(self.runtime, 1, 26))

    def test_health_reports_provider_failure_while_the_worker_is_running(self):
        backup(self.base, self.root / "snapshot", "rehearsal")
        (self.runtime / ".telegram-heartbeat").touch()
        heartbeat = self.runtime / ".billing-heartbeat"
        provider_error = self.runtime / BILL_STATUS_ERROR
        stop = Event()
        observed = []

        def check_after_cycle(_timeout):
            with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as errors:
                observed.append(health(self.runtime, 1, 26))
            self.assertTrue(heartbeat.is_file())
            if len(observed) < 3:
                self.assertTrue(provider_error.is_file())
                self.assertIn("LIFE PAY не вернул корректный ответ", errors.getvalue())
            else:
                self.assertFalse(provider_error.exists())
                stop.set()

        with patch.object(self.billing, "sync", side_effect=(False, None, True)), \
                patch.object(stop, "wait", side_effect=check_after_cycle):
            poll_bills(self.billing, stop, heartbeat)
        self.assertEqual(observed, [True, True, False])
