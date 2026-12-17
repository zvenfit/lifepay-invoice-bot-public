"""Role and navigation checks against temporary data only."""
import tempfile
import unittest
from pathlib import Path

from billing import AMOUNTS, Billing, Denied
from chat import Chat
from database import connection
from staff import Staff


class Provider:
    def create(self, payload, attempt_id):
        return {"code": 0, "data": {"number": "bill-%s" % attempt_id,
                                    "paymentUrlWeb": "https://example.test/pay"}}


class AccessUX(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "state.sqlite3"
        self.staff = Staff(trainer=11001, owner=11002, manager=11003, admin=11002)
        self.b = Billing(self.path, provider=Provider(), staff=self.staff, clock=lambda: 1795874400)
        self.chat = Chat(self.b)

    def act(self, actor, action, **params):
        return self.chat.handle({"user_id": actor, "chat_id": actor, "chat_type": "private",
                                 "action": action, "params": params})

    def press(self, actor, button, **fields):
        return self.act(actor, button["action"], **{**button["params"], **fields})

    def invoice(self, actor):
        menu = self.act(actor, "new")
        quote = self.press(actor, menu["buttons"][0], note="Утро")
        return self.press(actor, next(b for b in quote["buttons"] if b["action"] == "confirm"))["order"]

    def test_combined_owner_admin_and_issuer_keeps_all_navigation(self):
        owner = self.staff.owner
        self.act(owner, "set_issuer", user_id=owner, enabled=True)
        actions = {b["action"] for b in self.act(owner, "home")["buttons"]}
        self.assertTrue({"new", "orders", "report", "issuer_access"} <= actions)
        invoice = self.invoice(owner)
        self.assertIn("Пометка: Утро", self.act(owner, "open", order_id=invoice["id"])["text"])
        self.assertTrue(any("Утро" in b["label"] for b in self.act(owner, "orders")["buttons"]))
        self.act(owner, "set_issuer", user_id=owner, enabled=False)
        actions = {b["action"] for b in self.act(owner, "home")["buttons"]}
        self.assertTrue({"orders", "report", "issuer_access"} <= actions)
        self.assertNotIn("new", actions)
        with self.assertRaises(Denied):
            self.act(owner, "new")

    def test_real_mode_blocks_synthetic_controls_and_demo_id_privileges(self):
        owner = self.staff.owner
        invoice = self.invoice(self.staff.trainer)
        actions = {b["action"] for b in self.act(owner, "open", order_id=invoice["id"])["buttons"]}
        self.assertFalse(actions.intersection({"attach", "release", "mock_email"}))
        for action in ("attach", "release", "mock_email"):
            with self.assertRaises(Denied):
                self.act(owner, action, order_id=invoice["id"])
        for action in ("sim_bill", "status", "set_fault", "network", "webhook", "receipt_event", "delivered"):
            with self.assertRaises(Denied):
                self.act(owner, action)
        for old_id in (101, 102, 201, 301, 302, 901):
            with self.assertRaises(Denied):
                self.act(old_id, "home")
        choices = self.act(owner, "issuer_access")["buttons"]
        self.assertFalse(any(b["params"].get("user_id") in (102, 901) for b in choices))

    def test_reconcile_date_bound_to_selected_paid_order(self):
        owner = self.staff.owner
        first = self.invoice(self.staff.trainer)
        second = self.invoice(self.staff.trainer)
        with connection(self.path, write=True) as db:
            db.execute("UPDATE attempts SET state='paid',code=10,paid_at=NULL,confirmed_at=?", (self.b.clock() + 1200,))
        buttons = self.act(owner, "open", order_id=first["id"])["buttons"]
        reconcile = next(b for b in buttons if b["action"] == "reconcile_payment")
        self.assertEqual(reconcile["params"]["number"], first["number"])
        with self.assertRaises(Denied):
            self.act(owner, "reconcile_payment", order_id=first["id"], number=second["number"],
                     amount="340.00", paid_at="2026-11-28T17:15:00+03:00")
        self.press(owner, reconcile, amount="340.00", paid_at="2026-11-28T17:15:00+03:00")
        with self.assertRaises(Denied):
            self.press(owner, reconcile, amount="340.00", paid_at="2026-11-28T17:15:00+03:00")

    def test_ten_prices_and_revocation_on_an_open_draft(self):
        owner, trainer = self.staff.owner, 11004
        self.act(owner, "set_issuer", user_id=str(trainer), enabled=True)
        for amount in AMOUNTS:
            menu = self.act(trainer, "new")
            self.assertEqual(len(menu["buttons"]), 10)
            price = next(b for b in menu["buttons"] if b["params"]["variant"] == f"rubles-{amount}")
            self.assertEqual(self.press(trainer, price)["order"]["amount_kopecks"], amount * 100)
        pending = self.act(trainer, "new")
        self.act(owner, "set_issuer", user_id=trainer, enabled=False)
        with self.assertRaises(Denied):
            self.press(trainer, pending["buttons"][0])
        for action in ("home", "orders", "open"):
            with self.assertRaises(Denied):
                self.act(trainer, action, order_id=pending["order"]["id"])


if __name__ == "__main__":
    unittest.main()
