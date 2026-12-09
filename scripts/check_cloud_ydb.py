"""Exercise the real YDB driver against a disposable database on loopback."""
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time

import ydb
import ydb.iam

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cloud_function import TIMER
from cloud_state import LEASE_SECONDS, StateUnavailable, YdbState, query_session_pool, restore_pair
from database import connection
from test_cloud import CloudTest


def denied(operation):
    try:
        operation()
    except StateUnavailable:
        return
    raise AssertionError("YDB accepted a stale or concurrent write")


def check(pool):
    sdk_clock = [time.time()]
    state = YdbState(pool, ydb, clock=lambda: sdk_clock[0])
    state.create_schema()
    with state.lease(initialize=True) as (_, snapshot):
        if snapshot:
            raise ValueError("Для прогона нужна новая локальная YDB без данных")

    case = CloudTest()
    case.setUp()
    case.state = state
    confirmation = case.invoice_confirmation()
    saved = state.acquire("first")
    denied(lambda: state.acquire("next"))
    sdk_clock[0] += LEASE_SECONDS + 1
    assert state.acquire("next") == saved
    denied(lambda: state.save("first", saved))
    state.release("first")
    denied(lambda: state.acquire("third"))
    state.release("next")

    case.invoke(confirmation)
    case.invoke(confirmation)
    assert len(case.provider.creations) == 1
    case.provider.paid.add("1")
    case.now += 60
    case.invoke({"messages": [{"event_metadata": {"event_type": TIMER}}]})
    with state.lease() as (_, snapshot), TemporaryDirectory() as temporary:
        directory = Path(temporary)
        restore_pair(directory, snapshot)
        with connection(directory / "billing.sqlite3") as db:
            assert [tuple(row) for row in db.execute("SELECT number,state FROM attempts")] == [("1", "paid")]
        with connection(directory / "telegram.sqlite3") as db:
            assert db.execute("SELECT 1 FROM telegram_updates WHERE update_id=?",
                              (confirmation["update_id"],)).fetchone() is not None


def main():
    driver = ydb.Driver(endpoint="grpc://127.0.0.1:2136", database="/local", credentials=ydb.AnonymousCredentials())
    try:
        driver.wait(timeout=45)
        with query_session_pool(ydb, driver) as pool:
            check(pool)
    finally:
        driver.stop()
    print("YDB проверена. Запись под старым владением отклонена, повтор не создал второй счёт, таймер сохранил оплату.")


if __name__ == "__main__":
    main()
