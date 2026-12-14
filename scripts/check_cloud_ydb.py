"""Exercise the real YDB driver against a disposable database on loopback."""
from pathlib import Path
import secrets
import sys
import unittest

import ydb
import ydb.iam

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cloud_state import YdbState, query_session_pool
from invoice_store import Rows
from test_rows import RowTests


def check(pool):
    state = YdbState(pool, ydb)

    class LocalYdbTests(RowTests):
        @staticmethod
        def make_store():
            return Rows(state, "test_" + secrets.token_hex(6) + "_")

    suite = unittest.defaultTestLoader.loadTestsFromTestCase(LocalYdbTests)
    if not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful():
        raise SystemExit(1)


def main():
    driver = ydb.Driver(endpoint="grpc://127.0.0.1:2136", database="/local", credentials=ydb.AnonymousCredentials())
    try:
        driver.wait(timeout=45)
        with query_session_pool(ydb, driver) as pool:
            check(pool)
    finally:
        driver.stop()
    print("Проверены перенос, повторная доставка и отчёт во время опроса на локальной YDB.")


if __name__ == "__main__":
    main()
