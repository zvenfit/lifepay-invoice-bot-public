"""Build a deterministic function package or prepare a verified SQLite import."""
import argparse
from base64 import b64encode
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import sys
from zipfile import ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[1]
MODULES = ("billing", "chat", "cloud_function", "cloud_state", "database", "employees", "lifepay",
           "invoice_billing", "invoice_store", "invoice_runtime", "invoice_migration", "payment_qr",
           "ops", "pilot", "simulator", "staff", "telegram_bot", "telegram_help", "telegram_timing", "telegram_transport")


def package(destination):
    sources = [(f"{module}.py", f"{module}.py") for module in MODULES]
    sources.append(("cloud-requirements.txt", "requirements.txt"))
    with ZipFile(destination, "w") as archive:
        for source, target in sources:
            archive.writestr(ZipInfo(target), (ROOT / source).read_bytes())


def verify_version(expected_version, version_proof):
    if not isinstance(expected_version, str) or not expected_version.strip():
        raise ValueError("Укажите ID согласованной версии Cloud Functions")
    expected_version = expected_version.strip()
    if not isinstance(version_proof, str):
        raise ValueError("Укажите version-proof из запуска выкладки")
    reference, _, fingerprint = version_proof.partition(".")
    if (not re.fullmatch(r"[0-9a-f]{32}", reference)
            or fingerprint != sha256(f"{reference}:{expected_version}".encode()).hexdigest()):
        raise ValueError("ID версии не совпадает с version-proof из запуска выкладки")
    return expected_version, reference


def prepare_import(source, destination, *, expected_version, version_proof):
    expected_version, _ = verify_version(expected_version, version_proof)
    sys.path.insert(0, str(ROOT))
    from cloud_state import snapshot_pair
    from ops import verify

    verify(source, "pilot")
    event = {"operation": "initialize", "expected_version": expected_version,
             "snapshot": b64encode(snapshot_pair(source)).decode("ascii")}
    # Do not overwrite a previous export or make customer data world-readable.
    with os.fdopen(os.open(destination, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as output:
        json.dump(event, output, separators=(",", ":"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", nargs="?", type=Path)
    parser.add_argument("--sqlite-backup", type=Path, help="Create a private import payload instead of a code package")
    parser.add_argument("--verify-version", action="store_true", help="Print the verified release reference, independent of tags")
    parser.add_argument("--expected-version", help="Cloud Functions version ID to verify")
    parser.add_argument("--version-proof", help="Version proof from the approved workflow run")
    args = parser.parse_args()
    try:
        if args.verify_version:
            if args.output is not None or args.sqlite_backup is not None:
                parser.error("--verify-version takes no output or --sqlite-backup")
            _, reference = verify_version(args.expected_version, args.version_proof)
            print(reference)
        elif args.output is None:
            parser.error("Specify the output path")
        elif args.sqlite_backup is None:
            if args.expected_version is not None or args.version_proof is not None:
                parser.error("Version options require --sqlite-backup or --verify-version")
            package(args.output)
        else:
            if not args.expected_version or not args.expected_version.strip() or not args.version_proof:
                parser.error("--sqlite-backup requires --expected-version and --version-proof")
            prepare_import(args.sqlite_backup, args.output, expected_version=args.expected_version,
                           version_proof=args.version_proof)
    except ValueError as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
