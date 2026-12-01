"""Run the acceptance suite with synthetic roles and outgoing sockets blocked."""
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]


def main():
    with TemporaryDirectory(prefix="zvenfit-check-") as temporary:
        directory = Path(temporary)
        (directory / "sitecustomize.py").write_text(
            "import socket\n"
            "def deny(*args, **kwargs):\n"
            "    raise AssertionError('Outgoing network is disabled for acceptance tests')\n"
            "socket.socket.connect = deny\n"
            "socket.socket.connect_ex = deny\n"
            "socket.getaddrinfo = deny\n",
            encoding="utf-8",
        )
        config = json.loads((ROOT / "pilot.example.json").read_text(encoding="utf-8"))
        config.update(trainer_id=101, owner_id=102, manager_id=103)
        config["invoice"] = {"prices_rubles": [340, 875], "description": "Учебный счёт за занятие"}
        fixture = directory / "pilot.synthetic.json"
        fixture.write_text(json.dumps(config), encoding="utf-8")
        env = {key: value for key, value in os.environ.items() if not key.startswith(("ZVENFIT_", "PYTHON"))}
        env["PYTHONPATH"] = str(directory)
        for args in (
            ("pilot.py", "check"),
            ("pilot.py", "check", "--config", str(fixture)),
            ("-m", "unittest", "discover", "-v"),
        ):
            subprocess.run([sys.executable, "-B", *args], cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
