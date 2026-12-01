#!/bin/sh
set -eu
cd "$(dirname "$0")"
exec /usr/bin/env python3 -B pilot.py rehearse --config pilot.local.json
