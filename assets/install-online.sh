#!/bin/bash
# =============================================================================
# Online installer for the Kafka Multi-Cluster Alert Monitor on EL9.
#
# Run from the repository checkout:
#   sudo ./assets/install-online.sh
#
# Unlike install-offline.sh, this script downloads the pinned Python
# dependencies from PyPI (or an internal mirror) and installs missing base
# packages with dnf. Afterwards it enables the systemd service.
#
# Useful environment variables:
#   PYTHON_BIN=/usr/bin/python3.9     Python interpreter to build the venv with
#   SKIP_SYSTEMD=1                    Install files only, do not enable/start
#   APP_DIR=/opt/kafka-alert           Install location
#   PIP_INDEX_URL=...                 Optional PyPI mirror
#   PIP_EXTRA_INDEX_URL=...           Optional additional package index
#   HTTPS_PROXY=...                   Optional proxy for package downloads
# =============================================================================
set -euo pipefail

ASSETS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(dirname "$ASSETS_DIR")"
APP_DIR="${APP_DIR:-/opt/kafka-alert}"
VENV_DIR="$APP_DIR/venv"
STATE_DIR="/var/lib/kafka-alert"
SERVICE_NAME="kafka-alert.service"
SERVICE_PATH="/etc/systemd/system/$SERVICE_NAME"
PYTHON_BIN="${PYTHON_BIN:-python3}"

if [ "$(id -u)" -ne 0 ]; then
    echo "ERROR: run this installer as root: sudo $0" >&2
    exit 1
fi

if [ ! -f "$REPO_DIR/kafka_lag_monitor.py" ]; then
    echo "ERROR: kafka_lag_monitor.py not found in $REPO_DIR" >&2
    exit 1
fi

if [ ! -f "$ASSETS_DIR/requirements.txt" ]; then
    echo "ERROR: requirements.txt not found in $ASSETS_DIR" >&2
    exit 1
fi

echo "==> Checking base packages"
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
    if command -v dnf >/dev/null 2>&1; then
        echo "Python not found; installing python3 and python3-pip with dnf"
        dnf install -y python3 python3-pip
        PYTHON_BIN="python3"
    else
        echo "ERROR: $PYTHON_BIN not found. Install Python 3.9+ and retry." >&2
        exit 1
    fi
fi

echo "==> Checking Python version"
"$PYTHON_BIN" - <<'PY'
import sys
if sys.version_info < (3, 9):
    raise SystemExit(
        f"Python 3.9+ is required, found {sys.version.split()[0]}. "
        "Set PYTHON_BIN=/usr/bin/python3.9 and retry."
    )
print(f"Using Python {sys.version.split()[0]}")
PY

echo "==> Creating service account"
if ! id kafkaalert >/dev/null 2>&1; then
    useradd --system --user-group \
        --home-dir "$STATE_DIR" \
        --shell /sbin/nologin kafkaalert
    echo "Created user kafkaalert"
else
    echo "User kafkaalert already exists"
fi

echo "==> Installing application to $APP_DIR"
install -d -m 0755 "$APP_DIR"
install -m 0644 "$REPO_DIR/kafka_lag_monitor.py" "$APP_DIR/kafka_lag_monitor.py"
if [ -f "$REPO_DIR/README.md" ]; then
    install -m 0644 "$REPO_DIR/README.md" "$APP_DIR/README.md"
fi

# Copy the asset bundle unless we are already running from the installed copy.
if [ "$ASSETS_DIR" != "$APP_DIR/assets" ]; then
    rm -rf "$APP_DIR/assets"
    mkdir -p "$APP_DIR/assets"
    cp -a "$ASSETS_DIR/." "$APP_DIR/assets/"
fi

echo "==> Creating virtual environment"
rm -rf "$VENV_DIR"
if ! "$PYTHON_BIN" -m venv "$VENV_DIR"; then
    if command -v dnf >/dev/null 2>&1; then
        echo "venv creation failed; installing python3-pip and retrying"
        dnf install -y python3-pip
        rm -rf "$VENV_DIR"
        "$PYTHON_BIN" -m venv "$VENV_DIR"
    else
        echo "ERROR: could not create venv. Install python3-pip (EL9) or" >&2
        echo "       python3-venv (Debian/Ubuntu) and retry." >&2
        exit 1
    fi
fi

echo "==> Installing Python dependencies from PyPI"
"$VENV_DIR/bin/python" -m pip install \
    --disable-pip-version-check \
    --no-cache-dir \
    --upgrade pip
"$VENV_DIR/bin/python" -m pip install \
    --disable-pip-version-check \
    --no-cache-dir \
    -r "$ASSETS_DIR/requirements.txt"

echo "==> Verifying imports"
"$VENV_DIR/bin/python" - <<'PY'
from importlib.metadata import version
import kafka
import requests
print(f"kafka-python {version('kafka-python')}, requests {version('requests')}")
PY

echo "==> Setting permissions"
chown -R root:root "$APP_DIR"
chmod -R a+rX "$APP_DIR"
install -d -o kafkaalert -g kafkaalert -m 0750 \
    "$STATE_DIR" \
    "$STATE_DIR/logs" \
    "$STATE_DIR/pid" \
    "$STATE_DIR/state" \
    "$STATE_DIR/state/events"

echo "==> Installing systemd unit"
install -m 0644 "$REPO_DIR/kafka-alert.service" "$SERVICE_PATH"

if [ ! -f /etc/sysconfig/kafka-alert ]; then
    echo "WARNING: /etc/sysconfig/kafka-alert does not exist."
    echo "         The service will start, but SMTP/Teams alerts will be empty."
    echo "         Create it from .env before relying on alerts; see README.md."
fi

if command -v restorecon >/dev/null 2>&1; then
    restorecon -Rv "$APP_DIR" "$SERVICE_PATH" >/dev/null || true
fi

if command -v systemctl >/dev/null 2>&1; then
    systemctl daemon-reload
    if [ "${SKIP_SYSTEMD:-0}" = "1" ]; then
        echo "SKIP_SYSTEMD=1: unit installed but not started"
    else
        systemctl enable --now "$SERVICE_NAME"
        systemctl --no-pager --full status "$SERVICE_NAME" || true
    fi
else
    echo "systemctl not found: unit installed but not started"
fi

echo
echo "Online installation complete."
echo "  Application : $APP_DIR"
echo "  Logs        : $STATE_DIR/logs/kafka_lag_monitor.log"
echo "  State       : $STATE_DIR/state/"
echo "  PID dir     : $STATE_DIR/pid/"
echo "  Service     : $SERVICE_PATH"
echo "  Journal     : journalctl -u kafka-alert -f"
echo
echo "Next: edit /etc/sysconfig/kafka-alert for SMTP/Teams overrides,"
echo "      then: sudo systemctl restart kafka-alert"
