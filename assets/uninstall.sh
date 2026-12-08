#!/bin/bash
# =============================================================================
# Uninstall the Kafka Multi-Cluster Alert Monitor.
#
# Usage:
#   ./uninstall.sh                  # auto: systemd if root + unit installed,
#                                   #       otherwise local cleanup
#   ./uninstall.sh --local          # local run: stop monitor, remove runtime files
#   sudo ./uninstall.sh --systemd   # systemd install: unit, app, state, user
#   sudo ./uninstall.sh --all       # both local and systemd cleanup
#
# Options:
#   --local       Local cleanup
#   --systemd     Remove the systemd service, app, state, config, and user
#   --all         Run both local and systemd cleanup
#   --keep-data   Keep state/logs (state/, logs/, /var/lib/kafka-alert)
#   -y, --yes     Do not ask for confirmation
#   -h, --help    Show this help
#
# The project source directory is never deleted. Remove it manually if needed.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

SERVICE_NAME="kafka-alert.service"
SERVICE_PATH="/etc/systemd/system/$SERVICE_NAME"
APP_DIR="${APP_DIR:-/opt/kafka-alert}"
STATE_DIR="${STATE_DIR:-/var/lib/kafka-alert}"
SYSCONFIG_FILE="/etc/sysconfig/kafka-alert"
SERVICE_USER="kafkaalert"

MODE=""
KEEP_DATA=0
ASSUME_YES=0

usage() {
    cat <<'EOF'
Uninstall the Kafka Multi-Cluster Alert Monitor.

Usage:
  ./uninstall.sh                  Auto: systemd if root + unit installed,
                                  otherwise local cleanup
  ./uninstall.sh --local          Local run cleanup
  sudo ./uninstall.sh --systemd   Remove systemd service, app, state, user
  sudo ./uninstall.sh --all       Both local and systemd cleanup

Options:
  --local       Local cleanup
  --systemd     Remove the systemd service, app, state, config, and user
  --all         Run both local and systemd cleanup
  --keep-data   Keep state/logs (state/, logs/, /var/lib/kafka-alert)
  -y, --yes     Do not ask for confirmation
  -h, --help    Show this help

The project source directory is never deleted.
EOF
}

for arg in "$@"; do
    case "$arg" in
        --local) MODE="local" ;;
        --systemd) MODE="systemd" ;;
        --all) MODE="all" ;;
        --keep-data) KEEP_DATA=1 ;;
        -y|--yes) ASSUME_YES=1 ;;
        -h|--help) usage; exit 0 ;;
        *)
            echo "ERROR: unknown option: $arg" >&2
            usage >&2
            exit 1
            ;;
    esac
done

if [ -z "$MODE" ]; then
    if [ "$(id -u)" -eq 0 ] && [ -f "$SERVICE_PATH" ]; then
        MODE="systemd"
    else
        MODE="local"
    fi
fi

if [ "$MODE" = "systemd" ] || [ "$MODE" = "all" ]; then
    if [ "$(id -u)" -ne 0 ]; then
        echo "ERROR: --systemd and --all must run as root: sudo $0 $*" >&2
        exit 1
    fi
fi

# Refuse obviously unsafe removal targets.
case "$SCRIPT_DIR" in
    ""|"/"|"."|"..")
        echo "ERROR: refusing unsafe script directory '$SCRIPT_DIR'" >&2
        exit 1
        ;;
esac
for target in "$APP_DIR" "$STATE_DIR"; do
    case "$target" in
        ""|"/"|"."|".."|"/bin"|"/boot"|"/dev"|"/etc"|"/home"|"/lib"|"/lib64"|\
        "/opt"|"/proc"|"/root"|"/sbin"|"/sys"|"/tmp"|"/usr"|"/var")
            echo "ERROR: refusing unsafe removal target '$target'" >&2
            exit 1
            ;;
    esac
done

echo "Uninstall plan (mode: $MODE):"
if [ "$MODE" = "local" ] || [ "$MODE" = "all" ]; then
    echo "  - Stop the local monitor"
    echo "  - Remove $SCRIPT_DIR/pid"
    echo "  - Remove $SCRIPT_DIR/venv, __pycache__, and .env"
    if [ "$KEEP_DATA" -eq 1 ]; then
        echo "  - Keep $SCRIPT_DIR/logs and $SCRIPT_DIR/state"
    else
        echo "  - Remove $SCRIPT_DIR/logs and $SCRIPT_DIR/state"
    fi
fi
if [ "$MODE" = "systemd" ] || [ "$MODE" = "all" ]; then
    echo "  - Disable and remove $SERVICE_NAME"
    echo "  - Remove $APP_DIR"
    if [ "$KEEP_DATA" -eq 1 ]; then
        echo "  - Keep $STATE_DIR"
    else
        echo "  - Remove $STATE_DIR"
    fi
    echo "  - Remove $SYSCONFIG_FILE"
    echo "  - Remove the $SERVICE_USER user/group"
fi

if [ "$ASSUME_YES" -ne 1 ]; then
    if [ ! -t 0 ]; then
        echo "ERROR: no terminal for confirmation; rerun with --yes" >&2
        exit 1
    fi
    printf 'Continue? [y/N] '
    read -r answer
    case "$answer" in
        y|Y|yes|YES) ;;
        *)
            echo "Aborted."
            exit 0
            ;;
    esac
fi

if [ "$MODE" = "systemd" ] || [ "$MODE" = "all" ]; then
    echo "==> Stopping and disabling systemd service"
    if command -v systemctl >/dev/null 2>&1; then
        systemctl disable --now "$SERVICE_NAME" 2>/dev/null || true
    fi

    echo "==> Removing systemd unit"
    rm -f -- "$SERVICE_PATH"
    if command -v systemctl >/dev/null 2>&1; then
        systemctl daemon-reload 2>/dev/null || true
        systemctl reset-failed "$SERVICE_NAME" 2>/dev/null || true
    fi

    echo "==> Removing application"
    rm -rf -- "$APP_DIR"

    echo "==> Removing runtime data and configuration"
    if [ "$KEEP_DATA" -eq 1 ]; then
        echo "    kept $STATE_DIR (--keep-data)"
    else
        rm -rf -- "$STATE_DIR"
    fi
    rm -f -- "$SYSCONFIG_FILE"

    echo "==> Removing service account"
    if id "$SERVICE_USER" >/dev/null 2>&1; then
        userdel "$SERVICE_USER" 2>/dev/null || true
    fi
    if getent group "$SERVICE_USER" >/dev/null 2>&1; then
        groupdel "$SERVICE_USER" 2>/dev/null || true
    fi
fi

if [ "$MODE" = "local" ] || [ "$MODE" = "all" ]; then
    echo "==> Stopping local monitor"
    if [ -x "$SCRIPT_DIR/stop.sh" ]; then
        "$SCRIPT_DIR/stop.sh" || true
    else
        PID_FILE="$SCRIPT_DIR/pid/kafka_lag_monitor.pid"
        if [ -f "$PID_FILE" ]; then
            PID="$(cat "$PID_FILE" 2>/dev/null || true)"
            if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
                kill "$PID" 2>/dev/null || true
            fi
        fi
        pkill -f "kafka_lag_monitor.py" 2>/dev/null || true
        rm -f -- "$PID_FILE"
    fi

    echo "==> Removing local runtime files"
    rm -rf -- "$SCRIPT_DIR/pid"
    if [ "$KEEP_DATA" -eq 1 ]; then
        echo "    kept $SCRIPT_DIR/logs and $SCRIPT_DIR/state (--keep-data)"
    else
        rm -rf -- "$SCRIPT_DIR/logs" "$SCRIPT_DIR/state"
    fi

    echo "==> Removing local virtual environment and configuration"
    rm -rf -- "$SCRIPT_DIR/venv" "$SCRIPT_DIR/__pycache__"
    rm -f -- "$SCRIPT_DIR/.env"
fi

echo
echo "Uninstall complete."
if [ "$KEEP_DATA" -eq 1 ]; then
    echo "Data kept:"
    if [ "$MODE" = "local" ] || [ "$MODE" = "all" ]; then
        echo "  $SCRIPT_DIR/logs"
        echo "  $SCRIPT_DIR/state"
    fi
    if [ "$MODE" = "systemd" ] || [ "$MODE" = "all" ]; then
        echo "  $STATE_DIR"
    fi
fi
echo "The project source directory was not deleted."
