#!/bin/bash
# Kafka Topic Lag Monitor - Start/Restart Script
#
# One background process runs both internal jobs:
#   1. collector: broker health + consumer-group lag snapshots (every 5s)
#   2. alerter:   email/Teams alert firing (every 5min)
#
# The app also supports split roles (`--role collector` / `--role alerter`)
# for advanced deployments, but the default single process is easiest to run.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MONITOR_SCRIPT="$SCRIPT_DIR/kafka_lag_monitor.py"

# Runtime layout: logs/ for output, pid/ for the process id file, and state/
# for JSON state plus the collector -> alerter event spool.
LOG_DIR="$SCRIPT_DIR/logs"
PID_DIR="$SCRIPT_DIR/pid"
STATE_DIR="$SCRIPT_DIR/state"
mkdir -p "$LOG_DIR" "$PID_DIR" "$STATE_DIR/events"

LOG_FILE="$LOG_DIR/kafka_lag_monitor.log"
STDERR_LOG="$LOG_DIR/kafka_lag_monitor.err.log"
PID_FILE="$PID_DIR/kafka_lag_monitor.pid"

# Anchor relative paths to the application directory.
cd "$SCRIPT_DIR"

# Prefer a local virtual environment (offline/online install) when present.
PYTHON_BIN="$SCRIPT_DIR/venv/bin/python3"
if [ ! -x "$PYTHON_BIN" ]; then
    PYTHON_BIN="python3"
fi

# Load environment variables from .env file if present
if [ -f "$SCRIPT_DIR/.env" ]; then
    set -a
    source "$SCRIPT_DIR/.env"
    set +a
    echo "Loaded environment from .env"
fi

# Defaults keep runtime files under logs/ and state/. Explicit values from
# .env or the caller's environment take precedence.
export KAFKA_ALERT_LOG_FILE="${KAFKA_ALERT_LOG_FILE:-$LOG_FILE}"
export KAFKA_ALERT_FIRE_STATE_FILE="${KAFKA_ALERT_FIRE_STATE_FILE:-$STATE_DIR/kafka_alert_fire_state.json}"
export KAFKA_ALERT_EVENT_DIR="${KAFKA_ALERT_EVENT_DIR:-$STATE_DIR/events}"

stop_monitor() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE" 2>/dev/null)
        if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
            echo "Stopping existing monitor (PID: $PID)..."
            kill "$PID"
            for _ in {1..10}; do
                if ! kill -0 "$PID" 2>/dev/null; then
                    echo "Stopped monitor gracefully"
                    break
                fi
                sleep 1
            done
            if kill -0 "$PID" 2>/dev/null; then
                kill -9 "$PID"
                echo "Force killed monitor"
            fi
        fi
    fi
    # Also stop stray processes from older split deployments or manual runs.
    pkill -f "kafka_lag_monitor.py" 2>/dev/null || true
    rm -f "$PID_FILE"
    # Clean up PID files left by older split deployments (new and legacy paths).
    rm -f "$PID_DIR/kafka_lag_collector.pid" "$PID_DIR/kafka_lag_alerter.pid"
    rm -f "$SCRIPT_DIR/kafka_lag_collector.pid" "$SCRIPT_DIR/kafka_lag_alerter.pid"
    rm -f "$SCRIPT_DIR/kafka_lag_monitor.pid"
}

echo "Starting Kafka Topic Lag Monitor (single process, collector + alerter)..."

stop_monitor

# One-time migration: keep the alerter's last-fired state when moving from the
# legacy root-level layout to state/.
if [ "$KAFKA_ALERT_FIRE_STATE_FILE" = "$STATE_DIR/kafka_alert_fire_state.json" ] \
    && [ ! -f "$STATE_DIR/kafka_alert_fire_state.json" ] \
    && [ -f "$SCRIPT_DIR/kafka_alert_fire_state.json" ]; then
    mv "$SCRIPT_DIR/kafka_alert_fire_state.json" \
        "$STATE_DIR/kafka_alert_fire_state.json"
    echo "Migrated legacy fire state to $STATE_DIR/"
fi

if [ ! -f "$MONITOR_SCRIPT" ]; then
    echo "Error: $MONITOR_SCRIPT not found"
    exit 1
fi

nohup "$PYTHON_BIN" -u "$MONITOR_SCRIPT" --role all >> /dev/null 2>> "$STDERR_LOG" &
MONITOR_PID=$!
echo "$MONITOR_PID" > "$PID_FILE"

sleep 2
if kill -0 "$MONITOR_PID" 2>/dev/null; then
    echo "Monitor started with PID $MONITOR_PID"
else
    echo "Failed to start monitor. Check $LOG_FILE and $STDERR_LOG"
    rm -f "$PID_FILE"
    exit 1
fi

echo "Logs: tail -f $LOG_FILE"
echo "Stop: ./stop.sh"
