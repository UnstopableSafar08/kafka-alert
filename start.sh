#!/bin/bash
# Kafka Topic Lag Monitor - Start/Restart Script

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MONITOR_SCRIPT="$SCRIPT_DIR/kafka_lag_monitor.py"
LOG_FILE="$SCRIPT_DIR/kafka_lag_monitor.log"
PID_FILE="$SCRIPT_DIR/kafka_lag_monitor.pid"

# Prefer a local virtual environment (offline install) when present.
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

echo "Starting Kafka Topic Lag Monitor..."

# Function to stop existing monitor
stop_monitor() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE" 2>/dev/null)
        if [ -n "$PID" ] && kill -0 "$PID" 2>/dev/null; then
            echo "Stopping existing monitor (PID: $PID)..."
            kill "$PID"
            # Wait for graceful shutdown
            for i in {1..10}; do
                if ! kill -0 "$PID" 2>/dev/null; then
                    echo "Stopped gracefully"
                    break
                fi
                sleep 1
            done
            # Force kill if still running
            if kill -0 "$PID" 2>/dev/null; then
                kill -9 "$PID"
                echo "Force killed"
            fi
        fi
    fi
    # Also kill any stray processes
    pkill -f "kafka_lag_monitor.py" 2>/dev/null || true
    rm -f "$PID_FILE"
}

# Stop existing if running
stop_monitor

# Check Python script exists
if [ ! -f "$MONITOR_SCRIPT" ]; then
    echo "Error: $MONITOR_SCRIPT not found"
    exit 1
fi

# Start monitor in background with unbuffered output (-u flag)
nohup "$PYTHON_BIN" -u "$MONITOR_SCRIPT" >> "$LOG_FILE" 2>&1 &
MONITOR_PID=$!

# Save PID
echo $MONITOR_PID > "$PID_FILE"

# Verify it started
sleep 2
if kill -0 $MONITOR_PID 2>/dev/null; then
    echo "Monitor started with PID $MONITOR_PID"
    echo "Logs: tail -f $LOG_FILE"
    echo "Stop: ./stop.sh"
else
    echo "Failed to start monitor. Check logs: $LOG_FILE"
    rm -f "$PID_FILE"
    exit 1
fi