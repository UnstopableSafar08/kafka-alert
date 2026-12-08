#!/bin/bash
# Kafka Topic Lag Monitor - Stop Script

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_DIR="$SCRIPT_DIR/pid"
PID_FILE="$PID_DIR/kafka_lag_monitor.pid"

stop_pid_file() {
    local pid_file="$1"
    local label="$2"
    [ -f "$pid_file" ] || return 0
    local pid
    pid=$(cat "$pid_file" 2>/dev/null)
    if [ -z "$pid" ]; then
        rm -f "$pid_file"
        return 0
    fi
    if kill -0 "$pid" 2>/dev/null; then
        kill "$pid"
        echo "Sent SIGTERM to $label (PID $pid)"
        for _ in {1..10}; do
            if ! kill -0 "$pid" 2>/dev/null; then
                echo "$label stopped gracefully"
                break
            fi
            sleep 1
        done
        if kill -0 "$pid" 2>/dev/null; then
            kill -9 "$pid"
            echo "Force killed $label (PID $pid)"
        fi
    else
        echo "$label (PID $pid) not running"
    fi
    rm -f "$pid_file"
}

echo "Stopping Kafka Topic Lag Monitor..."

stop_pid_file "$PID_FILE" "monitor"
# Clean up PID files/processes from older split deployments (new and legacy paths).
rm -f "$PID_DIR/kafka_lag_collector.pid" "$PID_DIR/kafka_lag_alerter.pid"
rm -f "$SCRIPT_DIR/kafka_lag_monitor.pid"
rm -f "$SCRIPT_DIR/kafka_lag_collector.pid" "$SCRIPT_DIR/kafka_lag_alerter.pid"
pkill -f "kafka_lag_monitor.py" 2>/dev/null || true

echo "Stopped"
