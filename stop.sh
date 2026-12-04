#!/bin/bash
# Kafka Topic Lag Monitor - Stop Script

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PID_FILE="$SCRIPT_DIR/kafka_lag_monitor.pid"

echo "Stopping Kafka Topic Lag Monitor..."

if [ ! -f "$PID_FILE" ]; then
    echo "PID file not found. Monitor may not be running."
    # Try to find and kill by process name
    pkill -f "kafka_lag_monitor.py" 2>/dev/null && echo "Killed by process name" || echo "No process found"
    exit 0
fi

PID=$(cat "$PID_FILE" 2>/dev/null)

if [ -z "$PID" ]; then
    echo "PID file empty"
    rm -f "$PID_FILE"
    exit 1
fi

if kill -0 "$PID" 2>/dev/null; then
    kill "$PID"
    echo "Sent SIGTERM to PID $PID"
    
    # Wait for graceful shutdown
    for i in {1..10}; do
        if ! kill -0 "$PID" 2>/dev/null; then
            echo "Monitor stopped gracefully"
            rm -f "$PID_FILE"
            exit 0
        fi
        sleep 1
    done
    
    # Force kill if still running
    if kill -0 "$PID" 2>/dev/null; then
        kill -9 "$PID"
        echo "Force killed PID $PID"
    fi
else
    echo "Process $PID not running"
fi

rm -f "$PID_FILE"
echo "Stopped"