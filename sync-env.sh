#!/bin/bash
# =============================================================================
# Add missing KEY=VALUE entries from .env.example to .env.
#
# - Existing values in .env are never changed.
# - Only active (uncommented) keys from .env.example are added.
# - A missing .env is created from .env.example with mode 0600.
#
# Usage:
#   ./sync-env.sh
#   ENV_FILE=/etc/sysconfig/kafka-alert ./sync-env.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="${ENV_FILE:-$SCRIPT_DIR/.env}"
EXAMPLE_FILE="${EXAMPLE_FILE:-$SCRIPT_DIR/.env.example}"

if [ ! -f "$EXAMPLE_FILE" ]; then
    echo "ERROR: example file not found: $EXAMPLE_FILE" >&2
    exit 1
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "No env file found; creating $ENV_FILE from $EXAMPLE_FILE"
    (umask 077 && cp "$EXAMPLE_FILE" "$ENV_FILE")
    chmod 600 "$ENV_FILE" 2>/dev/null || true
    echo "Created $ENV_FILE - review its values before starting the monitor."
    exit 0
fi

added=0
while IFS= read -r line || [ -n "$line" ]; do
    # Skip blank lines and comments (optional keys stay commented).
    case "$line" in
        ''|\#*) continue ;;
    esac

    # Trim leading whitespace.
    line="${line#"${line%%[![:space:]]*}"}"
    key="${line%%=*}"

    # Only accept shell-style variable names.
    if ! printf '%s\n' "$key" | grep -Eq '^[A-Za-z_][A-Za-z0-9_]*$'; then
        continue
    fi

    # Keep existing values, including "export KEY=" lines.
    if grep -Eq "^[[:space:]]*(export[[:space:]]+)?${key}=" "$ENV_FILE"; then
        continue
    fi

    if [ "$added" -eq 0 ]; then
        {
            echo ""
            echo "# ============================================================================="
            echo "# Added by sync-env.sh on $(date '+%Y-%m-%d %H:%M:%S')"
            echo "# Values copied from .env.example - review before starting the monitor."
            echo "# ============================================================================="
        } >> "$ENV_FILE"
    fi

    printf '%s\n' "$line" >> "$ENV_FILE"
    echo "  + $key"
    added=$((added + 1))
done < "$EXAMPLE_FILE"

if [ "$added" -eq 0 ]; then
    echo "No missing variables. $ENV_FILE is in sync with $EXAMPLE_FILE."
else
    chmod 600 "$ENV_FILE" 2>/dev/null || true
    echo
    echo "Added $added missing variable(s) to $ENV_FILE."
    echo "Review the appended values before restarting the monitor."
fi
