#!/usr/bin/env bash
# =============================================================================
# One-line installer for the Kafka Multi-Cluster Lag & Broker Health Monitor.
#
# Recommended (EL9, bundled offline wheels, starts the systemd service):
#   curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash
#
# Install Python dependencies from PyPI instead of the bundled wheels:
#   curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash -s -- --online
#
# Pin a tag or commit for repeatable installs:
#   curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/v1.0.0/install.sh | sudo bash -s -- --ref v1.0.0
#
# Safer: download, inspect, then run:
#   curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh -o /tmp/kafka-alert-install.sh
#   less /tmp/kafka-alert-install.sh
#   sudo bash /tmp/kafka-alert-install.sh
#
# Options:
#   --online             Install Python dependencies from PyPI
#   --offline            Install Python dependencies from bundled wheels (default)
#   --ref REF            Git ref to download when no local bundle exists (default: main)
#   --bundle-url URL     Download a specific production bundle tarball
#   --bundle-sha256 SHA  Verify the downloaded tarball (recommended for pinned installs)
#   --app-dir DIR        Install location (default: /opt/kafka-alert)
#   --python-bin PATH    Python interpreter for the venv (default: python3)
#   --skip-systemd       Install files only; do not enable/start the service
#   --dry-run            Download/extract and show what would run, without installing
#   -h, --help           Show this help
#
# Environment overrides (use `sudo -E` if they must survive sudo):
#   KAFKA_ALERT_REPO=owner/repo
#   KAFKA_ALERT_REF=main
#   KAFKA_ALERT_BUNDLE_URL=https://.../production-deployment.tar.gz
#   KAFKA_ALERT_BUNDLE_SHA256=<sha256 of the downloaded tarball>
#   KAFKA_ALERT_INSTALL_MODE=offline|online
# =============================================================================
if [ -z "${BASH_VERSION:-}" ]; then
    echo "ERROR: run this installer with bash, not sh." >&2
    exit 1
fi
set -euo pipefail

DEFAULT_REPO="UnstopableSafar08/kafka-alert"
REPO_SLUG="${KAFKA_ALERT_REPO:-$DEFAULT_REPO}"
REF="${KAFKA_ALERT_REF:-main}"
MODE="${KAFKA_ALERT_INSTALL_MODE:-offline}"
BUNDLE_URL="${KAFKA_ALERT_BUNDLE_URL:-}"
BUNDLE_SHA256="${KAFKA_ALERT_BUNDLE_SHA256:-}"
APP_DIR="${APP_DIR:-}"
PYTHON_BIN="${PYTHON_BIN:-}"
SKIP_SYSTEMD="${SKIP_SYSTEMD:-0}"
DRY_RUN=0

usage() {
    cat <<'EOF'
Kafka alert monitor one-line installer

Usage:
  curl -fsSL <install.sh URL> | sudo bash
  curl -fsSL <install.sh URL> | sudo bash -s -- [options]

Options:
  --online             Install Python dependencies from PyPI
  --offline            Install Python dependencies from bundled wheels (default)
  --ref REF            Git ref to download (default: main)
  --bundle-url URL     Download a specific production bundle tarball
  --bundle-sha256 SHA  Verify the downloaded tarball checksum
  --app-dir DIR        Install location (default: /opt/kafka-alert)
  --python-bin PATH    Python interpreter for the venv (default: python3)
  --skip-systemd       Install files only; do not enable/start the service
  --dry-run            Download/extract and show what would run, without installing
  -h, --help           Show this help

Examples:
  # Bundled wheels, start the service (default)
  curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash

  # Use PyPI instead of the bundled wheels
  curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash -s -- --online

  # Pin a release tag
  curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/v1.0.0/install.sh | sudo bash -s -- --ref v1.0.0

  # Pin and verify a downloaded bundle checksum
  curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/v1.0.0/install.sh | sudo bash -s -- \
    --bundle-url https://example.internal/kafka-alert/production-deployment.tar.gz \
    --bundle-sha256 <sha256>

  # Safer: inspect the script before running it
  curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh -o /tmp/kafka-alert-install.sh
  less /tmp/kafka-alert-install.sh
  sudo bash /tmp/kafka-alert-install.sh
EOF
}

die() {
    echo "ERROR: $*" >&2
    exit 1
}

# --- Parse options -----------------------------------------------------------
while [ "$#" -gt 0 ]; do
    case "$1" in
        --online) MODE="online" ;;
        --offline) MODE="offline" ;;
        --ref)
            [ "$#" -ge 2 ] || die "--ref requires a value"
            REF="$2"; shift ;;
        --ref=*) REF="${1#*=}" ;;
        --bundle-url)
            [ "$#" -ge 2 ] || die "--bundle-url requires a value"
            BUNDLE_URL="$2"; shift ;;
        --bundle-url=*) BUNDLE_URL="${1#*=}" ;;
        --bundle-sha256)
            [ "$#" -ge 2 ] || die "--bundle-sha256 requires a value"
            BUNDLE_SHA256="$2"; shift ;;
        --bundle-sha256=*) BUNDLE_SHA256="${1#*=}" ;;
        --app-dir)
            [ "$#" -ge 2 ] || die "--app-dir requires a value"
            APP_DIR="$2"; shift ;;
        --app-dir=*) APP_DIR="${1#*=}" ;;
        --python-bin)
            [ "$#" -ge 2 ] || die "--python-bin requires a value"
            PYTHON_BIN="$2"; shift ;;
        --python-bin=*) PYTHON_BIN="${1#*=}" ;;
        --skip-systemd) SKIP_SYSTEMD="1" ;;
        --dry-run) DRY_RUN=1 ;;
        -h|--help) usage; exit 0 ;;
        *) usage >&2; die "unknown option: $1" ;;
    esac
    shift
done

case "$MODE" in
    offline|online) ;;
    *) die "install mode must be 'offline' or 'online' (got: $MODE)" ;;
esac

if [ "$DRY_RUN" -ne 1 ] && [ "$(id -u)" -ne 0 ]; then
    die "run this installer as root, e.g. curl -fsSL <URL> | sudo bash"
fi

# The underlying installers read these from the environment.
if [ -n "$APP_DIR" ]; then
    export APP_DIR
fi
if [ -n "$PYTHON_BIN" ]; then
    export PYTHON_BIN
fi
export SKIP_SYSTEMD

# --- Locate a local bundle when run from a checkout --------------------------
SCRIPT_SOURCE="${BASH_SOURCE[0]:-}"
LOCAL_BUNDLE=""
if [ -n "$SCRIPT_SOURCE" ] && [ -f "$SCRIPT_SOURCE" ]; then
    SCRIPT_DIR="$(cd "$(dirname "$SCRIPT_SOURCE")" && pwd)"
    if [ -f "$SCRIPT_DIR/production-deployment/kafka_lag_monitor.py" ]; then
        LOCAL_BUNDLE="$SCRIPT_DIR/production-deployment"
    elif [ -f "$SCRIPT_DIR/kafka_lag_monitor.py" ] && [ -d "$SCRIPT_DIR/assets" ]; then
        LOCAL_BUNDLE="$SCRIPT_DIR"
    fi
fi

CLEANUP_DIR=""
cleanup() {
    if [ -n "$CLEANUP_DIR" ]; then
        rm -rf "$CLEANUP_DIR"
    fi
}
trap cleanup EXIT INT TERM

if [ -n "$LOCAL_BUNDLE" ]; then
    BUNDLE_DIR="$LOCAL_BUNDLE"
    echo "==> Using local deployment bundle: $BUNDLE_DIR"
else
    command -v curl >/dev/null 2>&1 || die "curl is required to download the bundle"
    command -v tar >/dev/null 2>&1 || die "tar is required to extract the bundle"

    CLEANUP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/kafka-alert-install.XXXXXX")"
    ARCHIVE="$CLEANUP_DIR/bundle.tar.gz"

    if [ -n "$BUNDLE_URL" ]; then
        DOWNLOAD_URL="$BUNDLE_URL"
    else
        DOWNLOAD_URL="https://github.com/${REPO_SLUG}/archive/${REF}.tar.gz"
    fi

    echo "==> Downloading: $DOWNLOAD_URL"
    if ! curl -fsSL --retry 3 --retry-delay 2 --connect-timeout 15 \
        "$DOWNLOAD_URL" -o "$ARCHIVE"; then
        die "download failed: $DOWNLOAD_URL"
    fi

    if [ -n "$BUNDLE_SHA256" ]; then
        if command -v sha256sum >/dev/null 2>&1; then
            ACTUAL_SHA256="$(sha256sum "$ARCHIVE" | awk '{print $1}')"
        elif command -v shasum >/dev/null 2>&1; then
            ACTUAL_SHA256="$(shasum -a 256 "$ARCHIVE" | awk '{print $1}')"
        else
            die "sha256sum/shasum not found; cannot verify KAFKA_ALERT_BUNDLE_SHA256"
        fi
        EXPECTED_SHA256="$(printf '%s' "$BUNDLE_SHA256" | tr 'A-F' 'a-f')"
        ACTUAL_SHA256="$(printf '%s' "$ACTUAL_SHA256" | tr 'A-F' 'a-f')"
        if [ "$ACTUAL_SHA256" != "$EXPECTED_SHA256" ]; then
            echo "  expected: $EXPECTED_SHA256" >&2
            echo "  actual:   $ACTUAL_SHA256" >&2
            die "bundle checksum mismatch"
        fi
        echo "==> Bundle checksum verified"
    fi

    mkdir -p "$CLEANUP_DIR/src"
    if ! tar -xzf "$ARCHIVE" -C "$CLEANUP_DIR/src" --strip-components=1; then
        die "could not extract the downloaded bundle"
    fi

    # Supports both a GitHub source archive (repo root) and the standalone
    # production-deployment.tar.gz (bundle root).
    if [ -f "$CLEANUP_DIR/src/production-deployment/kafka_lag_monitor.py" ]; then
        BUNDLE_DIR="$CLEANUP_DIR/src/production-deployment"
    elif [ -f "$CLEANUP_DIR/src/kafka_lag_monitor.py" ] && [ -d "$CLEANUP_DIR/src/assets" ]; then
        BUNDLE_DIR="$CLEANUP_DIR/src"
    else
        die "downloaded archive does not contain the deployment bundle"
    fi
fi

INSTALLER="$BUNDLE_DIR/assets/install-${MODE}.sh"
[ -f "$INSTALLER" ] || die "installer not found: $INSTALLER"

if [ "$DRY_RUN" -eq 1 ]; then
    echo "Dry run: bundle ready at $BUNDLE_DIR"
    echo "Would run: bash $INSTALLER"
    exit 0
fi

echo "==> Starting ${MODE} installer"
bash "$INSTALLER"
