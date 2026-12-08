#!/usr/bin/env python3
"""
Kafka Consumer Group Lag Monitor with Two-Stage Alerting

Job 1 (collector) checks one or more Kafka clusters for consumer group lag and
broker health, then writes atomic JSON events to a local spool.

Job 2 (alerter) reads those events on a separate interval, applies lag/broker
de-duplication and re-alert rules, and sends email + Microsoft Teams alerts.

Both jobs run inside one process/service by default (`--role all`); the
`--role collector` and `--role alerter` modes are available for advanced
split deployments.

- Calculates actual lag: end_offset - committed_offset per partition
- Checks every cluster independently and sends separate alert cards per cluster
- Alert cards show the cluster name only - broker IPs are never displayed
- Detects lag resolution and sends "lag cleared" notifications
- Monitors broker/cluster health (down, unreachable, timeout, auth, TLS)
- Sends broker recovery notifications when connectivity is restored
- Exact lag values on cards (`3`, `1000`, `10600`, `1250000`)
- Excludes selected consumer groups globally or per cluster
- Configurable collect/alert intervals, lag threshold, timeouts and re-alerts
"""

import argparse
import time
import smtplib
import ssl
import requests
import json
import os
import re
import html
import tempfile
import threading
import uuid
from datetime import datetime, timedelta, timezone as dt_timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from kafka import KafkaAdminClient

try:  # Linux/macOS; the alert service is deployed on EL9
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None

try:  # Python 3.9+ (EL9 default)
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover - very old Python
    ZoneInfo = None


DEFAULT_TIMEZONE = "Asia/Kathmandu"


def _resolve_timezone(name):
    """Return (tzinfo, resolved_name); fall back to Nepal time on failure."""
    if ZoneInfo is not None:
        try:
            return ZoneInfo(name), name
        except Exception as exc:
            print(f"[CONFIG] Timezone {name!r} unavailable ({exc}); "
                  f"using {DEFAULT_TIMEZONE}")
            try:
                return ZoneInfo(DEFAULT_TIMEZONE), DEFAULT_TIMEZONE
            except Exception:
                pass
    # Fixed +05:45 fallback (Asia/Kathmandu has no DST)
    return dt_timezone(timedelta(hours=5, minutes=45)), DEFAULT_TIMEZONE


def _timezone_abbreviation(tz, name):
    """Short label shown next to timestamps (NPT for Asia/Kathmandu)."""
    if name == "Asia/Kathmandu":
        return "NPT"
    now = datetime.now(tz)
    label = now.strftime("%Z")
    if label and not label.startswith(("+", "-")):
        return label
    offset = now.utcoffset() or timedelta(0)
    total_minutes = int(offset.total_seconds() // 60)
    sign = "+" if total_minutes >= 0 else "-"
    total_minutes = abs(total_minutes)
    return f"UTC{sign}{total_minutes // 60:02d}:{total_minutes % 60:02d}"


TIMEZONE_NAME = (os.environ.get("KAFKA_ALERT_TIMEZONE") or DEFAULT_TIMEZONE).strip()
TIMEZONE, TIMEZONE_NAME = _resolve_timezone(TIMEZONE_NAME)
TIMEZONE_ABBR = _timezone_abbreviation(TIMEZONE, TIMEZONE_NAME)


def _env_flag(name, default):
    """Read a boolean environment override (1/true/yes/on)."""
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_int(name, default):
    """Read an integer environment override, falling back on invalid values."""
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        print(f"[CONFIG] Ignoring invalid {name}={raw!r}; using {default}")
        return default


def format_ts_12h(ts=None):
    """Format timestamp in the configured timezone: 'YYYY-MM-DD hh:mm:ss AM/PM TZ'."""
    moment = datetime.fromtimestamp(time.time() if ts is None else ts, tz=TIMEZONE)
    return f"{moment.strftime('%Y-%m-%d %I:%M:%S %p')} {TIMEZONE_ABBR}"


def format_next_check_12h(interval_seconds):
    """Format next check time as 12-hour clock: 'hh:mm AM/PM TZ'."""
    moment = datetime.fromtimestamp(time.time() + interval_seconds, tz=TIMEZONE)
    return f"{moment.strftime('%I:%M %p')} {TIMEZONE_ABBR}"


def format_next_alert_fire(interval_seconds):
    """Format next alert fire time as 12-hour clock: 'hh:mm AM/PM TZ'."""
    moment = datetime.fromtimestamp(time.time() + interval_seconds, tz=TIMEZONE)
    return f"{moment.strftime('%I:%M %p')} {TIMEZONE_ABBR}"


# =============================================================================
# CONFIGURATION
# =============================================================================

# -----------------------------------------------------------------------------
# KAFKA CLUSTERS
# -----------------------------------------------------------------------------
# Add one entry per Kafka cluster. Each cluster is checked independently and
# produces its own email + Teams alert cards. Alert cards show only the cluster
# name below - broker IPs are used internally and are never displayed.
#
#   name                     : Unique display name shown on every alert card
#   brokers                  : Bootstrap broker addresses for health checks and lag queries
#   consumer_groups          : Optional per-cluster override. None = use the global list.
#   excluded_consumer_groups : Optional list of groups to ignore. None = use the
#                              global CONSUMER_GROUPS_TO_EXCLUDE list.
#
# List all 3+ brokers per cluster so one failed broker does not make the whole
# cluster unreachable.
#
# Optional per-cluster security overrides (default: plaintext, no auth):
#   "security_protocol": "SSL" | "SASL_PLAINTEXT" | "SASL_SSL"
#   "sasl_mechanism":    "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
#   "sasl_username":     "..."
#   "sasl_password":     "..."   (prefer KAFKA_CLUSTERS_JSON / env over source)
#   "ssl_cafile":        "/etc/kafka/ca.pem"
#   "ssl_certfile":      "/etc/kafka/client.pem"  (mTLS, optional)
#   "ssl_keyfile":       "/etc/kafka/client.key"  (mTLS, optional)
#   "ssl_check_hostname": true
KAFKA_CLUSTERS = [
    {
        "name": "prod-primary",
        "brokers": [
            "10.13.134.161:9092",
            "10.13.134.162:9092",
            "10.13.134.163:9092",
        ],
    },
    {
        "name": "prod-secondary",
        "brokers": [
            "10.10.10.4:9092",
            "10.10.10.5:9092",
            "10.10.10.6:9092",
        ],
    },    
    # Example second cluster with SASL_SSL - uncomment and update:
    # {
    #     "name": "prod-secure",
    #     "brokers": [
    #         "10.13.134.181:9093",
    #         "10.13.134.182:9093",
    #         "10.13.134.183:9093",
    #     ],
    #     "security_protocol": "SASL_SSL",
    #     "sasl_mechanism": "SCRAM-SHA-512",
    #     "sasl_username": "kafka-alert",
    #     "sasl_password": "REPLACE_ME",
    #     "ssl_cafile": "/etc/kafka/ca.pem",
    #     "ssl_check_hostname": True,
    # },
]

# Optional: define clusters as JSON in the environment instead of editing this
# file (keeps credentials out of source control when used with a secret store).
# Example:
#   KAFKA_CLUSTERS_JSON='[{"name":"prod","brokers":["b1:9093"],"security_protocol":"SASL_SSL",...}]'
_clusters_json = os.environ.get("KAFKA_CLUSTERS_JSON", "").strip()
if _clusters_json:
    try:
        _parsed_clusters = json.loads(_clusters_json)
        if isinstance(_parsed_clusters, list):
            KAFKA_CLUSTERS = _parsed_clusters
        else:
            print("[CONFIG] KAFKA_CLUSTERS_JSON must be a JSON array - using built-in KAFKA_CLUSTERS")
    except Exception as exc:
        print(f"[CONFIG] Ignoring invalid KAFKA_CLUSTERS_JSON: {exc} - using built-in KAFKA_CLUSTERS")

# Consumer groups to monitor (set to None to monitor all groups, or specify list).
# This applies to every cluster unless the cluster defines "consumer_groups".
CONSUMER_GROUPS_TO_MONITOR = None  # Monitor all groups

# Consumer groups to ignore entirely, even if they appear in the monitor list.
# This applies to every cluster unless the cluster defines
# "excluded_consumer_groups". Env override (comma-separated):
#   KAFKA_ALERT_EXCLUDED_CONSUMER_GROUPS=console-consumer,test-group
CONSUMER_GROUPS_TO_EXCLUDE = [
    group.strip()
    for group in os.environ.get(
        "KAFKA_ALERT_EXCLUDED_CONSUMER_GROUPS", ""
    ).split(",")
    if group.strip()
]

# Alert threshold: lag per group will trigger alert if >= this value
LAG_THRESHOLD = 1

# Maximum groups listed on one alert card. Keeps Teams webhook payloads small
# and email bodies readable; every group is still written to the log file.
MAX_GROUPS_IN_CARD = max(
    1, min(_env_int("KAFKA_ALERT_MAX_GROUPS_IN_CARD", 30), 100)
)

# -----------------------------------------------------------------------------
# TWO-STAGE PIPELINE
# -----------------------------------------------------------------------------
# Job 1 (collector) checks every cluster's broker health + consumer-group lag
# and writes one JSON event per cluster per cycle. Job 2 (alerter) reads those
# events, applies de-duplication/realert rules, and sends email/Teams alerts.
#
# Run both jobs in one process (default, backward compatible):
#   python3 kafka_lag_monitor.py --role all
# Or run them as two separate processes (advanced; the single service is
# simpler and recommended):
#   python3 kafka_lag_monitor.py --role collector
#   python3 kafka_lag_monitor.py --role alerter
#
# Use --once to run a single collector or alerter cycle (systemd timers/cron).
COLLECT_INTERVAL = max(1, _env_int("KAFKA_ALERT_COLLECT_INTERVAL", 5))
ALERT_INTERVAL = max(1, _env_int("KAFKA_ALERT_ALERT_INTERVAL", 300))

if (
    os.environ.get("KAFKA_ALERT_BROKER_CHECK_INTERVAL")
    and not os.environ.get("KAFKA_ALERT_COLLECT_INTERVAL")
):
    print(
        "[CONFIG] KAFKA_ALERT_BROKER_CHECK_INTERVAL is no longer used; "
        "set KAFKA_ALERT_COLLECT_INTERVAL instead (default 5s)"
    )

# 0 = re-alert on every firing while lag persists (legacy behavior).
# Set a number of seconds to suppress repeat lag alerts for that long.
LAG_REALERT_INTERVAL = max(0, _env_int("KAFKA_ALERT_LAG_REALERT_INTERVAL", 0))

# Broker health re-alert interval. 0 = only alert when the state changes.
BROKER_REALERT_INTERVAL = max(0, _env_int("KAFKA_ALERT_BROKER_REALERT_INTERVAL", 1800))

# Event spool shared by the two jobs. Files are written atomically by the
# collector and consumed by the alerter.
EVENT_DIR = os.environ.get("KAFKA_ALERT_EVENT_DIR", "state/events")
EVENT_MAX_FILES = max(100, _env_int("KAFKA_ALERT_EVENT_MAX_FILES", 5000))
EVENT_STALE_SECONDS = max(
    COLLECT_INTERVAL * 3,
    _env_int("KAFKA_ALERT_EVENT_STALE_SECONDS", 60),
)

# Alerter state file. With multiple clusters, each entry is keyed by cluster
# name. Relative paths are fine for local runs; systemd overrides them with
# absolute paths under /var/lib/kafka-alert.
ALERT_STATE_FILE = os.environ.get(
    "KAFKA_ALERT_FIRE_STATE_FILE", "state/kafka_alert_fire_state.json"
)

# Log file configuration
LOG_FILE = os.environ.get("KAFKA_ALERT_LOG_FILE", "logs/kafka_lag_monitor.log")
LOG_LEVEL = os.environ.get("KAFKA_ALERT_LOG_LEVEL", "INFO").upper()  # DEBUG, INFO, WARNING, ERROR
# Rotate to <log>.1 once the file reaches this size (one backup is kept).
# 0 disables rotation; useful when an external logrotate job manages the file.
LOG_MAX_BYTES = max(0, _env_int("KAFKA_ALERT_LOG_MAX_BYTES", 50 * 1024 * 1024))

# Broker / cluster health monitoring
BROKER_HEALTH_ENABLED = True
BROKER_CHECK_TIMEOUT_SECONDS = 10       # Per-broker connect/metadata timeout

# Role selected by CLI --role or KAFKA_ALERT_ROLE. Validated in main().
ALERT_ROLE = os.environ.get("KAFKA_ALERT_ROLE", "all").strip().lower()


# =============================================================================
# KAFKA SECURITY / AUTHENTICATION
# =============================================================================
# Defaults keep plaintext, unauthenticated clusters working. For TLS/SASL set
# the variables below or add per-cluster overrides to KAFKA_CLUSTERS.
#
#   security_protocol : PLAINTEXT | SSL | SASL_PLAINTEXT | SASL_SSL
#   sasl_mechanism    : PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
KAFKA_SECURITY_PROTOCOL = os.environ.get(
    "KAFKA_ALERT_SECURITY_PROTOCOL", "PLAINTEXT"
).strip().upper()
KAFKA_SASL_MECHANISM = os.environ.get(
    "KAFKA_ALERT_SASL_MECHANISM", "PLAIN"
).strip().upper()
KAFKA_SASL_USERNAME = os.environ.get("KAFKA_ALERT_SASL_USERNAME", "")
KAFKA_SASL_PASSWORD = os.environ.get("KAFKA_ALERT_SASL_PASSWORD", "")
KAFKA_SSL_CAFILE = os.environ.get("KAFKA_ALERT_SSL_CAFILE", "")
KAFKA_SSL_CERTFILE = os.environ.get("KAFKA_ALERT_SSL_CERTFILE", "")
KAFKA_SSL_KEYFILE = os.environ.get("KAFKA_ALERT_SSL_KEYFILE", "")
KAFKA_SSL_KEY_PASSWORD = os.environ.get("KAFKA_ALERT_SSL_KEY_PASSWORD", "")
KAFKA_SSL_CHECK_HOSTNAME = _env_flag("KAFKA_ALERT_SSL_CHECK_HOSTNAME", True)
KAFKA_REQUEST_TIMEOUT_MS = _env_int("KAFKA_ALERT_REQUEST_TIMEOUT_MS", 10000)

KAFKA_VALID_SECURITY_PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
KAFKA_VALID_SASL_MECHANISMS = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
KAFKA_CLUSTER_SECURITY_KEYS = (
    "security_protocol", "sasl_mechanism", "sasl_username", "sasl_password",
    "ssl_cafile", "ssl_certfile", "ssl_keyfile", "ssl_key_password",
    "ssl_check_hostname",
)


# =============================================================================
# KAFKA CLUSTERS FROM ENVIRONMENT VARIABLES
# =============================================================================
# Read clusters defined as KAFKA_CLUSTER_N_NAME, KAFKA_CLUSTER_N_BROKERS, etc.
# This happens after KAFKA_CLUSTER_SECURITY_KEYS is defined so it can use it.
# Numbered variables starting from 1; first missing NAME stops the list.
def _load_clusters_from_env_vars():
    """Load clusters from KAFKA_CLUSTER_N_* environment variables."""
    clusters = []
    index = 1
    while True:
        name = os.environ.get(f"KAFKA_CLUSTER_{index}_NAME")
        if not name:
            break
        brokers_str = os.environ.get(f"KAFKA_CLUSTER_{index}_BROKERS", "").strip()
        if not brokers_str:
            print(f"[CONFIG] KAFKA_CLUSTER_{index}_NAME set but KAFKA_CLUSTER_{index}_BROKERS missing - skipping")
            index += 1
            continue
        brokers = [b.strip() for b in brokers_str.split(",") if b.strip()]
        security = {}
        for key in KAFKA_CLUSTER_SECURITY_KEYS:
            val = os.environ.get(f"KAFKA_CLUSTER_{index}_{key.upper()}")
            if val is not None and val != "":
                security[key] = val
        consumer_groups_str = os.environ.get(f"KAFKA_CLUSTER_{index}_CONSUMER_GROUPS", "").strip()
        consumer_groups = None
        if consumer_groups_str:
            consumer_groups = [g.strip() for g in consumer_groups_str.split(",") if g.strip()]
        excluded_groups_str = os.environ.get(
            f"KAFKA_CLUSTER_{index}_EXCLUDED_CONSUMER_GROUPS", ""
        ).strip()
        excluded_consumer_groups = None
        if excluded_groups_str:
            excluded_consumer_groups = [
                g.strip() for g in excluded_groups_str.split(",") if g.strip()
            ]
        cluster_entry = {
            "name": name.strip(),
            "brokers": brokers,
            "consumer_groups": consumer_groups,
            "excluded_consumer_groups": excluded_consumer_groups,
        }
        # Add security keys at top level (matching original KAFKA_CLUSTERS format)
        for key in KAFKA_CLUSTER_SECURITY_KEYS:
            val = os.environ.get(f"KAFKA_CLUSTER_{index}_{key.upper()}")
            if val is not None and val != "":
                cluster_entry[key] = val
        clusters.append(cluster_entry)
        index += 1
    return clusters


# Apply env-variable clusters if any are defined.
_env_clusters = _load_clusters_from_env_vars()
if _env_clusters:
    KAFKA_CLUSTERS = _env_clusters


# =============================================================================
# LOGGING UTILITIES
# =============================================================================

_LOG_LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40}
_CURRENT_LOG_LEVEL = _LOG_LEVELS.get(LOG_LEVEL, 20)
_LOG_PERMISSIONS_CHECKED = False
_LOG_LOCK = threading.Lock()


def _clean_text(value):
    """Remove control characters that could spoof log lines or headers."""
    return re.sub(r"[\x00-\x1f\x7f]+", " ", str(value)).strip()


def _secret_values():
    """Return configured secrets so log lines never leak them."""
    values = []
    for name in ("SMTP_PASSWORD", "KAFKA_SASL_PASSWORD", "KAFKA_SSL_KEY_PASSWORD"):
        value = globals().get(name, "")
        if value and value != "REPLACE_WITH_APP_PASSWORD":
            values.append(str(value))

    # Per-cluster overrides are not module globals; collect them too so an
    # exception message can never leak a cluster-specific credential.
    for cluster in globals().get("KAFKA_CLUSTERS", []):
        if not isinstance(cluster, dict):
            continue
        for key in ("sasl_password", "ssl_key_password"):
            value = cluster.get(key)
            if value:
                values.append(str(value))

    webhook = globals().get("TEAMS_WEBHOOK_URL", "")
    if webhook and "REPLACE_WITH" not in str(webhook):
        values.append(str(webhook))
    return values


def _redact_secrets(value):
    """Replace known secrets (passwords, webhook URLs) inside a log value."""
    text = str(value)
    for secret in _secret_values():
        if len(secret) >= 4:
            text = text.replace(secret, "***")
    return text


def _single_line(value):
    """Prevent log injection: collapse CR/LF and redact secrets."""
    return _redact_secrets(value).replace("\r", " ").replace("\n", " ")


def _ensure_log_permissions():
    """Restrict the log file to the service account (0600) once per process."""
    global _LOG_PERMISSIONS_CHECKED
    if _LOG_PERMISSIONS_CHECKED:
        return
    _LOG_PERMISSIONS_CHECKED = True
    try:
        if os.path.exists(LOG_FILE):
            os.chmod(LOG_FILE, 0o600)
    except OSError:
        pass


def _write_log(level, message, **extra):
    """Write a structured log entry to the log file with 12-hour timestamp."""
    if _LOG_LEVELS.get(level, 20) < _CURRENT_LOG_LEVEL:
        return

    timestamp = format_ts_12h()
    # Build structured log line (single-line, secrets redacted)
    log_parts = [f"[{timestamp}] [{level}] {_single_line(message)}"]
    if extra:
        extra_str = " ".join(f"{k}={_single_line(v)}" for k, v in extra.items())
        log_parts.append(f" | {extra_str}")

    log_line = "".join(log_parts)

    with _LOG_LOCK:
        # Keep the log bounded for long-running 5-second collector cycles.
        if LOG_MAX_BYTES > 0:
            try:
                if (
                    not os.path.islink(LOG_FILE)
                    and os.path.getsize(LOG_FILE) >= LOG_MAX_BYTES
                ):
                    os.replace(LOG_FILE, LOG_FILE + ".1")
            except OSError:
                pass

        # Print to stdout as well
        print(log_line)

        # Write to log file with owner-only permissions on first creation.
        # O_NOFOLLOW prevents writing through a symlink planted at LOG_FILE.
        try:
            directory = os.path.dirname(os.path.abspath(LOG_FILE))
            if directory:
                os.makedirs(directory, exist_ok=True)
            flags = os.O_APPEND | os.O_CREAT | os.O_WRONLY
            flags |= getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(LOG_FILE, flags, 0o600)
            with os.fdopen(fd, "a") as f:
                f.write(log_line + "\n")
            _ensure_log_permissions()
        except Exception as e:
            # Fallback to stderr if file write fails
            print(f"[LOG ERROR] Failed to write to {LOG_FILE}: {e}")


def log_info(message, **extra):
    _write_log("INFO", message, **extra)


def log_warning(message, **extra):
    _write_log("WARNING", message, **extra)


def log_error(message, **extra):
    _write_log("ERROR", message, **extra)


def log_debug(message, **extra):
    _write_log("DEBUG", message, **extra)


def log_broker_health(cluster_name, status, healthy_count, total_count, duration_ms, **extra):
    """Log broker health check results (details are in the collector event)."""
    log_debug(
        "Broker health check completed",
        cluster=cluster_name,
        status=status.upper(),
        healthy=f"{healthy_count}/{total_count}",
        duration_ms=duration_ms,
        **extra
    )


def log_consumer_group_lag(cluster_name, group_id, lag, threshold, alerting=False,
                           topics=None, **extra):
    """Log consumer group lag information together with the topics it reads."""
    if isinstance(topics, (list, tuple, set)):
        topics = ",".join(sorted(str(topic) for topic in topics)) if topics else "none"
    elif topics is None:
        topics = "unknown"
    log_debug(
        "Consumer group lag checked",
        cluster=cluster_name,
        group=group_id,
        topics=topics,
        lag=lag,
        threshold=threshold,
        alerting="YES" if alerting else "NO",
        **extra
    )


def log_cluster_check_start(cluster_name, broker_count, interval_seconds):
    """Log the start of a consumer-group lag check with next check time."""
    next_check = format_next_check_12h(interval_seconds)
    next_alert = format_next_alert_fire(interval_seconds)
    log_debug(
        "Lag check started",
        cluster=cluster_name,
        brokers=broker_count,
        next_check=next_check,
        next_alert_fire=next_alert
    )


def log_health_check_start(cluster_name, broker_count, interval_seconds):
    """Log the start of a broker health check with next check time."""
    next_check = format_next_check_12h(interval_seconds)
    next_alert = format_next_alert_fire(interval_seconds)
    log_debug(
        "Broker health check started",
        cluster=cluster_name,
        brokers=broker_count,
        next_check=next_check,
        next_alert_fire=next_alert
    )


def log_alert_sent(cluster_name, alert_type, groups_count, channel):
    """Log when an alert is sent."""
    log_info(
        "Alert sent",
        cluster=cluster_name,
        type=alert_type,
        groups=groups_count,
        channel=channel
    )


def log_lag_resolved(cluster_name, group_id, previous_lag):
    """Log when lag is resolved/cleared."""
    log_info(
        "Lag resolved",
        cluster=cluster_name,
        group=group_id,
        previous_lag=previous_lag
    )


# =============================================================================
# EMAIL CONFIGURATION
# =============================================================================

EMAIL_ENABLED = _env_flag("KAFKA_ALERT_EMAIL_ENABLED", True)

# All values below can be overridden in /etc/sysconfig/kafka-alert, so the same
# code works for Gmail (testing) and an internal SMTP relay (offline production).
SMTP_SERVER = _clean_text(os.environ.get("KAFKA_ALERT_SMTP_SERVER", "smtp.gmail.com"))
SMTP_PORT_PRIMARY = _env_int("KAFKA_ALERT_SMTP_PORT_PRIMARY", 587)
SMTP_PORT_FALLBACK = _env_int("KAFKA_ALERT_SMTP_PORT_FALLBACK", 465)
SMTP_USERNAME = os.environ.get("KAFKA_ALERT_SMTP_USERNAME", "kafka-alerts@example.com")
SMTP_PASSWORD = os.environ.get("KAFKA_ALERT_SMTP_PASSWORD", "REPLACE_WITH_APP_PASSWORD")  # App password
EMAIL_FROM = _clean_text(os.environ.get("KAFKA_ALERT_EMAIL_FROM", SMTP_USERNAME or "kafka-alerts@example.com"))
EMAIL_TO = [
    _clean_text(address)
    for address in os.environ.get("KAFKA_ALERT_EMAIL_TO", "ops@example.com").split(",")
    if address.strip()
]
EMAIL_TO = [address for address in EMAIL_TO if "@" in address]
if not EMAIL_TO:
    EMAIL_TO = ["ops@example.com"]

# SMTP transport security (production defaults: verify certificates, never
# send AUTH credentials over an unencrypted connection).
SMTP_TIMEOUT_SECONDS = _env_int("KAFKA_ALERT_SMTP_TIMEOUT", 30)
SMTP_VERIFY_TLS = _env_flag("KAFKA_ALERT_SMTP_VERIFY_TLS", True)
SMTP_ALLOW_INSECURE_AUTH = _env_flag("KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH", False)


# --- Microsoft 365 / Outlook SMTP Configuration (production) ---
# Prefer the KAFKA_ALERT_* environment overrides above; they keep secrets out
# of the source file. The commented values below show the equivalent settings.
#
# Option A (recommended): Port 587 with STARTTLS + authentication
# SMTP_SERVER = "smtp.office365.com"
# SMTP_PORT_PRIMARY = 587
# SMTP_PORT_FALLBACK = 587
# SMTP_USERNAME = "alerts@yourdomain.com"              # MS365 mailbox / SMTP AUTH user
# SMTP_PASSWORD = "your-smtp-password"                 # App password or mailbox password
# EMAIL_FROM = "alerts@yourdomain.com"                 # Must match the authenticated mailbox
# EMAIL_TO = ["ops-team@yourdomain.com"]               # Alert recipients
#
# Option B: Port 25 without authentication (internal relay / anonymous connector)
# Note: MS365 normally requires SMTP AUTH; anonymous port 25 relay must be enabled
# via an Exchange connector or use an internal SMTP relay hostname.
# SMTP_SERVER = "smtp.office365.com"                   # Or your internal relay hostname
# SMTP_PORT_PRIMARY = 25
# SMTP_PORT_FALLBACK = 25
# SMTP_USERNAME = ""                                   # Empty = skip SMTP login
# SMTP_PASSWORD = ""
# EMAIL_FROM = "alerts@yourdomain.com"
# EMAIL_TO = ["ops-team@yourdomain.com"]


# =============================================================================
# TEAMS CONFIGURATION
# =============================================================================

TEAMS_ENABLED = _env_flag("KAFKA_ALERT_TEAMS_ENABLED", True)
TEAMS_WEBHOOK_URL = _clean_text(os.environ.get(
    "KAFKA_ALERT_TEAMS_WEBHOOK_URL",
    "https://REPLACE_WITH_YOUR_TEAMS_WEBHOOK_URL"
))
TEAMS_TIMEOUT_SECONDS = _env_int("KAFKA_ALERT_TEAMS_TIMEOUT", 15)


# =============================================================================
# HELPER FUNCTIONS
# =============================================================================

def truncate_group_name(group_name: str, max_length: int = 30) -> str:
    """Truncate consumer group name if longer than max_length.
    
    For names longer than max_length, keep first (max_length - 3) chars and append '...'
    """
    if len(group_name) > max_length:
        return group_name[:max_length - 3] + "..."
    return group_name


def format_lag_value(value):
    """Format a lag count as a full integer for alert cards.

    Values are never abbreviated: 3 -> "3", 10600 -> "10600",
    1250000 -> "1250000". Logs and state files also keep the exact values.
    """
    if isinstance(value, bool):
        return str(value)
    try:
        number = float(value)
    except (TypeError, ValueError):
        return str(value)
    return f"{int(round(number))}"


def format_lag_exact(value):
    """Format a lag count with thousands separators for logs/tooltips."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return str(value)
    return f"{int(value):,}"


def _as_bool(value, default=True):
    """Interpret booleans from dicts/env with a safe default."""
    if isinstance(value, bool):
        return value
    if value is None or (isinstance(value, str) and not value.strip()):
        return default
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def build_kafka_security_config(cluster=None):
    """Build kafka-python TLS/SASL settings from globals plus cluster overrides.

    Returns an empty-ish config for the default PLAINTEXT, no-auth setup, so
    existing clusters keep working unchanged.
    """
    overrides = {}
    if isinstance(cluster, dict) and isinstance(cluster.get("security"), dict):
        overrides = cluster["security"]

    def pick(key, default):
        value = overrides.get(key, default)
        if value is None or (isinstance(value, str) and not value.strip()):
            return default
        return value

    protocol = str(pick("security_protocol", KAFKA_SECURITY_PROTOCOL)).strip().upper()
    if protocol not in KAFKA_VALID_SECURITY_PROTOCOLS:
        log_warning("Invalid Kafka security_protocol; using PLAINTEXT",
                    protocol=protocol)
        protocol = "PLAINTEXT"

    config = {"security_protocol": protocol}

    if protocol in ("SASL_PLAINTEXT", "SASL_SSL"):
        mechanism = str(pick("sasl_mechanism", KAFKA_SASL_MECHANISM)).strip().upper()
        if mechanism not in KAFKA_VALID_SASL_MECHANISMS:
            log_warning("Invalid Kafka SASL mechanism; using PLAIN",
                        mechanism=mechanism)
            mechanism = "PLAIN"
        username = str(pick("sasl_username", KAFKA_SASL_USERNAME) or "")
        password = str(pick("sasl_password", KAFKA_SASL_PASSWORD) or "")
        config["sasl_mechanism"] = mechanism
        if username:
            config["sasl_plain_username"] = username
        if password:
            config["sasl_plain_password"] = password
        if not username or not password:
            log_warning("SASL is enabled but username/password is missing")

    if protocol in ("SSL", "SASL_SSL"):
        cafile = str(pick("ssl_cafile", KAFKA_SSL_CAFILE) or "")
        certfile = str(pick("ssl_certfile", KAFKA_SSL_CERTFILE) or "")
        keyfile = str(pick("ssl_keyfile", KAFKA_SSL_KEYFILE) or "")
        key_password = str(pick("ssl_key_password", KAFKA_SSL_KEY_PASSWORD) or "")
        if cafile:
            config["ssl_cafile"] = cafile
        if certfile:
            config["ssl_certfile"] = certfile
        if keyfile:
            config["ssl_keyfile"] = keyfile
        if key_password:
            config["ssl_password"] = key_password
        config["ssl_check_hostname"] = _as_bool(
            pick("ssl_check_hostname", KAFKA_SSL_CHECK_HOSTNAME),
            default=KAFKA_SSL_CHECK_HOSTNAME,
        )

    return config


def kafka_security_summary(cluster=None):
    """Human-safe security summary for logs (never includes credentials)."""
    config = build_kafka_security_config(cluster)
    summary = {"security_protocol": config.get("security_protocol", "PLAINTEXT")}
    if "sasl_mechanism" in config:
        summary["sasl_mechanism"] = config["sasl_mechanism"]
    if "ssl_cafile" in config:
        summary["ssl_cafile"] = "configured"
    if "ssl_certfile" in config:
        summary["mtls"] = "client-certificate"
    return summary


def get_kafka_clusters():
    """Return validated cluster definitions from KAFKA_CLUSTERS."""
    clusters = []
    seen_names = set()

    for index, entry in enumerate(KAFKA_CLUSTERS, start=1):
        if not isinstance(entry, dict):
            print(f"[CONFIG] Ignoring cluster #{index}: expected a dict with 'name' and 'brokers'")
            continue

        name = _clean_text(entry.get("name") or f"cluster-{index}")
        brokers = entry.get("brokers") or []
        if not isinstance(brokers, (list, tuple)):
            print(f"[CONFIG] Ignoring cluster '{name}': 'brokers' must be a list")
            continue

        brokers = [
            _clean_text(broker) for broker in brokers
            if _clean_text(broker)
        ]
        if not brokers:
            print(f"[CONFIG] Ignoring cluster '{name}': no brokers configured")
            continue

        if name in seen_names:
            print(f"[CONFIG] Ignoring duplicate cluster name '{name}'")
            continue

        consumer_groups = entry.get("consumer_groups")
        if consumer_groups is not None:
            if not isinstance(consumer_groups, (list, tuple)):
                print(f"[CONFIG] Cluster '{name}': 'consumer_groups' must be a list or None - using global list")
                consumer_groups = None
            else:
                consumer_groups = [str(group).strip() for group in consumer_groups if str(group).strip()]

        excluded_consumer_groups = entry.get("excluded_consumer_groups")
        if excluded_consumer_groups is not None:
            if not isinstance(excluded_consumer_groups, (list, tuple)):
                print(
                    f"[CONFIG] Cluster '{name}': 'excluded_consumer_groups' "
                    "must be a list or None - using global list"
                )
                excluded_consumer_groups = None
            else:
                excluded_consumer_groups = [
                    str(group).strip() for group in excluded_consumer_groups
                    if str(group).strip()
                ]

        security = {}
        for key in KAFKA_CLUSTER_SECURITY_KEYS:
            value = entry.get(key)
            if value is not None and value != "":
                security[key] = value

        seen_names.add(name)
        clusters.append({
            "name": name,
            "brokers": brokers,
            "consumer_groups": consumer_groups,
            "excluded_consumer_groups": excluded_consumer_groups,
            "security": security,
        })

    return clusters


# =============================================================================
# STATE MANAGEMENT
# =============================================================================

def _read_json_state(path):
    """Read a JSON state file and always return a dict."""
    try:
        if os.path.exists(path):
            with open(path, "r") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
    except Exception as e:
        print(f"[STATE] Failed to load {path}: {e}")
    return {}


def _write_json_state(path, data):
    """Write JSON state atomically so a crash cannot leave a partial file.

    Uses a unique temp file with owner-only permissions in the target directory
    (avoids predictable-name/symlink races) and fsyncs before the atomic rename.
    Returns True only after the rename succeeds.
    """
    tmp_path = None
    try:
        directory = os.path.dirname(os.path.abspath(path)) or "."
        os.makedirs(directory, exist_ok=True)

        fd, tmp_path = tempfile.mkstemp(
            prefix=".state-", suffix=".tmp", dir=directory
        )
        with os.fdopen(fd, "w") as f:
            json.dump(data, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
        tmp_path = None
        return True
    except Exception as e:
        print(f"[STATE] Failed to save {path}: {e}")
        return False
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


# =============================================================================
# EVENT SPOOL (collector -> alerter hand-off)
# =============================================================================

def _ensure_event_dir():
    """Create the event spool directory and return its absolute path."""
    directory = os.path.abspath(EVENT_DIR)
    os.makedirs(directory, mode=0o750, exist_ok=True)
    return directory


def _safe_filename_part(value):
    """Make a value safe for use in an event filename."""
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", str(value)).strip("._-")
    return (cleaned or "cluster")[:80]


def _list_event_files(directory=None):
    """Return pending event files, oldest first."""
    directory = directory or _ensure_event_dir()
    try:
        names = [
            name for name in os.listdir(directory)
            if name.startswith("event-") and name.endswith(".json")
        ]
    except FileNotFoundError:
        return []
    return [os.path.join(directory, name) for name in sorted(names)]


def _prune_old_events(directory):
    """Drop the oldest events if the alerter has been down for a long time."""
    files = _list_event_files(directory)
    excess = len(files) - EVENT_MAX_FILES
    if excess <= 0:
        return
    for path in files[:excess]:
        try:
            os.unlink(path)
        except OSError:
            pass
    log_debug(
        "Dropped oldest collector events because the spool is full",
        dropped=excess, max_files=EVENT_MAX_FILES,
    )


def write_collector_event(event):
    """Atomically write one collector snapshot for the alerter to consume."""
    directory = _ensure_event_dir()
    cluster = _safe_filename_part(event.get("cluster", "cluster"))
    filename = (
        f"event-{time.time_ns():020d}-{os.getpid()}-"
        f"{uuid.uuid4().hex[:8]}-{cluster}.json"
    )
    path = os.path.join(directory, filename)
    if not _write_json_state(path, event):
        raise OSError(f"could not write collector event {path}")
    _prune_old_events(directory)
    return path


def load_collector_events(paths):
    """Read valid event files; invalid files are logged and skipped."""
    events = []
    for path in paths:
        event = _read_json_state(path)
        if (
            not isinstance(event, dict)
            or not event.get("cluster")
            or event.get("collected_at") is None
        ):
            log_warning("Ignoring invalid collector event", path=path)
            continue
        event["_event_file"] = path
        events.append(event)
    return events


def delete_event_files(paths):
    """Remove consumed event files (at-least-once delivery on crashes)."""
    for path in paths:
        try:
            os.unlink(path)
        except OSError:
            pass


class _EventSpoolLock:
    """Single-alerter lock so two processes cannot fire duplicate alerts."""

    def __init__(self):
        self._handle = None

    def acquire(self):
        directory = _ensure_event_dir()
        lock_path = os.path.join(directory, ".alerter.lock")
        handle = open(lock_path, "a+")
        if fcntl is not None:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                handle.close()
                return False
        self._handle = handle
        return True

    def release(self):
        if self._handle is None:
            return
        try:
            if fcntl is not None:
                fcntl.flock(self._handle.fileno(), fcntl.LOCK_UN)
        finally:
            self._handle.close()
            self._handle = None


def load_fire_state(cluster_name):
    """Load the alerter's last-fired state for one cluster."""
    data = _read_json_state(ALERT_STATE_FILE)
    cluster_state = data.get(cluster_name)
    return cluster_state if isinstance(cluster_state, dict) else {}


def save_fire_state(cluster_name, cluster_state):
    """Persist the alerter's last-fired state for one cluster."""
    data = _read_json_state(ALERT_STATE_FILE)
    data[cluster_name] = cluster_state
    return _write_json_state(ALERT_STATE_FILE, data)


def _build_tls_context(verify=True):
    """Create a TLS context; verification is on by default (production safe)."""
    context = ssl.create_default_context()
    if not verify:
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
    return context


def _deliver_email(subject, html_body, text_body):
    """Send an email through SMTP with primary port and SSL fallback."""
    # Try primary port first, then fallback (dedupe when both are the same)
    ports_to_try = list(dict.fromkeys([SMTP_PORT_PRIMARY, SMTP_PORT_FALLBACK]))
    tls_context = _build_tls_context(SMTP_VERIFY_TLS)

    for port in ports_to_try:
        try:
            msg = MIMEMultipart("alternative")
            msg["From"] = EMAIL_FROM
            msg["To"] = ", ".join(EMAIL_TO)
            msg["Subject"] = subject

            msg.attach(MIMEText(text_body, "plain"))
            msg.attach(MIMEText(html_body, "html"))

            tls_active = False
            if port == 465:
                server = smtplib.SMTP_SSL(
                    SMTP_SERVER, port, timeout=SMTP_TIMEOUT_SECONDS,
                    context=tls_context
                )
                tls_active = True
            else:
                server = smtplib.SMTP(
                    SMTP_SERVER, port, timeout=SMTP_TIMEOUT_SECONDS
                )
                server.ehlo()
                if server.has_extn("STARTTLS"):
                    # starttls() verifies the server certificate by default
                    # when a context is supplied.
                    server.starttls(context=tls_context)
                    server.ehlo()
                    tls_active = True

            if SMTP_USERNAME and SMTP_PASSWORD:
                if not tls_active and not SMTP_ALLOW_INSECURE_AUTH:
                    server.quit()
                    raise smtplib.SMTPNotSupportedError(
                        "Refusing to send SMTP credentials over plaintext; "
                        "enable STARTTLS or set "
                        "KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH=true"
                    )
                server.login(SMTP_USERNAME, SMTP_PASSWORD)

            text = msg.as_string()
            server.sendmail(EMAIL_FROM, EMAIL_TO, text)
            server.quit()

            log_info("Email alert sent", port=port, tls=tls_active,
                     recipients=len(EMAIL_TO), subject=subject)
            return True

        except Exception as e:
            log_warning("Email delivery attempt failed", port=port, error=str(e))
            if port == ports_to_try[-1]:
                log_error("All SMTP ports failed - email not delivered", subject=subject)

    return False


def _deliver_teams(subject, payload):
    """Post an Adaptive Card payload to the Teams webhook."""
    try:
        response = requests.post(
            TEAMS_WEBHOOK_URL,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=TEAMS_TIMEOUT_SECONDS,
        )

        if response.status_code in (200, 202):
            log_info("Teams alert sent", status_code=response.status_code, subject=subject)
            return True

        log_error("Teams alert failed", status_code=response.status_code,
                  response=response.text[:200], subject=subject)
        return False

    except Exception as e:
        log_error("Teams alert exception", error=str(e), subject=subject)
        return False


# =============================================================================
# EMAIL ALERT - Dark Enterprise HTML Report
# =============================================================================

def send_email_alert(subject, alert_groups, resolved_groups, timestamp, total_groups=None,
                     cluster_name=None, broker_count=None, next_check=None, next_alert_fire=None):
    """Send email alert via SMTP with a dark, enterprise-grade HTML report."""
    if not EMAIL_ENABLED:
        return False

    all_groups = alert_groups + resolved_groups

    if not all_groups:
        return False

    if total_groups is None:
        total_groups = len(alert_groups) + len(resolved_groups)

    cluster_display = str(cluster_name or "unknown")
    cluster_display_html = html.escape(cluster_display)
    broker_count = broker_count or 0

    # Determine overall severity
    max_lag = max([g['lag'] for g in alert_groups if isinstance(g['lag'], (int, float))], default=0)
    if max_lag >= 10000:
        severity_color = "#f87171"   # red
        severity_bg = "#2b1416"
        severity_border = "#7f1d1d"
        severity_label = "CRITICAL"
    elif max_lag >= 1000:
        severity_color = "#fb923c"   # orange
        severity_bg = "#2b1a10"
        severity_border = "#7c2d12"
        severity_label = "HIGH"
    elif alert_groups:
        severity_color = "#fbbf24"   # amber
        severity_bg = "#2a220d"
        severity_border = "#78350f"
        severity_label = "WARNING"
    else:
        severity_color = "#4ade80"   # green
        severity_bg = "#0f2a1a"
        severity_border = "#166534"
        severity_label = "RESOLVED"

    def lag_color(value):
        """Color-code lag values by magnitude for quick scanning."""
        if isinstance(value, (int, float)):
            if value >= 10000:
                return "#f87171"
            if value >= 1000:
                return "#fb923c"
        return "#fbbf24"

    mono = "'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace"

    # Build HTML table rows for alert groups
    alert_rows = ""
    alert_groups_in_card = alert_groups[:MAX_GROUPS_IN_CARD]
    for i, g in enumerate(alert_groups_in_card):
        lag_value = g['lag']
        lag_display = html.escape(format_lag_value(lag_value))
        lag_exact = html.escape(format_lag_exact(lag_value))
        group_display = html.escape(truncate_group_name(str(g['group_id'])))
        row_bg = "#111827" if i % 2 == 0 else "#0f172a"
        alert_rows += f"""
                                <tr style="background-color: {row_bg};">
                                    <td width="60%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 60%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">{group_display}</td>
                                    <td width="40%" style="color: {lag_color(lag_value)}; font-family: {mono}; font-size: 13px; padding: 12px 16px; border-bottom: 1px solid #1f2937; font-weight: 700; width: 40%; text-align: right;" title="{lag_exact} messages">{lag_display}</td>
                                </tr>"""

    if len(alert_groups) > len(alert_groups_in_card):
        remaining = len(alert_groups) - len(alert_groups_in_card)
        alert_rows += f"""
                                <tr style="background-color: #1e293b;">
                                    <td colspan="2" style="color: #94a3b8; font-size: 11px; padding: 10px 16px;">... and {remaining} more group(s) - full list in the log file</td>
                                </tr>"""

    # Build HTML table rows for resolved groups
    resolved_rows = ""
    resolved_groups_in_card = resolved_groups[:MAX_GROUPS_IN_CARD]
    for i, g in enumerate(resolved_groups_in_card):
        lag_value = g['lag']
        lag_display = html.escape(format_lag_value(lag_value))
        lag_exact = html.escape(format_lag_exact(lag_value))
        group_display = html.escape(truncate_group_name(str(g['group_id'])))
        row_bg = "#111827" if i % 2 == 0 else "#0f172a"
        resolved_rows += f"""
                                <tr style="background-color: {row_bg};">
                                    <td width="60%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 60%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">{group_display}</td>
                                    <td width="40%" style="color: #4ade80; font-family: {mono}; font-size: 13px; padding: 12px 16px; border-bottom: 1px solid #1f2937; font-weight: 700; width: 40%; text-align: right;" title="{lag_exact} messages">{lag_display} <span style="color: #86efac; font-weight: 400;">(cleared)</span></td>
                                </tr>"""

    if len(resolved_groups) > len(resolved_groups_in_card):
        remaining = len(resolved_groups) - len(resolved_groups_in_card)
        resolved_rows += f"""
                                <tr style="background-color: #1e293b;">
                                    <td colspan="2" style="color: #94a3b8; font-size: 11px; padding: 10px 16px;">... and {remaining} more group(s) - full list in the log file</td>
                                </tr>"""

    # Summary stat cards
    stats_section = f"""
                    <tr>
                        <td style="padding: 20px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td width="33.33%" valign="top" style="padding-right: 8px;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Groups Checked</div>
                                                    <div style="color: #f8fafc; font-size: 24px; font-weight: 700; margin-top: 6px;">{total_groups}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                    <td width="33.33%" valign="top" style="padding-right: 8px;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Alerting</div>
                                                    <div style="color: {severity_color}; font-size: 24px; font-weight: 700; margin-top: 6px;">{len(alert_groups)}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                    <td width="33.33%" valign="top">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Resolved</div>
                                                    <div style="color: #4ade80; font-size: 24px; font-weight: 700; margin-top: 6px;">{len(resolved_groups)}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    # Active alerts section
    if alert_groups:
        alert_section = f"""
                    <tr>
                        <td style="padding: 16px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="padding: 8px 0 10px 0;">
                                        <span style="color: {severity_color}; font-size: 13px;">&#9679;</span>
                                        <span style="color: #f1f5f9; font-size: 14px; font-weight: 700;">&nbsp;Consumer Groups With Lag</span>
                                        <span style="color: #94a3b8; font-size: 12px; font-weight: 600;">&nbsp;&middot;&nbsp;{len(alert_groups)}</span>
                                    </td>
                                </tr>
                                <tr>
                                    <td style="background-color: #0f172a; border: 1px solid #1f2937; border-radius: 10px; padding: 0; overflow: hidden;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="font-size: 12px; table-layout: fixed; border-collapse: collapse;">
                                            <colgroup>
                                                <col style="width: 60%;">
                                                <col style="width: 40%;">
                                            </colgroup>
                                            <tr style="background-color: #1e293b;">
                                                <td width="60%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; width: 60%; border-bottom: 1px solid #334155;">Consumer Group</td>
                                                <td width="40%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; text-align: right; width: 40%; border-bottom: 1px solid #334155;">Lag</td>
                                            </tr>
                                            {alert_rows}
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""
    else:
        alert_section = """
                    <tr>
                        <td style="padding: 16px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="background-color: #0f2a1a; border: 1px solid #166534; border-radius: 10px; padding: 16px;">
                                        <span style="color: #4ade80; font-size: 13px;">&#10003;</span>
                                        <span style="color: #86efac; font-size: 13px; font-weight: 600;">&nbsp;No active consumer group lag detected. All monitored groups are within threshold.</span>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    # Resolved groups section (only when something recovered)
    resolved_section = ""
    if resolved_groups:
        resolved_section = f"""
                    <tr>
                        <td style="padding: 16px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="padding: 8px 0 10px 0;">
                                        <span style="color: #4ade80; font-size: 13px;">&#9679;</span>
                                        <span style="color: #f1f5f9; font-size: 14px; font-weight: 700;">&nbsp;Lag Cleared (Resolved)</span>
                                        <span style="color: #94a3b8; font-size: 12px; font-weight: 600;">&nbsp;&middot;&nbsp;{len(resolved_groups)}</span>
                                    </td>
                                </tr>
                                <tr>
                                    <td style="background-color: #0f172a; border: 1px solid #1f2937; border-radius: 10px; padding: 0; overflow: hidden;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="font-size: 12px; table-layout: fixed; border-collapse: collapse;">
                                            <colgroup>
                                                <col style="width: 60%;">
                                                <col style="width: 40%;">
                                            </colgroup>
                                            <tr style="background-color: #1e293b;">
                                                <td width="60%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; width: 60%; border-bottom: 1px solid #334155;">Consumer Group</td>
                                                <td width="40%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; text-align: right; width: 40%; border-bottom: 1px solid #334155;">Lag Cleared</td>
                                            </tr>
                                            {resolved_rows}
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    # HTML Email Template - dark, enterprise-grade report card
    html_body = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta name="color-scheme" content="dark">
    <meta name="supported-color-schemes" content="dark">
    <title>{subject}</title>
    <style>
        details > summary {{ list-style: none; }}
        details > summary::-webkit-details-marker {{ display: none; }}
        .ra-chevron {{ display: inline-block; transition: transform 0.2s ease; }}
        details[open] .ra-chevron {{ transform: rotate(90deg); }}
        details[open] .ra-open-label {{ display: none !important; }}
        details[open] .ra-close-label {{ display: inline !important; }}
    </style>
</head>
<body style="margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
        <tr>
            <td align="center" style="padding: 32px 12px;">
                <table role="presentation" width="680" cellspacing="0" cellpadding="0" style="width: 100%; max-width: 680px; background-color: #111827; border: 1px solid #1f2937; border-radius: 14px; overflow: hidden;">
                    <!-- Severity accent bar -->
                    <tr>
                        <td style="height: 4px; background-color: {severity_color}; font-size: 0; line-height: 0;">&nbsp;</td>
                    </tr>

                    <!-- Header -->
                    <tr>
                        <td style="background-color: #0f172a; padding: 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td valign="top">
                                        <div style="color: #64748b; font-size: 10px; font-weight: 700; letter-spacing: 2px; text-transform: uppercase;">Kafka Observability</div>
                                        <div style="color: #f8fafc; font-size: 24px; font-weight: 700; letter-spacing: -0.3px; margin-top: 8px;">Consumer Group Lag Report</div>
                                        <div style="color: #94a3b8; font-size: 12px; margin-top: 10px;">Cluster: <b>{cluster_display_html}</b> &nbsp;&middot;&nbsp; {timestamp} &nbsp;&middot;&nbsp; Threshold &ge; {LAG_THRESHOLD} &nbsp;&middot;&nbsp; {broker_count} brokers monitored</div>
                                    </td>
                                    <td valign="top" align="right" style="padding-left: 16px;">
                                        <span style="display: inline-block; padding: 7px 14px; border-radius: 999px; background-color: {severity_bg}; border: 1px solid {severity_border}; color: {severity_color}; font-size: 11px; font-weight: 700; letter-spacing: 1px;">{severity_label}</span>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <!-- Summary stats -->
                    {stats_section}

                    <!-- Active alerts -->
                    {alert_section}

                    <!-- Resolved groups -->
                    {resolved_section}

                    <!-- Recommended actions (collapsible dropdown) -->
                    <tr>
                        <td style="padding: 20px 28px 8px 28px;">
                            <details>
                                <summary style="cursor: pointer; list-style: none; background-color: #1e293b; border-left: 3px solid {severity_color}; border-radius: 8px; padding: 14px 18px; color: #f1f5f9; font-size: 13px; font-weight: 700;">
                                    <span class="ra-chevron" style="color: {severity_color}; font-size: 12px;">&#9656;</span>
                                    &nbsp;Recommended Actions
                                    <span class="ra-open-label" style="float: right; color: #94a3b8; font-size: 11px; font-weight: 400;">Click to expand</span>
                                    <span class="ra-close-label" style="display: none; float: right; color: #94a3b8; font-size: 11px; font-weight: 400;">Click to collapse</span>
                                </summary>
                                <div style="background-color: #1e293b; border-left: 3px solid {severity_color}; border-radius: 0 0 8px 8px; padding: 14px 18px; margin-top: 2px;">
                                    <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                        <tr><td style="color: #cbd5e1; font-size: 13px; line-height: 24px;">&bull;&nbsp; Check consumer group health and status</td></tr>
                                        <tr><td style="color: #cbd5e1; font-size: 13px; line-height: 24px;">&bull;&nbsp; Verify consumers are actively processing messages</td></tr>
                                        <tr><td style="color: #cbd5e1; font-size: 13px; line-height: 24px;">&bull;&nbsp; Review consumer logs for errors or paused partitions</td></tr>
                                        <tr><td style="color: #cbd5e1; font-size: 13px; line-height: 24px;">&bull;&nbsp; Scale consumer instances if lag continues to grow</td></tr>
                                    </table>
                                </div>
                            </details>
                        </td>
                    </tr>

                    <!-- Footer -->
                    <tr>
                        <td style="background-color: #0f172a; border-top: 1px solid #1f2937; padding: 18px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="color: #64748b; font-size: 11px;">Generated by <span style="color: #94a3b8; font-weight: 600;">Kafka Consumer Group Lag Monitor</span></td>
                                    <td align="right" style="color: #64748b; font-size: 11px;">Cluster: {cluster_display_html}</td>
                                </tr>
                                {f'<tr><td colspan="2" style="color: #94a3b8; font-size: 11px; padding-top: 8px;">Next check at: {html.escape(next_check)} &nbsp;&middot;&nbsp; Next alert fire at: {html.escape(next_alert_fire)}</td></tr>' if next_check and next_alert_fire else ''}
                            </table>
                        </td>
                    </tr>
                </table>
            </td>
        </tr>
    </table>
</body>
</html>"""

    # Plain text fallback
    divider = "=" * 64
    text_lines = [
        "KAFKA CONSUMER GROUP LAG REPORT",
        divider,
        f"Severity  : {severity_label}",
        f"Timestamp : {timestamp}",
        f"Cluster   : {cluster_display}",
        f"Threshold : >= {LAG_THRESHOLD} messages",
        f"Next Check: {next_check}" if next_check else "",
        f"Next Alert: {next_alert_fire}" if next_alert_fire else "",
        "",
        "SUMMARY",
        "-" * 64,
        f"Groups Checked : {total_groups}",
        f"Alerting       : {len(alert_groups)}",
        f"Resolved       : {len(resolved_groups)}",
        "",
    ]

    if alert_groups:
        text_lines.append("CONSUMER GROUPS WITH LAG")
        text_lines.append("-" * 64)
        text_lines.append(f"{'CONSUMER GROUP':<32}{'LAG':>12}")
        for g in alert_groups_in_card:
            lag_value = g['lag']
            group_display = truncate_group_name(g['group_id'])
            lag_display = format_lag_value(lag_value)
            text_lines.append(f"{group_display:<32}{lag_display:>12}")
        if len(alert_groups) > len(alert_groups_in_card):
            text_lines.append(f"... and {len(alert_groups) - len(alert_groups_in_card)} more group(s) - full list in the log file")
        text_lines.append("")

    if resolved_groups:
        text_lines.append("LAG CLEARED (RESOLVED)")
        text_lines.append("-" * 64)
        text_lines.append(f"{'CONSUMER GROUP':<32}{'LAG':>12}")
        for g in resolved_groups_in_card:
            lag_value = g['lag']
            group_display = truncate_group_name(g['group_id'])
            lag_display = format_lag_value(lag_value)
            text_lines.append(f"{group_display:<32}{lag_display:>12} (cleared)")
        if len(resolved_groups) > len(resolved_groups_in_card):
            text_lines.append(f"... and {len(resolved_groups) - len(resolved_groups_in_card)} more group(s) - full list in the log file")
        text_lines.append("")

    text_lines.extend([
        "RECOMMENDED ACTIONS",
        "-" * 64,
        "  - Check consumer group health and status",
        "  - Verify consumers are actively processing messages",
        "  - Review consumer logs for errors or paused partitions",
        "  - Scale consumer instances if lag continues to grow",
    ])

    text_body = "\n".join(text_lines)

    return _deliver_email(subject, html_body, text_body)


# =============================================================================
# TEAMS ALERT - Adaptive Card Design with Row Banding
# =============================================================================

def send_teams_alert(subject, alert_groups, resolved_groups, timestamp, total_groups=None,
                     cluster_name=None, broker_count=None, next_check=None, next_alert_fire=None):
    """Send Microsoft Teams alert via webhook with an enterprise Adaptive Card."""
    if not TEAMS_ENABLED:
        return False

    all_groups = alert_groups + resolved_groups

    if not all_groups:
        return False

    if total_groups is None:
        total_groups = len(alert_groups) + len(resolved_groups)

    cluster_display = cluster_name or "unknown"
    broker_count = broker_count or 0

    try:
        # Determine overall severity
        max_lag = max([g['lag'] for g in alert_groups if isinstance(g['lag'], (int, float))], default=0)
        if max_lag >= 10000:
            severity_color = "attention"
            severity_label = "CRITICAL"
        elif max_lag >= 1000:
            severity_color = "attention"
            severity_label = "HIGH"
        elif alert_groups:
            severity_color = "warning"
            severity_label = "WARNING"
        else:
            severity_color = "good"
            severity_label = "RESOLVED"

        def row_color(value):
            """Color-code lag values by magnitude."""
            if isinstance(value, (int, float)) and value >= 1000:
                return "attention"
            return "warning"

        # Header
        header = {
            "type": "Container",
            "style": "emphasis",
            "bleed": True,
            "items": [
                {
                    "type": "ColumnSet",
                    "columns": [
                        {
                            "type": "Column",
                            "width": "stretch",
                            "items": [
                                {
                                    "type": "TextBlock",
                                    "text": "KAFKA OBSERVABILITY",
                                    "size": "Small",
                                    "weight": "Bolder",
                                    "isSubtle": True,
                                    "spacing": "None",
                                    "wrap": True
                                },
                                {
                                    "type": "TextBlock",
                                    "text": "Consumer Group Lag Report",
                                    "size": "Large",
                                    "weight": "Bolder",
                                    "spacing": "Small",
                                    "wrap": True
                                },
                                {
                                    "type": "TextBlock",
                                    "text": f"{timestamp}  ·  Cluster: {cluster_display}  ·  {broker_count} brokers",
                                    "size": "Small",
                                    "isSubtle": True,
                                    "spacing": "Small",
                                    "wrap": True
                                }
                            ]
                        },
                        {
                            "type": "Column",
                            "width": "auto",
                            "verticalContentAlignment": "Center",
                            "items": [
                                {
                                    "type": "TextBlock",
                                    "text": severity_label,
                                    "size": "Small",
                                    "weight": "Bolder",
                                    "color": severity_color,
                                    "wrap": True
                                }
                            ]
                        }
                    ]
                }
            ]
        }

        # Summary stat cards
        def stat_card(label, value, color="default"):
            return {
                "type": "Column",
                "width": 1,
                "items": [
                    {
                        "type": "Container",
                        "style": "emphasis",
                        "items": [
                            {
                                "type": "TextBlock",
                                "text": label,
                                "size": "Small",
                                "weight": "Bolder",
                                "isSubtle": True,
                                "spacing": "None",
                                "wrap": True
                            },
                            {
                                "type": "TextBlock",
                                "text": str(value),
                                "size": "Large",
                                "weight": "Bolder",
                                "color": color,
                                "spacing": "Small",
                                "wrap": True
                            }
                        ]
                    }
                ]
            }

        summary = {
            "type": "ColumnSet",
            "spacing": "Medium",
            "columns": [
                stat_card("GROUPS CHECKED", total_groups),
                stat_card("ALERTING", len(alert_groups), severity_color),
                stat_card("RESOLVED", len(resolved_groups), "good")
            ]
        }

        # Cap rows to keep the Adaptive Card payload well under the webhook limit
        alert_groups_in_card = alert_groups[:MAX_GROUPS_IN_CARD]
        resolved_groups_in_card = resolved_groups[:MAX_GROUPS_IN_CARD]

        # Alert groups section (table-style rows, 60/40 split)
        alert_items = [
            {
                "type": "TextBlock",
                "text": f"Consumer Groups With Lag  ·  {len(alert_groups)}",
                "size": "Medium",
                "weight": "Bolder",
                "color": severity_color if alert_groups else "good",
                "wrap": True
            }
        ]

        if alert_groups:
            alert_items.append({
                "type": "ColumnSet",
                "spacing": "Small",
                "columns": [
                    {
                        "type": "Column",
                        "width": 6,
                        "items": [{"type": "TextBlock", "text": "CONSUMER GROUP", "size": "Small", "weight": "Bolder", "isSubtle": True, "spacing": "None", "wrap": True}]
                    },
                    {
                        "type": "Column",
                        "width": 4,
                        "items": [{"type": "TextBlock", "text": "LAG", "size": "Small", "weight": "Bolder", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                    }
                ]
            })

            for i, g in enumerate(alert_groups_in_card):
                lag_value = g['lag']
                lag_display = format_lag_value(lag_value)
                alert_items.append({
                    "type": "ColumnSet",
                    "spacing": "Small",
                    "separator": i > 0,
                    "columns": [
                        {
                            "type": "Column",
                            "width": 6,
                            "items": [{"type": "TextBlock", "text": truncate_group_name(g['group_id']), "fontType": "Monospace", "size": "Small", "spacing": "None", "wrap": True}]
                        },
                        {
                            "type": "Column",
                            "width": 4,
                            "items": [{"type": "TextBlock", "text": lag_display, "fontType": "Monospace", "size": "Small", "weight": "Bolder", "color": row_color(lag_value), "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                        }
                    ]
                })

            if len(alert_groups) > len(alert_groups_in_card):
                alert_items.append({
                    "type": "TextBlock",
                    "text": f"... and {len(alert_groups) - len(alert_groups_in_card)} more group(s) - full list in the log file",
                    "size": "Small",
                    "isSubtle": True,
                    "spacing": "Small",
                    "wrap": True
                })
        else:
            alert_items.append({
                "type": "TextBlock",
                "text": "✓ No active consumer group lag detected.",
                "color": "good",
                "weight": "Bolder",
                "spacing": "Small",
                "wrap": True
            })

        body = [
            header,
            summary,
            {"type": "Container", "spacing": "Medium", "items": alert_items}
        ]

        # Resolved groups section
        if resolved_groups:
            resolved_items = [
                {
                    "type": "TextBlock",
                    "text": f"Lag Cleared (Resolved)  ·  {len(resolved_groups)}",
                    "size": "Medium",
                    "weight": "Bolder",
                    "color": "good",
                    "wrap": True
                },
                {
                    "type": "ColumnSet",
                    "spacing": "Small",
                    "columns": [
                        {
                            "type": "Column",
                            "width": 6,
                            "items": [{"type": "TextBlock", "text": "CONSUMER GROUP", "size": "Small", "weight": "Bolder", "isSubtle": True, "spacing": "None", "wrap": True}]
                        },
                        {
                            "type": "Column",
                            "width": 4,
                            "items": [{"type": "TextBlock", "text": "LAG CLEARED", "size": "Small", "weight": "Bolder", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                        }
                    ]
                }
            ]

            for i, g in enumerate(resolved_groups_in_card):
                lag_value = g['lag']
                lag_display = format_lag_value(lag_value)
                resolved_items.append({
                    "type": "ColumnSet",
                    "spacing": "Small",
                    "separator": i > 0,
                    "columns": [
                        {
                            "type": "Column",
                            "width": 6,
                            "items": [{"type": "TextBlock", "text": truncate_group_name(g['group_id']), "fontType": "Monospace", "size": "Small", "spacing": "None", "wrap": True}]
                        },
                        {
                            "type": "Column",
                            "width": 4,
                            "items": [{"type": "TextBlock", "text": f"{lag_display} (cleared)", "fontType": "Monospace", "size": "Small", "weight": "Bolder", "color": "good", "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                        }
                    ]
                })

            if len(resolved_groups) > len(resolved_groups_in_card):
                resolved_items.append({
                    "type": "TextBlock",
                    "text": f"... and {len(resolved_groups) - len(resolved_groups_in_card)} more group(s) - full list in the log file",
                    "size": "Small",
                    "isSubtle": True,
                    "spacing": "Small",
                    "wrap": True
                })

            body.append({"type": "Container", "spacing": "Medium", "items": resolved_items})

        # Recommended Actions section removed from Teams card per requirement.
        body.append({
            "type": "Container",
            "style": "emphasis",
            "spacing": "Medium",
            "items": [
                {
                    "type": "TextBlock",
                    "text": "Recommended Actions",
                    "size": "Medium",
                    "weight": "Bolder",
                    "spacing": "None",
                    "wrap": True
                },
                {
                    "type": "TextBlock",
                    "text": "• Check consumer group health and status\n• Verify consumers are actively processing messages\n• Review consumer logs for errors or paused partitions\n• Scale consumer instances if lag continues to grow",
                    "size": "Small",
                    "spacing": "Small",
                    "wrap": True
                }
            ]
        })

        # Footer
        footer_items = [
            {
                "type": "ColumnSet",
                "columns": [
                    {
                        "type": "Column",
                        "width": "stretch",
                        "items": [{"type": "TextBlock", "text": "Kafka Consumer Group Lag Monitor", "size": "Small", "weight": "Bolder", "isSubtle": True, "spacing": "None", "wrap": True}]
                    },
                    {
                        "type": "Column",
                        "width": "auto",
                        "items": [{"type": "TextBlock", "text": f"Cluster: {cluster_display}  ·  Threshold ≥ {LAG_THRESHOLD}", "size": "Small", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                    }
                ]
            }
        ]
        if next_check and next_alert_fire:
            footer_items.append({
                "type": "TextBlock",
                "text": f"Next check: {next_check}  ·  Next alert: {next_alert_fire}",
                "size": "Small",
                "isSubtle": True,
                "spacing": "Small",
                "wrap": True
            })
        body.append({
            "type": "Container",
            "spacing": "Medium",
            "separator": True,
            "items": footer_items
        })

        payload = {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
            "type": "AdaptiveCard",
            "version": "1.5",
            "msteams": {
                "width": "Full"
            },
            "body": body
        }

        return _deliver_teams(subject, payload)

    except Exception as e:
        log_error("Exception building Teams lag alert", cluster=cluster_name, error=str(e))
        return False


def send_report(alert_groups, resolved_groups, total_groups=None, cluster_name=None, broker_count=None):
    """Send one cluster's report through email and Teams."""
    timestamp = format_ts_12h()
    next_check = format_next_check_12h(COLLECT_INTERVAL)
    next_alert_fire = format_next_alert_fire(ALERT_INTERVAL)
    cluster_tag = f" [{cluster_name}]" if cluster_name else ""

    if alert_groups:
        subject = f"Kafka Lag Alert{cluster_tag}: {len(alert_groups)} group(s) with lag"
    elif resolved_groups:
        subject = f"Kafka Lag Resolved{cluster_tag}: {len(resolved_groups)} group(s) cleared"
    else:
        subject = f"Kafka Lag Report{cluster_tag}: All groups normal"

    email_ok = send_email_alert(
        subject, alert_groups, resolved_groups, timestamp, total_groups,
        cluster_name=cluster_name, broker_count=broker_count, next_check=next_check, next_alert_fire=next_alert_fire
    )
    teams_ok = send_teams_alert(
        subject, alert_groups, resolved_groups, timestamp, total_groups,
        cluster_name=cluster_name, broker_count=broker_count, next_check=next_check, next_alert_fire=next_alert_fire
    )
    return {"email": bool(email_ok), "teams": bool(teams_ok)}


# =============================================================================
# KAFKA BROKER / CLUSTER HEALTH MONITORING
# =============================================================================

def classify_broker_error(error):
    """Convert a connection exception into a short, human-readable reason."""
    name = type(error).__name__
    text = f"{name}: {error}".lower()

    if "timeout" in text or "timed out" in text:
        return "Connection timeout"
    if "refused" in text:
        return "Connection refused"
    if "no brokers available" in text:
        return "Unreachable - no brokers available"
    if "nodename nor servname" in text or "name or service not known" in text or "getaddrinfo" in text or "dns" in text:
        return "DNS resolution failed"
    if "authentication" in text or "sasl" in text or "authoriz" in text:
        return "Authentication failed"
    if "ssl" in text or "certificate" in text:
        return "TLS/SSL handshake failed"
    if "connection" in text:
        return "Connection failed"
    return f"{name}: {error}"[:160]


def sanitize_broker_error(reason):
    """Hide broker IP addresses from alert-card failure summaries."""
    return re.sub(r"\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?\b", "broker", str(reason))


def _check_single_broker(broker, timeout_seconds, security_config=None):
    """Check connectivity to one Kafka broker using the admin protocol."""
    started = time.time()
    client = None
    timeout_ms = int(timeout_seconds * 1000)

    try:
        configs = {
            "bootstrap_servers": [broker],
            "client_id": "kafka-broker-health-check",
            "request_timeout_ms": timeout_ms,
            "reconnect_backoff_ms": 500,
            "retry_backoff_ms": 200,
            "connections_max_idle_ms": 10000,
        }

        # Merge global/per-cluster TLS + SASL settings (PLAINTEXT by default)
        if security_config:
            configs.update(security_config)

        # Add newer kafka-python options only when the installed version supports them
        supported_configs = getattr(KafkaAdminClient, "DEFAULT_CONFIG", {})
        if "bootstrap_timeout_ms" in supported_configs:
            configs["bootstrap_timeout_ms"] = timeout_ms
        if "reconnect_backoff_max_ms" in supported_configs:
            configs["reconnect_backoff_max_ms"] = 2000

        client = KafkaAdminClient(**configs)
        cluster = client.describe_cluster()
        broker_count = len(cluster.get("brokers", [])) if isinstance(cluster, dict) else 0

        return {
            "broker": broker,
            "healthy": True,
            "error": None,
            "latency_ms": int((time.time() - started) * 1000),
            "broker_count": broker_count,
        }

    except Exception as e:
        return {
            "broker": broker,
            "healthy": False,
            "error": classify_broker_error(e),
            "latency_ms": int((time.time() - started) * 1000),
            "broker_count": 0,
        }

    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass


def check_broker_health(cluster_name, brokers, security_config=None):
    """Check every broker in one cluster and return an aggregate health snapshot."""
    started = time.time()
    results = []

    log_debug("Starting broker health check", cluster=cluster_name, brokers=len(brokers))

    try:
        with ThreadPoolExecutor(max_workers=max(1, len(brokers))) as executor:
            futures = {
                executor.submit(
                    _check_single_broker, broker, BROKER_CHECK_TIMEOUT_SECONDS,
                    security_config
                ): broker
                for broker in brokers
            }

            for future in as_completed(futures, timeout=BROKER_CHECK_TIMEOUT_SECONDS + 15):
                broker = futures[future]
                try:
                    results.append(future.result())
                except Exception as e:
                    results.append({
                        "broker": broker,
                        "healthy": False,
                        "error": classify_broker_error(e),
                        "latency_ms": int((time.time() - started) * 1000),
                        "broker_count": 0,
                    })

    except Exception as e:
        log_error("Broker check timed out", cluster=cluster_name, error=str(e))

    # Preserve configured broker order and fill in any checks that never completed
    by_broker = {result["broker"]: result for result in results}
    ordered_results = []
    for broker in brokers:
        ordered_results.append(by_broker.get(broker, {
            "broker": broker,
            "healthy": False,
            "error": "Health check did not complete",
            "latency_ms": None,
            "broker_count": 0,
        }))

    total_count = len(ordered_results)
    healthy_count = sum(1 for result in ordered_results if result["healthy"])
    unhealthy_count = total_count - healthy_count

    if total_count > 0 and healthy_count == total_count:
        status = "healthy"
    elif healthy_count == 0:
        status = "down"
    else:
        status = "degraded"

    duration_ms = int((time.time() - started) * 1000)

    # Log aggregate health; per-broker details are in the collector event
    # and in the generated alert cards.
    log_broker_health(cluster_name, status, healthy_count, total_count, duration_ms)

    return {
        "cluster_name": cluster_name,
        "timestamp": format_ts_12h(),
        "status": status,
        "brokers": ordered_results,
        "total_count": total_count,
        "healthy_count": healthy_count,
        "unhealthy_count": unhealthy_count,
        "duration_ms": duration_ms,
    }


def send_broker_health_email(subject, health, event_type, timestamp, next_check=None, next_alert_fire=None):
    """Send a dark, enterprise-grade broker health email."""
    if not EMAIL_ENABLED:
        return False

    status = health["status"]
    cluster_display = str(health.get("cluster_name", "unknown"))
    cluster_display_html = html.escape(cluster_display)
    if status == "down":
        severity_color = "#f87171"
        severity_bg = "#2b1416"
        severity_border = "#7f1d1d"
        severity_label = "CRITICAL"
        banner_icon = "&#9888;"
        banner_text = f"All brokers in cluster {cluster_display_html} are unreachable. Consumer group lag monitoring is paused for this cluster."
    elif status == "degraded":
        severity_color = "#fbbf24"
        severity_bg = "#2a220d"
        severity_border = "#78350f"
        severity_label = "WARNING"
        banner_icon = "&#9888;"
        banner_text = f"{health['unhealthy_count']} of {health['total_count']} brokers in cluster {cluster_display_html} are unreachable. The cluster is running in degraded mode."
    else:
        severity_color = "#4ade80"
        severity_bg = "#0f2a1a"
        severity_border = "#166534"
        severity_label = "RESOLVED"
        banner_icon = "&#10003;"
        banner_text = f"All brokers in cluster {cluster_display_html} are reachable. Cluster connectivity is healthy."

    mono = "'SFMono-Regular', Consolas, 'Liberation Mono', Menlo, monospace"

    # Alert cards show only the cluster name - never broker IPs.
    if status == "healthy":
        cluster_status_label = "UP"
        cluster_status_color = "#4ade80"
        cluster_status_detail = f"{health['healthy_count']}/{health['total_count']} brokers reachable"
    elif status == "degraded":
        cluster_status_label = "DEGRADED"
        cluster_status_color = "#fbbf24"
        cluster_status_detail = f"{health['unhealthy_count']} of {health['total_count']} brokers unreachable"
    else:
        cluster_status_label = "DOWN"
        cluster_status_color = "#f87171"
        cluster_status_detail = f"All {health['total_count']} brokers unreachable"

    error_counts = {}
    for broker in health["brokers"]:
        if not broker["healthy"]:
            reason = broker.get("error") or "Unknown error"
            error_counts[reason] = error_counts.get(reason, 0) + 1

    failure_summary_html = " &middot; ".join(
        f"{html.escape(sanitize_broker_error(reason))} ({count})" for reason, count in sorted(error_counts.items())
    )
    failure_summary_plain = ", ".join(
        f"{sanitize_broker_error(reason)} ({count})" for reason, count in sorted(error_counts.items())
    )

    failure_row = ""
    if failure_summary_html:
        failure_row = f"""
                                <tr>
                                    <td colspan="2" style="color: #94a3b8; font-size: 11px; padding: 10px 16px; border-top: 1px solid #1f2937;">Failure summary: {failure_summary_html}</td>
                                </tr>"""

    cluster_row = f"""
                                <tr style="background-color: #111827;">
                                    <td width="60%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 60%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">{cluster_display_html}</td>
                                    <td width="40%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 40%; text-align: right;">
                                        <span style="color: {cluster_status_color}; font-weight: 700;">{cluster_status_label}</span>
                                        <div style="color: #94a3b8; font-size: 11px; margin-top: 2px;">{cluster_status_detail}</div>
                                    </td>
                                </tr>{failure_row}"""

    stats_section = f"""
                    <tr>
                        <td style="padding: 20px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td width="33.33%" valign="top" style="padding-right: 8px;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Brokers Monitored</div>
                                                    <div style="color: #f8fafc; font-size: 24px; font-weight: 700; margin-top: 6px;">{health['total_count']}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                    <td width="33.33%" valign="top" style="padding-right: 8px;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Reachable</div>
                                                    <div style="color: #4ade80; font-size: 24px; font-weight: 700; margin-top: 6px;">{health['healthy_count']}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                    <td width="33.33%" valign="top">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="background-color: #1e293b; border: 1px solid #334155; border-radius: 10px;">
                                            <tr>
                                                <td style="padding: 14px 16px;">
                                                    <div style="color: #94a3b8; font-size: 10px; font-weight: 700; letter-spacing: 0.8px; text-transform: uppercase;">Unreachable</div>
                                                    <div style="color: {severity_color}; font-size: 24px; font-weight: 700; margin-top: 6px;">{health['unhealthy_count']}</div>
                                                </td>
                                            </tr>
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    banner_section = f"""
                    <tr>
                        <td style="padding: 16px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="background-color: {severity_bg}; border: 1px solid {severity_border}; border-radius: 10px; padding: 16px;">
                                        <span style="color: {severity_color}; font-size: 13px;">{banner_icon}</span>
                                        <span style="color: {severity_color}; font-size: 13px; font-weight: 600;">&nbsp;{banner_text}</span>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    table_section = f"""
                    <tr>
                        <td style="padding: 16px 28px 4px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="padding: 8px 0 10px 0;">
                                        <span style="color: {severity_color}; font-size: 13px;">&#9679;</span>
                                        <span style="color: #f1f5f9; font-size: 14px; font-weight: 700;">&nbsp;Cluster Connectivity</span>
                                        <span style="color: #94a3b8; font-size: 12px; font-weight: 600;">&nbsp;&middot;&nbsp;{health['healthy_count']}/{health['total_count']} reachable</span>
                                    </td>
                                </tr>
                                <tr>
                                    <td style="background-color: #0f172a; border: 1px solid #1f2937; border-radius: 10px; padding: 0; overflow: hidden;">
                                        <table role="presentation" width="100%" cellspacing="0" cellpadding="0" style="font-size: 12px; table-layout: fixed; border-collapse: collapse;">
                                            <colgroup>
                                                <col style="width: 60%;">
                                                <col style="width: 40%;">
                                            </colgroup>
                                            <tr style="background-color: #1e293b;">
                                                <td width="60%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; width: 60%; border-bottom: 1px solid #334155;">Cluster</td>
                                                <td width="40%" style="color: #94a3b8; font-weight: 700; padding: 10px 16px; font-family: {mono}; font-size: 10px; letter-spacing: 0.8px; text-transform: uppercase; text-align: right; width: 40%; border-bottom: 1px solid #334155;">Status</td>
                                            </tr>
                                            {cluster_row}
                                        </table>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>"""

    if status == "healthy":
        actions = [
            "No action required - all brokers are reachable",
            "Verify replication and ISR health after broker recovery",
            "Review broker logs for the root cause of the outage",
        ]
    else:
        actions = [
            "Verify broker processes are running and listening on advertised ports",
            "Check network connectivity, firewall rules, and security groups",
            "Confirm DNS resolution and advertised listener configuration",
            "Review broker logs for crashes, restarts, or resource exhaustion",
            "Validate TLS/SASL credentials if authentication is enabled",
        ]

    action_rows = "".join(
        f'<tr><td style="color: #cbd5e1; font-size: 13px; line-height: 24px;">&bull;&nbsp; {action}</td></tr>'
        for action in actions
    )

    actions_section = f"""
                    <tr>
                        <td style="padding: 20px 28px 8px 28px;">
                            <details>
                                <summary style="cursor: pointer; list-style: none; background-color: #1e293b; border-left: 3px solid {severity_color}; border-radius: 8px; padding: 14px 18px; color: #f1f5f9; font-size: 13px; font-weight: 700;">
                                    <span class="ra-chevron" style="color: {severity_color}; font-size: 12px;">&#9656;</span>
                                    &nbsp;Recommended Actions
                                    <span class="ra-open-label" style="float: right; color: #94a3b8; font-size: 11px; font-weight: 400;">Click to expand</span>
                                    <span class="ra-close-label" style="display: none; float: right; color: #94a3b8; font-size: 11px; font-weight: 400;">Click to collapse</span>
                                </summary>
                                <div style="background-color: #1e293b; border-left: 3px solid {severity_color}; border-radius: 0 0 8px 8px; padding: 14px 18px; margin-top: 2px;">
                                    <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                        {action_rows}
                                    </table>
                                </div>
                            </details>
                        </td>
                    </tr>"""

    html_body = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <meta name="color-scheme" content="dark">
    <meta name="supported-color-schemes" content="dark">
    <title>{subject}</title>
    <style>
        details > summary {{ list-style: none; }}
        details > summary::-webkit-details-marker {{ display: none; }}
        .ra-chevron {{ display: inline-block; transition: transform 0.2s ease; }}
        details[open] .ra-chevron {{ transform: rotate(90deg); }}
        details[open] .ra-open-label {{ display: none !important; }}
        details[open] .ra-close-label {{ display: inline !important; }}
    </style>
</head>
<body style="margin: 0; padding: 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, sans-serif;">
    <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
        <tr>
            <td align="center" style="padding: 32px 12px;">
                <table role="presentation" width="680" cellspacing="0" cellpadding="0" style="width: 100%; max-width: 680px; background-color: #111827; border: 1px solid #1f2937; border-radius: 14px; overflow: hidden;">
                    <!-- Severity accent bar -->
                    <tr>
                        <td style="height: 4px; background-color: {severity_color}; font-size: 0; line-height: 0;">&nbsp;</td>
                    </tr>

                    <!-- Header -->
                    <tr>
                        <td style="background-color: #0f172a; padding: 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td valign="top">
                                        <div style="color: #64748b; font-size: 10px; font-weight: 700; letter-spacing: 2px; text-transform: uppercase;">Kafka Observability</div>
                                        <div style="color: #f8fafc; font-size: 24px; font-weight: 700; letter-spacing: -0.3px; margin-top: 8px;">Kafka Broker Health Report</div>
                                        <div style="color: #94a3b8; font-size: 12px; margin-top: 10px;">Cluster: {cluster_display_html} &nbsp;&middot;&nbsp; {timestamp} &nbsp;&middot;&nbsp; {health['healthy_count']}/{health['total_count']} brokers reachable &nbsp;&middot;&nbsp; Check completed in {health['duration_ms']} ms</div>
                                    </td>
                                    <td valign="top" align="right" style="padding-left: 16px;">
                                        <span style="display: inline-block; padding: 7px 14px; border-radius: 999px; background-color: {severity_bg}; border: 1px solid {severity_border}; color: {severity_color}; font-size: 11px; font-weight: 700; letter-spacing: 1px;">{severity_label}</span>
                                    </td>
                                </tr>
                            </table>
                        </td>
                    </tr>

                    <!-- Status banner -->
                    {banner_section}

                    <!-- Summary stats -->
                    {stats_section}

                    <!-- Broker table -->
                    {table_section}

                    <!-- Recommended actions -->
                    {actions_section}

                    <!-- Footer -->
                    <tr>
                        <td style="background-color: #0f172a; border-top: 1px solid #1f2937; padding: 18px 28px;">
                            <table role="presentation" width="100%" cellspacing="0" cellpadding="0">
                                <tr>
                                    <td style="color: #64748b; font-size: 11px;">Generated by <span style="color: #94a3b8; font-weight: 600;">Kafka Consumer Group Lag Monitor</span></td>
                                    <td align="right" style="color: #64748b; font-size: 11px;">Cluster: {cluster_display_html}</td>
                                </tr>
                                {f'<tr><td colspan="2" style="color: #94a3b8; font-size: 11px; padding-top: 8px;">Next check at: {html.escape(next_check)} &nbsp;&middot;&nbsp; Next alert fire at: {html.escape(next_alert_fire)}</td></tr>' if next_check and next_alert_fire else ''}
                            </table>
                        </td>
                    </tr>
                </table>
            </td>
        </tr>
    </table>
</body>
</html>"""

    divider = "=" * 64
    text_lines = [
        "KAFKA BROKER HEALTH REPORT",
        divider,
        f"Severity  : {severity_label}",
        f"Timestamp : {timestamp}",
        f"Cluster   : {cluster_display}",
        f"Status    : {status.upper()} ({health['healthy_count']}/{health['total_count']} brokers reachable)",
        f"Next Check: {next_check}" if next_check else "",
        f"Next Alert: {next_alert_fire}" if next_alert_fire else "",
        "",
        "SUMMARY",
        "-" * 64,
        f"Brokers Monitored : {health['total_count']}",
        f"Reachable         : {health['healthy_count']}",
        f"Unreachable       : {health['unhealthy_count']}",
        "",
        "CLUSTER STATUS",
        "-" * 64,
        f"{cluster_display:<36} {cluster_status_label} ({health['healthy_count']}/{health['total_count']} reachable)",
    ]

    if failure_summary_plain:
        text_lines.append(f"Failure summary: {failure_summary_plain}")

    text_lines.extend([
        "",
        "RECOMMENDED ACTIONS",
        "-" * 64,
    ])
    for action in actions:
        text_lines.append(f"  - {action}")

    return _deliver_email(subject, html_body, "\n".join(text_lines))


def send_broker_health_teams(subject, health, event_type, timestamp, next_check=None, next_alert_fire=None):
    """Send an enterprise Adaptive Card for broker health."""
    if not TEAMS_ENABLED:
        return False

    status = health["status"]
    cluster_display = health.get("cluster_name", "unknown")
    if status == "down":
        severity_color = "attention"
        severity_label = "CRITICAL"
        banner_text = f"All brokers in cluster {cluster_display} are unreachable. Consumer group lag monitoring is paused for this cluster."
    elif status == "degraded":
        severity_color = "warning"
        severity_label = "WARNING"
        banner_text = f"{health['unhealthy_count']} of {health['total_count']} brokers in cluster {cluster_display} are unreachable. Cluster is running in degraded mode."
    else:
        severity_color = "good"
        severity_label = "RESOLVED"
        banner_text = f"All brokers in cluster {cluster_display} are reachable. Cluster connectivity is healthy."

    try:
        header = {
            "type": "Container",
            "style": "emphasis",
            "bleed": True,
            "items": [
                {
                    "type": "ColumnSet",
                    "columns": [
                        {
                            "type": "Column",
                            "width": "stretch",
                            "items": [
                                {
                                    "type": "TextBlock",
                                    "text": "KAFKA OBSERVABILITY",
                                    "size": "Small",
                                    "weight": "Bolder",
                                    "isSubtle": True,
                                    "spacing": "None",
                                    "wrap": True
                                },
                                {
                                    "type": "TextBlock",
                                    "text": "Kafka Broker Health Report",
                                    "size": "Large",
                                    "weight": "Bolder",
                                    "spacing": "Small",
                                    "wrap": True
                                },
                                {
                                    "type": "TextBlock",
                                    "text": f"{timestamp}  ·  Cluster: {cluster_display}  ·  {health['healthy_count']}/{health['total_count']} brokers reachable  ·  {health['duration_ms']} ms",
                                    "size": "Small",
                                    "isSubtle": True,
                                    "spacing": "Small",
                                    "wrap": True
                                }
                            ]
                        },
                        {
                            "type": "Column",
                            "width": "auto",
                            "verticalContentAlignment": "Center",
                            "items": [
                                {
                                    "type": "TextBlock",
                                    "text": severity_label,
                                    "size": "Small",
                                    "weight": "Bolder",
                                    "color": severity_color,
                                    "wrap": True
                                }
                            ]
                        }
                    ]
                }
            ]
        }

        def stat_card(label, value, color="default"):
            return {
                "type": "Column",
                "width": 1,
                "items": [
                    {
                        "type": "Container",
                        "style": "emphasis",
                        "items": [
                            {
                                "type": "TextBlock",
                                "text": label,
                                "size": "Small",
                                "weight": "Bolder",
                                "isSubtle": True,
                                "spacing": "None",
                                "wrap": True
                            },
                            {
                                "type": "TextBlock",
                                "text": str(value),
                                "size": "Large",
                                "weight": "Bolder",
                                "color": color,
                                "spacing": "Small",
                                "wrap": True
                            }
                        ]
                    }
                ]
            }

        summary = {
            "type": "ColumnSet",
            "spacing": "Medium",
            "columns": [
                stat_card("BROKERS MONITORED", health["total_count"]),
                stat_card("REACHABLE", health["healthy_count"], "good"),
                stat_card("UNREACHABLE", health["unhealthy_count"], severity_color)
            ]
        }

        banner = {
            "type": "TextBlock",
            "text": ("✓ " if status == "healthy" else "⚠ ") + banner_text,
            "color": severity_color,
            "weight": "Bolder",
            "spacing": "Medium",
            "wrap": True
        }

        # Alert cards show only the cluster name - never broker IPs.
        if status == "healthy":
            cluster_status_label = "UP"
            cluster_status_detail = f"{health['healthy_count']}/{health['total_count']} brokers reachable"
        elif status == "degraded":
            cluster_status_label = "DEGRADED"
            cluster_status_detail = f"{health['unhealthy_count']} of {health['total_count']} brokers unreachable"
        else:
            cluster_status_label = "DOWN"
            cluster_status_detail = f"All {health['total_count']} brokers unreachable"

        error_counts = {}
        for broker in health["brokers"]:
            if not broker["healthy"]:
                reason = broker.get("error") or "Unknown error"
                error_counts[reason] = error_counts.get(reason, 0) + 1

        cluster_row = {
            "type": "ColumnSet",
            "spacing": "Small",
            "columns": [
                {
                    "type": "Column",
                    "width": 6,
                    "items": [{"type": "TextBlock", "text": cluster_display, "fontType": "Monospace", "size": "Small", "spacing": "None", "wrap": True}]
                },
                {
                    "type": "Column",
                    "width": 4,
                    "items": [
                        {"type": "TextBlock", "text": cluster_status_label, "size": "Small", "weight": "Bolder", "color": severity_color, "horizontalAlignment": "Right", "spacing": "None", "wrap": True},
                        {"type": "TextBlock", "text": cluster_status_detail, "size": "Small", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}
                    ]
                }
            ]
        }

        broker_section_items = [
            {
                "type": "TextBlock",
                "text": f"Cluster Connectivity  ·  {health['healthy_count']}/{health['total_count']} reachable",
                "size": "Medium",
                "weight": "Bolder",
                "color": severity_color,
                "wrap": True
            },
            {
                "type": "ColumnSet",
                "spacing": "Small",
                "columns": [
                    {
                        "type": "Column",
                        "width": 6,
                        "items": [{"type": "TextBlock", "text": "CLUSTER", "size": "Small", "weight": "Bolder", "isSubtle": True, "spacing": "None", "wrap": True}]
                    },
                    {
                        "type": "Column",
                        "width": 4,
                        "items": [{"type": "TextBlock", "text": "STATUS", "size": "Small", "weight": "Bolder", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                    }
                ]
            },
            cluster_row
        ]

        if error_counts:
            failure_summary = ", ".join(
                f"{sanitize_broker_error(reason)} ({count})" for reason, count in sorted(error_counts.items())
            )
            broker_section_items.append({
                "type": "TextBlock",
                "text": f"Failure summary: {failure_summary}",
                "size": "Small",
                "isSubtle": True,
                "spacing": "Small",
                "wrap": True
            })

        broker_section = {
            "type": "Container",
            "spacing": "Medium",
            "items": broker_section_items
        }

        # Recommended Actions section removed from Teams card per requirement.
        # Kept here (commented) for easy re-enable later.
        # if status == "healthy":
        #     actions_text = "• No action required - all brokers are reachable\n• Verify replication and ISR health after broker recovery\n• Review broker logs for the root cause of the outage"
        # else:
        #     actions_text = "• Verify broker processes are running and listening on advertised ports\n• Check network connectivity, firewall rules, and security groups\n• Confirm DNS resolution and advertised listener configuration\n• Review broker logs for crashes, restarts, or resource exhaustion\n• Validate TLS/SASL credentials if authentication is enabled"
        #
        # actions = {
        #     "type": "Container",
        #     "style": "emphasis",
        #     "spacing": "Medium",
        #     "items": [
        #         {
        #             "type": "TextBlock",
        #             "text": "Recommended Actions",
        #             "size": "Medium",
        #             "weight": "Bolder",
        #             "spacing": "None",
        #             "wrap": True
        #         },
        #         {
        #             "type": "TextBlock",
        #             "text": actions_text,
        #             "size": "Small",
        #             "spacing": "Small",
        #             "wrap": True
        #         }
        #     ]
        # }

        footer_items = [
                {
                    "type": "ColumnSet",
                    "columns": [
                        {
                            "type": "Column",
                            "width": "stretch",
                            "items": [{"type": "TextBlock", "text": "Kafka Consumer Group Lag Monitor", "size": "Small", "weight": "Bolder", "isSubtle": True, "spacing": "None", "wrap": True}]
                        },
                        {
                            "type": "Column",
                            "width": "auto",
                            "items": [{"type": "TextBlock", "text": f"Cluster: {cluster_display}", "size": "Small", "isSubtle": True, "horizontalAlignment": "Right", "spacing": "None", "wrap": True}]
                        }
                    ]
                }
        ]
        if next_check and next_alert_fire:
            footer_items.append({
                "type": "TextBlock",
                "text": f"Next check: {next_check}  ·  Next alert: {next_alert_fire}",
                "size": "Small",
                "isSubtle": True,
                "spacing": "Small",
                "wrap": True
            })
        footer = {
            "type": "Container",
            "spacing": "Medium",
            "separator": True,
            "items": footer_items
        }

        payload = {
            "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
            "type": "AdaptiveCard",
            "version": "1.5",
            "msteams": {
                "width": "Full"
            },
            "body": [header, summary, banner, broker_section, footer]
        }

        return _deliver_teams(subject, payload)

    except Exception as e:
        log_error("Exception building Teams broker health alert",
                  cluster=health.get("cluster_name", "unknown"), error=str(e))
        return False


# =============================================================================
# KAFKA CONSUMER GROUP LAG MONITORING
# =============================================================================

def get_consumer_group_lag(brokers, cluster_name=None, consumer_groups=None,
                           excluded_consumer_groups=None, security_config=None,
                           return_details=False):
    """Get consumer group lag for one cluster.

    Calculates actual lag: end_offset - committed_offset per partition.
    Returns dict mapping group_id -> total_lag.

    Groups in excluded_consumer_groups (or the global exclude list) are skipped
    even when they appear in the monitor list.

    With return_details=True the result also includes failed_groups,
    excluded_groups, error and performed so the alerter can distinguish
    "lag really cleared" from "this scan could not read the group".
    """
    lag_data = {}
    failed_groups = {}
    groups_found = 0
    fatal_error = None
    groups_to_monitor = consumer_groups if consumer_groups is not None else CONSUMER_GROUPS_TO_MONITOR
    groups_to_exclude = (
        excluded_consumer_groups
        if excluded_consumer_groups is not None
        else CONSUMER_GROUPS_TO_EXCLUDE
    )
    excluded_group_ids = {str(group) for group in (groups_to_exclude or [])}
    admin_client = None

    try:
        # Create admin client with TLS/SASL settings (PLAINTEXT default)
        client_config = {
            "bootstrap_servers": brokers,
            "client_id": "kafka-lag-monitor",
            "request_timeout_ms": KAFKA_REQUEST_TIMEOUT_MS,
            "connections_max_idle_ms": 10000,
        }
        if security_config:
            client_config.update(security_config)
        admin_client = KafkaAdminClient(**client_config)

        # List all consumer groups
        groups = admin_client.list_groups()

        # Filter groups if specified
        if groups_to_monitor:
            groups = [g for g in groups if g.get('group_id') in groups_to_monitor]

        # Exclusions always win over the monitor list. Track matches so the
        # operator can see that the configured exclusion actually applied.
        excluded_found = sorted(
            str(g.get('group_id')) for g in groups
            if g.get('group_id') in excluded_group_ids
        )
        if excluded_group_ids:
            groups = [
                g for g in groups
                if g.get('group_id') not in excluded_group_ids
            ]
        if excluded_found:
            log_debug(
                "Excluded consumer groups from lag check",
                cluster=cluster_name,
                count=len(excluded_found),
                groups=",".join(excluded_found),
            )

        groups_found = len(groups)
        if not groups:
            log_debug("No consumer groups found on cluster", cluster=cluster_name)

        # Process each group
        for group in groups:
            group_name = group.get('group_id', 'unknown')
            total_lag = 0
            group_topics = set()

            try:
                # Get committed offsets for this group
                offsets_result = admin_client.list_group_offsets({group_name: None})

                if not offsets_result or group_name not in offsets_result:
                    failed_groups[group_name] = "no committed offsets returned"
                    continue

                group_offsets = offsets_result[group_name]

                if not group_offsets:
                    failed_groups[group_name] = "no committed offsets for group"
                    continue

                # group_offsets is a dict mapping TopicPartition -> OffsetAndMetadata
                topic_partitions = list(group_offsets.keys())
                group_topics = {tp.topic for tp in topic_partitions}

                # Get end offsets for all partitions at once
                # list_partition_offsets expects dict mapping TopicPartition -> timestamp (-1 for latest)
                end_offset_spec = {tp: -1 for tp in topic_partitions}
                end_offsets_result = admin_client.list_partition_offsets(end_offset_spec)

                for tp, offset_meta in group_offsets.items():
                    committed_offset = offset_meta.offset

                    # Get end offset for this partition
                    end_offset_obj = end_offsets_result.get(tp)
                    end_offset = end_offset_obj.offset if end_offset_obj else committed_offset

                    if isinstance(committed_offset, int) and isinstance(end_offset, int):
                        partition_lag = max(0, end_offset - committed_offset)
                        total_lag += partition_lag

            except Exception as e:
                failed_groups[group_name] = str(e)
                log_error("Error getting offsets for consumer group",
                          cluster=cluster_name, group=group_name, error=str(e))
                continue

            lag_data[group_name] = total_lag

            # Per-group detail is DEBUG so a 5-second collector does not flood
            # the log; the summary line below is written once per cycle.
            log_consumer_group_lag(
                cluster_name, group_name, total_lag, LAG_THRESHOLD,
                alerting=(total_lag >= LAG_THRESHOLD), topics=group_topics
            )

        above_threshold = sum(
            1 for lag in lag_data.values() if lag >= LAG_THRESHOLD
        )
        log_debug("Consumer group lag check completed", cluster=cluster_name,
                  groups_found=groups_found, groups_checked=len(lag_data),
                  excluded_groups=len(excluded_found),
                  above_threshold=above_threshold, failed=len(failed_groups))

    except Exception as e:
        fatal_error = str(e)
        log_error("Error getting consumer group lag", cluster=cluster_name, error=str(e))

    finally:
        if admin_client is not None:
            try:
                admin_client.close()
            except Exception:
                pass

    if return_details:
        performed = fatal_error is None and bool(lag_data)
        reason = None
        if fatal_error:
            reason = fatal_error
        elif not groups_found:
            reason = "no consumer groups returned"
        elif not lag_data:
            reason = "no committed offsets returned"
        return {
            "groups": lag_data,
            "failed_groups": failed_groups,
            "excluded_groups": sorted(excluded_group_ids),
            "error": fatal_error,
            "performed": performed,
            "reason": reason,
        }

    return lag_data


def collect_cluster_event(cluster):
    """Job 1: check one cluster and write a snapshot event for the alerter."""
    cluster_name = cluster["name"]
    brokers = cluster["brokers"]
    consumer_groups = cluster.get("consumer_groups")
    excluded_consumer_groups = cluster.get("excluded_consumer_groups")
    security_config = build_kafka_security_config(cluster)

    log_health_check_start(cluster_name, len(brokers), COLLECT_INTERVAL)

    health = None
    lag_details = {
        "performed": False,
        "groups": {},
        "failed_groups": {},
        "excluded_groups": [],
        "error": None,
        "reason": "broker health checks disabled",
    }

    if BROKER_HEALTH_ENABLED:
        health = check_broker_health(
            cluster_name, brokers, security_config=security_config
        )

        if health["status"] == "down":
            lag_details["reason"] = "cluster is down - lag scan skipped"
            log_debug(
                "Cluster unreachable - skipping consumer group lag check",
                cluster=cluster_name, broker_status=health["status"],
            )
        else:
            log_cluster_check_start(cluster_name, len(brokers), COLLECT_INTERVAL)
            lag_details = get_consumer_group_lag(
                brokers,
                cluster_name=cluster_name,
                consumer_groups=consumer_groups,
                excluded_consumer_groups=excluded_consumer_groups,
                security_config=security_config,
                return_details=True,
            )
    else:
        log_cluster_check_start(cluster_name, len(brokers), COLLECT_INTERVAL)
        lag_details = get_consumer_group_lag(
            brokers,
            cluster_name=cluster_name,
            consumer_groups=consumer_groups,
            excluded_consumer_groups=excluded_consumer_groups,
            security_config=security_config,
            return_details=True,
        )

    now = time.time()
    event = {
        "schema_version": 1,
        "event_id": uuid.uuid4().hex,
        "collected_at": now,
        "collected_at_display": format_ts_12h(now),
        "cluster": cluster_name,
        "brokers_configured": len(brokers),
        "lag_threshold": LAG_THRESHOLD,
        "broker_health": health,
        "lag": {
            "performed": bool(lag_details.get("performed")),
            "groups": lag_details.get("groups") or {},
            "failed_groups": lag_details.get("failed_groups") or {},
            "excluded_groups": lag_details.get("excluded_groups") or [],
            "error": lag_details.get("error"),
            "reason": lag_details.get("reason"),
        },
    }
    event_path = write_collector_event(event)

    lagging = sum(
        1 for lag in event["lag"]["groups"].values()
        if isinstance(lag, (int, float)) and lag >= LAG_THRESHOLD
    )
    log_info(
        "Collector snapshot written",
        cluster=cluster_name,
        broker_status=(health or {}).get("status", "disabled"),
        groups=len(event["lag"]["groups"]),
        lagging=lagging,
        event_file=os.path.basename(event_path),
    )
    return event


def collect_all_clusters_once():
    """Run one collector cycle across every configured cluster."""
    clusters = get_kafka_clusters()
    if not clusters:
        log_error("No Kafka clusters configured. Add entries to KAFKA_CLUSTERS.")
        return 0

    log_debug("Collector cycle started", clusters=len(clusters),
              interval_seconds=COLLECT_INTERVAL)

    collected = 0
    for cluster in clusters:
        try:
            collect_cluster_event(cluster)
            collected += 1
        except Exception as e:
            log_error("Unhandled error during collector cycle",
                      cluster=cluster.get("name", "unknown"), error=str(e))
    return collected


def _collector_loop(stop_event, run_once=False):
    """Run the collector on its fast interval until stopped."""
    log_info("Collector loop started", interval_seconds=COLLECT_INTERVAL)
    while not stop_event.is_set():
        try:
            collect_all_clusters_once()
        except Exception as e:
            log_error("Unhandled error during collector loop", error=str(e))
        if run_once:
            break
        if stop_event.wait(COLLECT_INTERVAL):
            break
    log_info("Collector loop stopped")


def _delivery_succeeded(result):
    """Return True when at least one enabled alert channel accepted the alert.

    When no channels are enabled we still advance state so the alerter does not
    retry the same event forever.
    """
    attempts = []
    if EMAIL_ENABLED:
        attempts.append(result.get("email"))
    if TEAMS_ENABLED:
        attempts.append(result.get("teams"))
    if not attempts:
        return True
    return any(bool(attempt) for attempt in attempts)


def _log_channel_deliveries(cluster_name, alert_type, count, delivery):
    """Log one line per successful notification channel."""
    for channel, delivered in delivery.items():
        if delivered:
            log_alert_sent(cluster_name, alert_type, count, channel.upper())


def _process_lag_alerts(cluster_name, event, alert_state, now, broker_count):
    """Decide which lag alerts are due for one cluster's latest event."""
    lag_info = event.get("lag") or {}
    excluded_groups = {
        str(group) for group in (lag_info.get("excluded_groups") or [])
    }
    if not lag_info.get("performed"):
        # Even when the scan itself is not usable, remove newly excluded groups
        # from state. This prevents a later re-inclusion from inheriting stale
        # alert timestamps, and keeps the "excluded means ignored" guarantee.
        lag_state = alert_state.get("lag") or {}
        previous = lag_state.get("alerting_groups") or {}
        if excluded_groups and isinstance(previous, dict):
            kept = {
                group_id: prev for group_id, prev in previous.items()
                if str(group_id) not in excluded_groups
            }
            if len(kept) != len(previous):
                log_info(
                    "Alerter: removed excluded groups from lag state",
                    cluster=cluster_name,
                    groups=len(previous) - len(kept),
                )
                next_state = dict(lag_state)
                next_state["alerting_groups"] = kept
                return {
                    "state": next_state,
                    "delivered": True,
                    "alert_groups": [],
                    "resolved_groups": [],
                    "total_groups": len(lag_info.get("groups") or {}),
                }
        log_info(
            "Alerter: lag scan not usable - keeping previous lag state",
            cluster=cluster_name,
            reason=lag_info.get("reason") or "unknown",
        )
        return None

    current_groups = lag_info.get("groups") or {}
    failed_groups = set((lag_info.get("failed_groups") or {}).keys())
    threshold = event.get("lag_threshold", LAG_THRESHOLD)
    lag_state = alert_state.get("lag") or {}
    previous = lag_state.get("alerting_groups") or {}
    if not isinstance(previous, dict):
        previous = {}

    current_alerting = {}
    for group_id, lag in current_groups.items():
        group_id = str(group_id)
        if group_id in excluded_groups:
            continue
        if isinstance(lag, (int, float)) and lag >= threshold:
            current_alerting[group_id] = int(lag)

    # Due alerts: new groups, or persistent groups whose realert interval
    # elapsed. With LAG_REALERT_INTERVAL=0 every firing cycle re-alerts.
    alert_groups = []
    for group_id, lag in sorted(current_alerting.items()):
        prev = previous.get(group_id)
        last_alert_at = prev.get("last_alert_at", 0) if isinstance(prev, dict) else 0
        if (
            not isinstance(prev, dict)
            or LAG_REALERT_INTERVAL <= 0
            or (now - float(last_alert_at or 0)) >= LAG_REALERT_INTERVAL
        ):
            alert_groups.append({"group_id": group_id, "lag": lag})

    # Resolved: previously alerted and now below threshold. Groups whose scan
    # failed are kept in alert state instead of being treated as recovered.
    # Excluded groups are dropped silently: exclusion is not a recovery.
    resolved_groups = []
    for group_id, prev in previous.items():
        if group_id in failed_groups or group_id in excluded_groups:
            continue
        if group_id not in current_alerting:
            previous_lag = prev.get("lag", 0) if isinstance(prev, dict) else 0
            resolved_groups.append({"group_id": group_id, "lag": previous_lag})

    next_alerting = {}
    for group_id, lag in current_alerting.items():
        prev = previous.get(group_id)
        prev = prev if isinstance(prev, dict) else {}
        next_alerting[group_id] = {
            "lag": lag,
            "first_seen_at": prev.get("first_seen_at", now),
            "last_alert_at": prev.get("last_alert_at", 0),
        }
    for group_id in failed_groups:
        if group_id in excluded_groups:
            continue
        if group_id in previous:
            next_alerting[group_id] = previous[group_id]

    next_state = {
        "alerting_groups": next_alerting,
        "last_scan_at": event.get("collected_at", now),
        "last_scan_timestamp": event.get("collected_at_display"),
    }

    if not alert_groups and not resolved_groups:
        log_debug("Alerter: no lag alert due", cluster=cluster_name,
                  alerting_groups=len(current_alerting))
        return {
            "state": next_state,
            "delivered": True,
            "alert_groups": [],
            "resolved_groups": [],
            "total_groups": len(current_groups),
        }

    log_warning(
        "Alerter: lag alerts due",
        cluster=cluster_name,
        alert_groups=len(alert_groups),
        resolved_groups=len(resolved_groups),
        threshold=threshold,
    )
    for group in resolved_groups:
        log_lag_resolved(cluster_name, group["group_id"], group["lag"])

    delivery = send_report(
        alert_groups,
        resolved_groups,
        total_groups=len(current_groups),
        cluster_name=cluster_name,
        broker_count=broker_count,
    )
    delivered = _delivery_succeeded(delivery)

    if delivered:
        for group in alert_groups:
            next_alerting[group["group_id"]]["last_alert_at"] = now
        if alert_groups:
            _log_channel_deliveries(
                cluster_name, "LAG_ALERT", len(alert_groups), delivery
            )
        if resolved_groups:
            _log_channel_deliveries(
                cluster_name, "LAG_RESOLVED", len(resolved_groups), delivery
            )
    else:
        next_state = None
        log_error(
            "Alerter: lag alert delivery failed - keeping previous state for retry",
            cluster=cluster_name,
        )

    return {
        "state": next_state,
        "delivered": delivered,
        "alert_groups": alert_groups,
        "resolved_groups": resolved_groups,
        "total_groups": len(current_groups),
    }


def _process_broker_alerts(cluster_name, event, alert_state, now):
    """Decide whether a broker health alert/recovery is due for one cluster."""
    raw_health = event.get("broker_health")
    if not isinstance(raw_health, dict):
        return None

    health = dict(raw_health)
    health.setdefault("cluster_name", cluster_name)
    status = health.get("status", "unknown")
    previous = alert_state.get("broker") or {}
    if not isinstance(previous, dict):
        previous = {}

    previous_status = previous.get("status")
    previous_unhealthy = set(previous.get("unhealthy_brokers") or [])
    current_unhealthy = {
        broker.get("broker")
        for broker in health.get("brokers", [])
        if not broker.get("healthy")
    }
    last_alert_at = float(previous.get("last_alert_at") or 0)

    event_type = None
    if status == "healthy":
        if previous_status in ("degraded", "down") or previous_unhealthy:
            event_type = "recovery"
    else:
        if (
            previous_status in (None, "healthy")
            or previous_status != status
            or current_unhealthy != previous_unhealthy
        ):
            event_type = "alert"
        elif (
            BROKER_REALERT_INTERVAL > 0
            and (now - last_alert_at) >= BROKER_REALERT_INTERVAL
        ):
            event_type = "alert"

    next_state = {
        "status": status,
        "unhealthy_brokers": sorted(current_unhealthy),
        "healthy_count": health.get("healthy_count"),
        "total_count": health.get("total_count"),
        "last_alert_at": last_alert_at,
        "last_check_at": event.get("collected_at", now),
        "last_check_timestamp": health.get("timestamp")
        or event.get("collected_at_display"),
    }

    if event_type is None:
        if status != "healthy":
            log_info(
                "Alerter: no broker alert due - waiting for state change or re-alert interval",
                cluster=cluster_name, status=status,
            )
        return {"state": next_state, "delivered": True, "event_type": None}

    total_count = health.get("total_count", len(health.get("brokers", [])))
    if event_type == "recovery":
        subject = (
            f"Kafka Broker Health Recovered [{cluster_name}]: "
            f"{health.get('healthy_count', 0)}/{total_count} brokers reachable"
        )
    elif status == "down":
        subject = (
            f"Kafka Cluster DOWN [{cluster_name}]: "
            f"all {total_count} brokers unreachable"
        )
    else:
        subject = (
            f"Kafka Broker Alert [{cluster_name}]: "
            f"{health.get('unhealthy_count', 0)} of {total_count} brokers unreachable"
        )

    timestamp = format_ts_12h(now)
    next_check = format_next_check_12h(COLLECT_INTERVAL)
    next_alert_fire = format_next_alert_fire(ALERT_INTERVAL)

    log_warning("Alerter: broker health alert due", cluster=cluster_name,
                type=event_type, subject=subject)
    delivery = {
        "email": send_broker_health_email(
            subject, health, event_type, timestamp,
            next_check=next_check, next_alert_fire=next_alert_fire,
        ),
        "teams": send_broker_health_teams(
            subject, health, event_type, timestamp,
            next_check=next_check, next_alert_fire=next_alert_fire,
        ),
    }
    delivered = _delivery_succeeded(delivery)
    if delivered:
        next_state["last_alert_at"] = now
        _log_channel_deliveries(
            cluster_name, f"BROKER_{event_type.upper()}", 1, delivery
        )
    else:
        next_state = None
        log_error(
            "Alerter: broker alert delivery failed - keeping previous state for retry",
            cluster=cluster_name,
        )

    return {
        "state": next_state,
        "delivered": delivered,
        "event_type": event_type,
    }


def fire_alerts_once():
    """Job 2: read collector events and fire all due email/Teams alerts."""
    lock = _EventSpoolLock()
    if not lock.acquire():
        log_warning("Alerter: another alerter cycle is running - skipping this one")
        return 0

    try:
        event_files = _list_event_files()
        if not event_files:
            log_info("Alerter: no collector events pending")
            return 0

        events = load_collector_events(event_files)

        # Only the newest snapshot per cluster matters at firing time. Older
        # snapshots are retained on disk until this cycle finishes.
        latest = {}
        for event in events:
            cluster_name = str(event.get("cluster"))
            collected_at = float(event.get("collected_at") or 0)
            previous = latest.get(cluster_name)
            if previous is None or collected_at > float(previous.get("collected_at") or 0):
                latest[cluster_name] = event

        now = time.time()
        any_delivery_failure = False
        processed_clusters = 0

        for cluster_name, event in sorted(latest.items()):
            event_age = now - float(event.get("collected_at") or 0)
            if event_age > EVENT_STALE_SECONDS:
                log_warning(
                    "Alerter: latest collector event is stale - skipping cluster",
                    cluster=cluster_name,
                    age_seconds=int(event_age),
                    max_age_seconds=EVENT_STALE_SECONDS,
                )
                continue

            try:
                alert_state = load_fire_state(cluster_name)
                new_state = dict(alert_state)
                broker_count = event.get("brokers_configured")
                if not isinstance(broker_count, int):
                    broker_count = len(
                        (event.get("broker_health") or {}).get("brokers", [])
                    )

                broker_result = _process_broker_alerts(
                    cluster_name, event, alert_state, now
                )
                if broker_result is not None:
                    if broker_result.get("state") is not None:
                        new_state["broker"] = broker_result["state"]
                    if not broker_result.get("delivered", True):
                        any_delivery_failure = True

                lag_result = _process_lag_alerts(
                    cluster_name, event, alert_state, now, broker_count
                )
                if lag_result is not None:
                    if lag_result.get("state") is not None:
                        new_state["lag"] = lag_result["state"]
                    if not lag_result.get("delivered", True):
                        any_delivery_failure = True

                new_state["last_event_at"] = event.get("collected_at")
                new_state["last_event_display"] = event.get("collected_at_display")
                new_state["last_event_id"] = event.get("event_id")
                if not save_fire_state(cluster_name, new_state):
                    any_delivery_failure = True
                    log_error(
                        "Alerter: could not persist fire state - events kept for retry",
                        cluster=cluster_name,
                    )
                else:
                    processed_clusters += 1

            except Exception as e:
                any_delivery_failure = True
                log_error(
                    "Alerter: unhandled error while processing cluster - events kept for retry",
                    cluster=cluster_name, error=str(e),
                )

        if any_delivery_failure:
            log_warning(
                "Alerter: keeping collector events because a delivery or processing step failed",
                files=len(event_files),
            )
        else:
            delete_event_files(event_files)

        log_info(
            "Alerter cycle completed",
            events_read=len(events),
            clusters_processed=processed_clusters,
            event_files=len(event_files),
        )
        return processed_clusters
    finally:
        lock.release()


def _alerter_loop(stop_event, run_once=False):
    """Run the alert firer on its configured interval until stopped."""
    log_info("Alerter loop started", interval_seconds=ALERT_INTERVAL)
    while not stop_event.is_set():
        try:
            fire_alerts_once()
        except Exception as e:
            log_error("Unhandled error during alerter loop", error=str(e))
        if run_once:
            break
        if stop_event.wait(ALERT_INTERVAL):
            break
    log_info("Alerter loop stopped")


# =============================================================================
# MAIN LOOP
# =============================================================================

def _start_thread(name, target, stop_event):
    thread = threading.Thread(
        target=target,
        args=(stop_event,),
        name=name,
        daemon=True,
    )
    thread.start()
    return thread


# =============================================================================
# STARTUP CONFIGURATION CHECKS
# =============================================================================

_ENV_KEY_PATTERN = re.compile(r"^[A-Z][A-Z0-9_]*$")


def _read_env_file_keys(path, include_commented=False):
    """Return the set of KEY names in a KEY=VALUE environment file.

    With include_commented=True, commented ``# KEY=VALUE`` lines are included
    too, which lets us recognize optional settings without requiring them.
    """
    keys = set()
    try:
        with open(path, "r", encoding="utf-8") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                if line.startswith("#"):
                    if not include_commented:
                        continue
                    line = line.lstrip("#").strip()
                if line.startswith("export "):
                    line = line[len("export "):].lstrip()
                if "=" not in line:
                    continue
                key = line.split("=", 1)[0].strip()
                if _ENV_KEY_PATTERN.match(key):
                    keys.add(key)
    except OSError:
        return set()
    return keys


def check_env_file(env_path=None, example_path=None):
    """Warn when .env is missing variables documented in .env.example.

    Every setting has a built-in default, so a missing key is not fatal. Keys
    that are not documented in .env.example are reported too because they are
    usually typos (for example KAFKA_ALERT_EMAIL_FROM_ADDRESS).
    """
    base_dir = os.path.dirname(os.path.abspath(__file__))
    env_path = env_path or os.path.join(base_dir, ".env")
    example_path = example_path or os.path.join(base_dir, ".env.example")

    if not os.path.isfile(example_path):
        return
    if not os.path.isfile(env_path):
        log_debug("No .env file found; using process environment and defaults",
                  env_file=env_path)
        return

    documented = _read_env_file_keys(example_path)
    recognized = _read_env_file_keys(example_path, include_commented=True)
    configured = _read_env_file_keys(env_path)
    missing = sorted(documented - configured)
    unknown = sorted(configured - recognized)

    if missing:
        log_warning(
            "Environment file is missing variables from .env.example; "
            "built-in defaults will be used",
            env_file=env_path,
            missing=", ".join(missing),
        )
    if unknown:
        log_warning(
            "Environment file has variables not listed in .env.example; "
            "check for typos",
            env_file=env_path,
            unknown=", ".join(unknown),
        )
    if not missing and not unknown:
        log_debug("Environment file check passed", env_file=env_path,
                  variables=len(configured))


def check_required_settings():
    """Warn about empty settings needed by enabled alert channels."""
    if EMAIL_ENABLED:
        if not os.environ.get("KAFKA_ALERT_SMTP_SERVER", "").strip():
            log_warning(
                "Email alerts are enabled but KAFKA_ALERT_SMTP_SERVER is empty"
            )
        if not os.environ.get("KAFKA_ALERT_EMAIL_TO", "").strip():
            log_warning(
                "Email alerts are enabled but KAFKA_ALERT_EMAIL_TO is empty"
            )
        if not os.environ.get("KAFKA_ALERT_EMAIL_FROM", "").strip():
            log_warning(
                "Email alerts are enabled but KAFKA_ALERT_EMAIL_FROM is empty"
            )
    if TEAMS_ENABLED and not os.environ.get(
        "KAFKA_ALERT_TEAMS_WEBHOOK_URL", ""
    ).strip():
        log_warning(
            "Teams alerts are enabled but KAFKA_ALERT_TEAMS_WEBHOOK_URL is empty"
        )


def main(role="all", run_once=False):
    """Run the collector, alerter, or both."""
    role = str(role or "all").strip().lower()
    if role not in ("all", "collector", "alerter"):
        log_warning("Unknown role - using 'all'", requested_role=role)
        role = "all"

    check_env_file()
    check_required_settings()

    clusters = get_kafka_clusters()
    if not clusters:
        log_error("No valid Kafka clusters configured. Check KAFKA_CLUSTERS.")
        raise SystemExit(1)

    log_info("Kafka Multi-Cluster Lag & Broker Health Monitor Starting...")
    log_info("Configuration summary",
             role=role,
             once=run_once,
             clusters=len(clusters),
             lag_threshold=LAG_THRESHOLD,
             collect_interval=COLLECT_INTERVAL,
             alert_interval=ALERT_INTERVAL,
             lag_realert_interval=LAG_REALERT_INTERVAL,
             broker_realert_interval=BROKER_REALERT_INTERVAL,
             timezone=f"{TIMEZONE_NAME} ({TIMEZONE_ABBR})",
             broker_health_enabled=BROKER_HEALTH_ENABLED,
             broker_check_timeout=BROKER_CHECK_TIMEOUT_SECONDS,
             email_enabled=EMAIL_ENABLED,
             teams_enabled=TEAMS_ENABLED,
             event_dir=EVENT_DIR,
             alert_state_file=ALERT_STATE_FILE,
             log_file=LOG_FILE)

    for cluster in clusters:
        security = kafka_security_summary(cluster)
        log_info("Configured cluster", name=cluster['name'],
                 brokers=len(cluster['brokers']), **security)
        if len(cluster["brokers"]) < 3:
            log_warning("Cluster has fewer than 3 brokers configured", cluster=cluster['name'])

    # Configuration sanity warnings (never print the secret itself)
    if TEAMS_ENABLED and "REPLACE_WITH" in TEAMS_WEBHOOK_URL:
        log_warning("Teams webhook URL is still a placeholder")
    elif TEAMS_ENABLED and not TEAMS_WEBHOOK_URL.lower().startswith("https://"):
        log_warning("Teams webhook URL is not HTTPS; the webhook token may be exposed")
    if EMAIL_ENABLED and "REPLACE_WITH" in str(SMTP_PASSWORD):
        log_warning("SMTP password is still the placeholder value")

    if run_once:
        if role in ("all", "collector"):
            collect_all_clusters_once()
        if role in ("all", "alerter"):
            fire_alerts_once()
        return

    stop_event = threading.Event()
    threads = []

    try:
        if role == "collector":
            _collector_loop(stop_event)
        elif role == "alerter":
            _alerter_loop(stop_event)
        else:
            # Prime the spool synchronously, then run both jobs concurrently.
            collect_all_clusters_once()
            threads.append(_start_thread(
                "collector-loop", _collector_loop, stop_event
            ))
            threads.append(_start_thread(
                "alerter-loop", _alerter_loop, stop_event
            ))
            stop_event.wait()
    except KeyboardInterrupt:
        log_info("Monitor stopped by user")
    finally:
        stop_event.set()
        for thread in threads:
            thread.join(timeout=10)


def parse_args(argv=None):
    """Parse CLI options; environment variables provide the defaults."""
    default_role = ALERT_ROLE if ALERT_ROLE in ("all", "collector", "alerter") else "all"
    if default_role != ALERT_ROLE:
        print(f"[CONFIG] Invalid KAFKA_ALERT_ROLE={ALERT_ROLE!r}; using 'all'")
    parser = argparse.ArgumentParser(
        description="Kafka consumer-group lag and broker health monitor"
    )
    parser.add_argument(
        "--role",
        choices=("all", "collector", "alerter"),
        default=default_role,
        help=(
            "all = collector + alerter in one process (default); "
            "collector = fast checks only; alerter = email/Teams firing only"
        ),
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="run one cycle and exit (useful for systemd timers/cron)",
    )
    return parser.parse_args(argv)


def print_config_summary(role):
    """Print the effective configuration before starting."""
    clusters = get_kafka_clusters()
    print("=" * 60)
    print("Kafka Multi-Cluster Lag & Broker Health Monitor Configuration")
    print("=" * 60)
    print(f"Role: {role}")
    print(f"Clusters: {len(clusters)}")
    for cluster in clusters:
        security = kafka_security_summary(cluster)
        print(f"  - {cluster['name']}: {len(cluster['brokers'])} brokers"
              f" | {security.get('security_protocol', 'PLAINTEXT')}"
              + (f" ({security['sasl_mechanism']})" if "sasl_mechanism" in security else ""))
        excluded = cluster.get("excluded_consumer_groups")
        if excluded:
            print(f"      excluded groups: {', '.join(excluded)}")
    print(f"Timezone: {TIMEZONE_NAME} ({TIMEZONE_ABBR})")
    print(f"Lag Threshold: {LAG_THRESHOLD} messages")
    print(f"Collector Interval: {COLLECT_INTERVAL} seconds")
    print(f"Alerter Interval: {ALERT_INTERVAL} seconds")
    print(f"Lag Re-alert Interval: {LAG_REALERT_INTERVAL} seconds (0 = every firing)")
    print(f"Broker Re-alert Interval: {BROKER_REALERT_INTERVAL} seconds (0 = on change only)")
    print(f"Consumer Groups: {'All' if CONSUMER_GROUPS_TO_MONITOR is None else ', '.join(CONSUMER_GROUPS_TO_MONITOR)}")
    print(f"Excluded Consumer Groups: {', '.join(CONSUMER_GROUPS_TO_EXCLUDE) if CONSUMER_GROUPS_TO_EXCLUDE else 'None'}")
    print(f"Broker Health Checks: {'Enabled' if BROKER_HEALTH_ENABLED else 'Disabled'} (timeout {BROKER_CHECK_TIMEOUT_SECONDS}s)")
    print(f"Email: {'Enabled' if EMAIL_ENABLED else 'Disabled'}")
    print(f"Teams: {'Enabled' if TEAMS_ENABLED else 'Disabled'}")
    print(f"Event Directory: {EVENT_DIR}")
    print(f"Alert State File: {ALERT_STATE_FILE}")
    print(f"Log File: {LOG_FILE} (Level: {LOG_LEVEL})")
    print("=" * 60 + "\n")


if __name__ == "__main__":
    cli_args = parse_args()
    print_config_summary(cli_args.role)

    # Validate basic setup before starting
    if not EMAIL_ENABLED and not TEAMS_ENABLED:
        log_warning("No alert channels enabled! Set EMAIL_ENABLED or TEAMS_ENABLED to True.")

    main(role=cli_args.role, run_once=cli_args.once)