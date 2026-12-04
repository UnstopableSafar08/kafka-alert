#!/usr/bin/env python3
"""
Kafka Consumer Group Lag Monitor with Alerting

Monitors one or more Kafka clusters for consumer group lag and broker health
- Calculates actual lag: end_offset - committed_offset per partition
- Checks every cluster independently and sends separate alert cards per cluster
- Alert cards show the cluster name only - broker IPs are never displayed
- Detects lag resolution and sends "lag cleared" notifications
- Monitors broker/cluster health (down, unreachable, timeout, auth, TLS)
- Sends broker recovery notifications when connectivity is restored
- Configurable lag threshold, timeouts and check interval
"""

import time
import smtplib
import ssl
import requests
import json
import os
import re
import html
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from kafka import KafkaAdminClient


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
#   name            : Unique display name shown on every alert card
#   brokers         : Bootstrap broker addresses for health checks and lag queries
#   consumer_groups : Optional per-cluster override. None = use the global list.
#
# List all 3+ brokers per cluster so one failed broker does not make the whole
# cluster unreachable.
KAFKA_CLUSTERS = [
    {
        "name": "prod-primary",
        "brokers": [
            "10.13.134.161:9092",
            "10.13.134.162:9092",
            "10.13.134.163:9092",
        ],
    },
    # Example second cluster - uncomment and update:
    # {
    #     "name": "prod-secondary",
    #     "brokers": [
    #         "10.13.134.171:9092",
    #         "10.13.134.172:9092",
    #         "10.13.134.173:9092",
    #     ],
    #     "consumer_groups": None,
    # },
]

# Consumer groups to monitor (set to None to monitor all groups, or specify list).
# This applies to every cluster unless the cluster defines "consumer_groups".
CONSUMER_GROUPS_TO_MONITOR = None  # Monitor all groups

# Alert threshold: lag per group will trigger alert if >= this value
LAG_THRESHOLD = 1

# Check interval in seconds
CHECK_INTERVAL = 300  # 5 minutes for production

# State files. With multiple clusters, each file stores one entry per cluster.
# Relative paths are fine for local runs; systemd overrides them with absolute
# paths under /var/lib/kafka-alert.
STATE_FILE = os.environ.get("KAFKA_ALERT_STATE_FILE", "kafka_lag_monitor_state.json")

# Broker / cluster health monitoring
BROKER_HEALTH_ENABLED = True
BROKER_HEALTH_STATE_FILE = os.environ.get(
    "KAFKA_ALERT_BROKER_HEALTH_STATE_FILE",
    "kafka_broker_health_state.json"
)
BROKER_CHECK_TIMEOUT_SECONDS = 10       # Per-broker connect/metadata timeout
BROKER_REALERT_INTERVAL = 1800          # Re-alert every 30 min while still unhealthy (0 = only on change)


# =============================================================================
# EMAIL CONFIGURATION
# =============================================================================

EMAIL_ENABLED = _env_flag("KAFKA_ALERT_EMAIL_ENABLED", True)

# All values below can be overridden in /etc/sysconfig/kafka-alert, so the same
# code works for Gmail (testing) and an internal SMTP relay (offline production).
SMTP_SERVER = os.environ.get("KAFKA_ALERT_SMTP_SERVER", "smtp.gmail.com")
SMTP_PORT_PRIMARY = _env_int("KAFKA_ALERT_SMTP_PORT_PRIMARY", 587)
SMTP_PORT_FALLBACK = _env_int("KAFKA_ALERT_SMTP_PORT_FALLBACK", 465)
SMTP_USERNAME = os.environ.get("KAFKA_ALERT_SMTP_USERNAME", "kafka-alerts@example.com")
SMTP_PASSWORD = os.environ.get("KAFKA_ALERT_SMTP_PASSWORD", "REPLACE_WITH_APP_PASSWORD")  # App password
EMAIL_FROM = os.environ.get("KAFKA_ALERT_EMAIL_FROM", SMTP_USERNAME or "kafka-alerts@example.com")
EMAIL_TO = [
    address.strip()
    for address in os.environ.get("KAFKA_ALERT_EMAIL_TO", "ops@example.com").split(",")
    if address.strip()
]
if not EMAIL_TO:
    EMAIL_TO = ["ops@example.com"]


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
TEAMS_WEBHOOK_URL = os.environ.get(
    "KAFKA_ALERT_TEAMS_WEBHOOK_URL",
    "https://REPLACE_WITH_YOUR_TEAMS_WEBHOOK_URL"
)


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


def get_kafka_clusters():
    """Return validated cluster definitions from KAFKA_CLUSTERS."""
    clusters = []
    seen_names = set()

    for index, entry in enumerate(KAFKA_CLUSTERS, start=1):
        if not isinstance(entry, dict):
            print(f"[CONFIG] Ignoring cluster #{index}: expected a dict with 'name' and 'brokers'")
            continue

        name = str(entry.get("name") or f"cluster-{index}").strip()
        brokers = entry.get("brokers") or []
        if not isinstance(brokers, (list, tuple)):
            print(f"[CONFIG] Ignoring cluster '{name}': 'brokers' must be a list")
            continue

        brokers = [str(broker).strip() for broker in brokers if str(broker).strip()]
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

        seen_names.add(name)
        clusters.append({
            "name": name,
            "brokers": brokers,
            "consumer_groups": consumer_groups,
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
    """Write JSON state atomically so a crash cannot leave a partial file."""
    try:
        directory = os.path.dirname(os.path.abspath(path))
        if directory:
            os.makedirs(directory, exist_ok=True)

        tmp_path = f"{path}.tmp"
        with open(tmp_path, "w") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp_path, path)
    except Exception as e:
        print(f"[STATE] Failed to save {path}: {e}")


def _first_cluster_name():
    """Return the first configured cluster name (used for legacy state migration)."""
    clusters = get_kafka_clusters()
    return clusters[0]["name"] if clusters else None


def _is_flat_lag_state(data):
    """Detect the old single-cluster format: {group_id: lag}."""
    return bool(data) and all(isinstance(value, (int, float)) for value in data.values())


def _is_flat_health_state(data):
    """Detect the old single-cluster format: {"status": "...", ...}."""
    return isinstance(data.get("status"), str)


def load_previous_state(cluster_name):
    """Load previous lag state for one cluster."""
    data = _read_json_state(STATE_FILE)
    if not data:
        return {}

    cluster_state = data.get(cluster_name)
    if isinstance(cluster_state, dict):
        return cluster_state

    # Backward compatibility: migrate the old flat single-cluster file in memory.
    if cluster_name == _first_cluster_name() and _is_flat_lag_state(data):
        return data

    return {}


def save_state(cluster_name, cluster_state):
    """Save lag state for one cluster without overwriting other clusters."""
    data = _read_json_state(STATE_FILE)

    if _is_flat_lag_state(data):
        first_cluster = _first_cluster_name()
        data = {first_cluster: data} if first_cluster else {}

    data[cluster_name] = cluster_state
    _write_json_state(STATE_FILE, data)


def load_broker_health_state(cluster_name):
    """Load previous broker health state for one cluster."""
    data = _read_json_state(BROKER_HEALTH_STATE_FILE)
    if not data:
        return {}

    cluster_state = data.get(cluster_name)
    if isinstance(cluster_state, dict):
        return cluster_state

    # Backward compatibility: migrate the old flat single-cluster file in memory.
    if cluster_name == _first_cluster_name() and _is_flat_health_state(data):
        return data

    return {}


def save_broker_health_state(cluster_name, cluster_state):
    """Save broker health state for one cluster without overwriting other clusters."""
    data = _read_json_state(BROKER_HEALTH_STATE_FILE)

    if _is_flat_health_state(data):
        first_cluster = _first_cluster_name()
        data = {first_cluster: data} if first_cluster else {}

    data[cluster_name] = cluster_state
    _write_json_state(BROKER_HEALTH_STATE_FILE, data)


def _deliver_email(subject, html_body, text_body):
    """Send an email through SMTP with primary port and SSL fallback."""
    # Try primary port first, then fallback (dedupe when both are the same)
    ports_to_try = list(dict.fromkeys([SMTP_PORT_PRIMARY, SMTP_PORT_FALLBACK]))

    for port in ports_to_try:
        try:
            msg = MIMEMultipart("alternative")
            msg["From"] = EMAIL_FROM
            msg["To"] = ", ".join(EMAIL_TO)
            msg["Subject"] = subject

            msg.attach(MIMEText(text_body, "plain"))
            msg.attach(MIMEText(html_body, "html"))

            if port == 465:
                context = ssl.create_default_context()
                server = smtplib.SMTP_SSL(SMTP_SERVER, port, context=context)
            else:
                server = smtplib.SMTP(SMTP_SERVER, port)
                server.ehlo()
                if server.has_extn("STARTTLS"):
                    try:
                        server.starttls()
                        server.ehlo()
                    except smtplib.SMTPException:
                        pass

            if SMTP_USERNAME and SMTP_PASSWORD:
                server.login(SMTP_USERNAME, SMTP_PASSWORD)

            text = msg.as_string()
            server.sendmail(EMAIL_FROM, EMAIL_TO, text)
            server.quit()

            print(f"[EMAIL] Alert sent via port {port}: {subject}")
            return True

        except Exception as e:
            print(f"[EMAIL] Port {port} failed: {e}")
            if port == ports_to_try[-1]:
                print(f"[EMAIL] All ports failed for: {subject}")

    return False


def _deliver_teams(subject, payload):
    """Post an Adaptive Card payload to the Teams webhook."""
    try:
        response = requests.post(
            TEAMS_WEBHOOK_URL,
            json=payload,
            headers={"Content-Type": "application/json"}
        )

        if response.status_code in (200, 202):
            print(f"[TEAMS] Alert sent: {subject}")
            return True

        print(f"[TEAMS] Failed to send alert: {response.status_code} - {response.text}")
        return False

    except Exception as e:
        print(f"[TEAMS] Exception sending alert: {e}")
        return False


# =============================================================================
# EMAIL ALERT - Dark Enterprise HTML Report
# =============================================================================

def send_email_alert(subject, alert_groups, resolved_groups, timestamp, total_groups=None,
                     cluster_name=None, broker_count=None):
    """Send email alert via SMTP with a dark, enterprise-grade HTML report."""
    if not EMAIL_ENABLED:
        return

    all_groups = alert_groups + resolved_groups

    if not all_groups:
        return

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
    for i, g in enumerate(alert_groups):
        lag_value = g['lag']
        lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
        group_display = truncate_group_name(g['group_id'])
        row_bg = "#111827" if i % 2 == 0 else "#0f172a"
        alert_rows += f"""
                                <tr style="background-color: {row_bg};">
                                    <td width="60%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 60%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">{group_display}</td>
                                    <td width="40%" style="color: {lag_color(lag_value)}; font-family: {mono}; font-size: 13px; padding: 12px 16px; border-bottom: 1px solid #1f2937; font-weight: 700; width: 40%; text-align: right;">{lag_display}</td>
                                </tr>"""

    # Build HTML table rows for resolved groups
    resolved_rows = ""
    for i, g in enumerate(resolved_groups):
        lag_value = g['lag']
        lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
        group_display = truncate_group_name(g['group_id'])
        row_bg = "#111827" if i % 2 == 0 else "#0f172a"
        resolved_rows += f"""
                                <tr style="background-color: {row_bg};">
                                    <td width="60%" style="color: #e2e8f0; font-family: {mono}; font-size: 12px; padding: 12px 16px; border-bottom: 1px solid #1f2937; width: 60%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap;">{group_display}</td>
                                    <td width="40%" style="color: #4ade80; font-family: {mono}; font-size: 13px; padding: 12px 16px; border-bottom: 1px solid #1f2937; font-weight: 700; width: 40%; text-align: right;">{lag_display} <span style="color: #86efac; font-weight: 400;">(cleared)</span></td>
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
                                        <div style="color: #94a3b8; font-size: 12px; margin-top: 10px;">Cluster: {cluster_display_html} &nbsp;&middot;&nbsp; {timestamp} &nbsp;&middot;&nbsp; Threshold &ge; {LAG_THRESHOLD} &nbsp;&middot;&nbsp; {broker_count} brokers monitored</div>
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
        for g in alert_groups:
            lag_value = g['lag']
            group_display = truncate_group_name(g['group_id'])
            lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
            text_lines.append(f"{group_display:<32}{lag_display:>12}")
        text_lines.append("")

    if resolved_groups:
        text_lines.append("LAG CLEARED (RESOLVED)")
        text_lines.append("-" * 64)
        text_lines.append(f"{'CONSUMER GROUP':<32}{'LAG':>12}")
        for g in resolved_groups:
            lag_value = g['lag']
            group_display = truncate_group_name(g['group_id'])
            lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
            text_lines.append(f"{group_display:<32}{lag_display:>12} (cleared)")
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

    _deliver_email(subject, html_body, text_body)


# =============================================================================
# TEAMS ALERT - Adaptive Card Design with Row Banding
# =============================================================================

def send_teams_alert(subject, alert_groups, resolved_groups, timestamp, total_groups=None,
                     cluster_name=None, broker_count=None):
    """Send Microsoft Teams alert via webhook with an enterprise Adaptive Card."""
    if not TEAMS_ENABLED:
        return

    all_groups = alert_groups + resolved_groups

    if not all_groups:
        return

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

            for i, g in enumerate(alert_groups):
                lag_value = g['lag']
                lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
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

            for i, g in enumerate(resolved_groups):
                lag_value = g['lag']
                lag_display = f"{lag_value}" if isinstance(lag_value, (int, float)) else str(lag_value)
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
        body.append({
            "type": "Container",
            "spacing": "Medium",
            "separator": True,
            "items": [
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

        _deliver_teams(subject, payload)

    except Exception as e:
        print(f"[TEAMS] Exception building alert: {e}")


def send_report(alert_groups, resolved_groups, total_groups=None, cluster_name=None, broker_count=None):
    """Send one cluster's report through email and Teams."""
    timestamp = time.strftime('%Y-%m-%d %H:%M:%S')
    cluster_tag = f" [{cluster_name}]" if cluster_name else ""

    if alert_groups:
        subject = f"Kafka Lag Alert{cluster_tag}: {len(alert_groups)} group(s) with lag"
    elif resolved_groups:
        subject = f"Kafka Lag Resolved{cluster_tag}: {len(resolved_groups)} group(s) cleared"
    else:
        subject = f"Kafka Lag Report{cluster_tag}: All groups normal"

    send_email_alert(
        subject, alert_groups, resolved_groups, timestamp, total_groups,
        cluster_name=cluster_name, broker_count=broker_count
    )
    send_teams_alert(
        subject, alert_groups, resolved_groups, timestamp, total_groups,
        cluster_name=cluster_name, broker_count=broker_count
    )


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


def _check_single_broker(broker, timeout_seconds):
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
        }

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


def check_broker_health(cluster_name, brokers):
    """Check every broker in one cluster and return an aggregate health snapshot."""
    started = time.time()
    results = []

    try:
        with ThreadPoolExecutor(max_workers=max(1, len(brokers))) as executor:
            futures = {
                executor.submit(_check_single_broker, broker, BROKER_CHECK_TIMEOUT_SECONDS): broker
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
        print(f"[HEALTH][{cluster_name}] Broker check timed out: {e}")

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

    return {
        "cluster_name": cluster_name,
        "timestamp": time.strftime('%Y-%m-%d %H:%M:%S'),
        "status": status,
        "brokers": ordered_results,
        "total_count": total_count,
        "healthy_count": healthy_count,
        "unhealthy_count": unhealthy_count,
        "duration_ms": int((time.time() - started) * 1000),
    }


def send_broker_health_email(subject, health, event_type, timestamp):
    """Send a dark, enterprise-grade broker health email."""
    if not EMAIL_ENABLED:
        return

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

    _deliver_email(subject, html_body, "\n".join(text_lines))


def send_broker_health_teams(subject, health, event_type, timestamp):
    """Send an enterprise Adaptive Card for broker health."""
    if not TEAMS_ENABLED:
        return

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

        footer = {
            "type": "Container",
            "spacing": "Medium",
            "separator": True,
            "items": [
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

        _deliver_teams(subject, payload)

    except Exception as e:
        print(f"[TEAMS] Exception building broker health alert: {e}")


def handle_broker_health(health):
    """Alert on one cluster's health transitions and periodic re-alerts."""
    cluster_name = health.get("cluster_name", "unknown")
    status = health["status"]
    now = time.time()
    timestamp = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(now))

    print(f"[HEALTH][{cluster_name}] Cluster status: {status.upper()} ({health['healthy_count']}/{health['total_count']} brokers reachable)")
    for b in health["brokers"]:
        if b["healthy"]:
            print(f"   - {b['broker']}: UP ({b['latency_ms']} ms)")
        else:
            print(f"   - {b['broker']}: DOWN ({b['error']})")

    previous = load_broker_health_state(cluster_name)
    previous_status = previous.get("status")
    previous_unhealthy = set(previous.get("unhealthy_brokers", []))
    current_unhealthy = {b["broker"] for b in health["brokers"] if not b["healthy"]}
    last_alert_at = previous.get("last_alert_at", 0)

    event_type = None
    if status == "healthy":
        if previous_status in ("degraded", "down") or previous_unhealthy:
            event_type = "recovery"
    else:
        if previous_status in (None, "healthy"):
            event_type = "alert"
        elif previous_status != status:
            event_type = "alert"
        elif current_unhealthy != previous_unhealthy:
            event_type = "alert"
        elif BROKER_REALERT_INTERVAL > 0 and (now - last_alert_at) >= BROKER_REALERT_INTERVAL:
            event_type = "alert"

    if event_type:
        if event_type == "recovery":
            subject = f"Kafka Broker Health Recovered [{cluster_name}]: {health['healthy_count']}/{health['total_count']} brokers reachable"
        elif status == "down":
            subject = f"Kafka Cluster DOWN [{cluster_name}]: all {health['total_count']} brokers unreachable"
        else:
            subject = f"Kafka Broker Alert [{cluster_name}]: {health['unhealthy_count']} of {health['total_count']} brokers unreachable"

        print(f"[HEALTH][{cluster_name}] Sending {event_type} alert: {subject}")
        send_broker_health_email(subject, health, event_type, timestamp)
        send_broker_health_teams(subject, health, event_type, timestamp)
        last_alert_at = now
    elif status != "healthy":
        print(f"[HEALTH][{cluster_name}] No alert sent - waiting for state change or re-alert interval")

    save_broker_health_state(cluster_name, {
        "status": status,
        "unhealthy_brokers": sorted(current_unhealthy),
        "last_alert_at": last_alert_at,
        "last_check_at": now,
        "last_check_timestamp": timestamp,
    })


# =============================================================================
# KAFKA CONSUMER GROUP LAG MONITORING
# =============================================================================

def get_consumer_group_lag(brokers, cluster_name=None, consumer_groups=None):
    """Get consumer group lag for one cluster.

    Calculates actual lag: end_offset - committed_offset per partition.
    Returns dict mapping group_id -> total_lag.
    """
    lag_data = {}
    cluster_label = f"[{cluster_name}] " if cluster_name else ""
    groups_to_monitor = consumer_groups if consumer_groups is not None else CONSUMER_GROUPS_TO_MONITOR

    try:
        # Create admin client
        admin_client = KafkaAdminClient(
            bootstrap_servers=brokers,
            client_id="kafka-lag-monitor"
        )

        # List all consumer groups
        groups = admin_client.list_groups()

        # Filter groups if specified
        if groups_to_monitor:
            groups = [g for g in groups if g.get('group_id') in groups_to_monitor]

        if not groups:
            print(f"[KAFKA] {cluster_label}No consumer groups found on cluster")
            admin_client.close()
            return lag_data

        # Process each group
        for group in groups:
            group_name = group.get('group_id', 'unknown')
            total_lag = 0

            try:
                # Get committed offsets for this group
                offsets_result = admin_client.list_group_offsets({group_name: None})

                if not offsets_result or group_name not in offsets_result:
                    continue

                group_offsets = offsets_result[group_name]

                if not group_offsets:
                    continue

                # group_offsets is a dict mapping TopicPartition -> OffsetAndMetadata
                topic_partitions = list(group_offsets.keys())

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
                print(f"[KAFKA] {cluster_label}Error getting offsets for group {group_name}: {e}")
                continue

            lag_data[group_name] = total_lag

        admin_client.close()

    except Exception as e:
        print(f"[KAFKA] {cluster_label}Error getting consumer group lag: {e}")

    return lag_data


def check_cluster_and_alert(cluster):
    """Check one cluster's broker health and lag, sending cluster-specific alerts."""
    cluster_name = cluster["name"]
    brokers = cluster["brokers"]
    consumer_groups = cluster.get("consumer_groups")

    print(f"\n{'-'*60}")
    print(f"Cluster: {cluster_name} ({len(brokers)} brokers)")
    print(f"{'-'*60}")

    # Check broker/cluster health first
    if BROKER_HEALTH_ENABLED:
        health = check_broker_health(cluster_name, brokers)
        handle_broker_health(health)

        if health["status"] == "down":
            print(f"[KAFKA][{cluster_name}] Cluster is unreachable - skipping consumer group lag check")
            return

    # Get current consumer group lag data
    current_lag = get_consumer_group_lag(
        brokers,
        cluster_name=cluster_name,
        consumer_groups=consumer_groups
    )

    if not current_lag:
        print(f"[OK][{cluster_name}] No consumer groups found or no lag detected")
        return

    print(f"[INFO][{cluster_name}] Found {len(current_lag)} consumer group(s) checked")

    # Load previous state for this cluster only
    previous_state = load_previous_state(cluster_name)

    # Determine alert groups (current lag >= threshold)
    alert_groups = []
    for group_id, lag in current_lag.items():
        if lag >= LAG_THRESHOLD:
            alert_groups.append({
                'group_id': group_id,
                'lag': lag,
            })

    # Determine resolved groups (were in alert state before, now below threshold)
    previous_alert_groups = {
        group_id: lag for group_id, lag in previous_state.items() if lag >= LAG_THRESHOLD
    }
    resolved_groups = []
    for group_id, lag in previous_alert_groups.items():
        if group_id not in current_lag or current_lag[group_id] < LAG_THRESHOLD:
            resolved_groups.append({
                'group_id': group_id,
                'lag': previous_alert_groups[group_id],
            })

    if alert_groups:
        print(f"[ALERT][{cluster_name}] {len(alert_groups)} group(s) exceed lag threshold of {LAG_THRESHOLD}")
        for g in alert_groups:
            print(f"   - {g['group_id']}: lag {g['lag']} messages")
    else:
        print(f"[OK][{cluster_name}] All consumer group lags are below threshold ({LAG_THRESHOLD})")

    if resolved_groups:
        print(f"[RESOLVED][{cluster_name}] {len(resolved_groups)} group(s) lag cleared")
        for g in resolved_groups:
            print(f"   - {g['group_id']}: lag cleared (was {g['lag']} messages)")

    # Send this cluster's report as its own email + Teams cards
    if alert_groups or resolved_groups:
        send_report(
            alert_groups,
            resolved_groups,
            total_groups=len(current_lag),
            cluster_name=cluster_name,
            broker_count=len(brokers)
        )
    else:
        print(f"[OK][{cluster_name}] No action required - all groups normal or no state change")

    # Save current state for this cluster only
    save_state(cluster_name, current_lag)


def check_lag_and_alert():
    """Check every configured Kafka cluster; each cluster alerts independently."""
    clusters = get_kafka_clusters()

    print(f"\n{'='*60}")
    print(f"Checking {len(clusters)} Kafka cluster(s) at {time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"{'='*60}")

    if not clusters:
        print("[ERROR] No Kafka clusters configured. Add entries to KAFKA_CLUSTERS.")
        return

    for cluster in clusters:
        try:
            check_cluster_and_alert(cluster)
        except Exception as e:
            print(f"[ERROR][{cluster['name']}] Unhandled error during check: {e}")


# =============================================================================
# MAIN LOOP
# =============================================================================

def main():
    """Main monitoring loop."""
    clusters = get_kafka_clusters()
    if not clusters:
        print("[ERROR] No valid Kafka clusters configured. Check KAFKA_CLUSTERS.")
        raise SystemExit(1)

    print("Kafka Multi-Cluster Lag & Broker Health Monitor Starting...")
    print(f"Kafka Clusters: {len(clusters)}")
    for cluster in clusters:
        print(f"  - {cluster['name']}: {len(cluster['brokers'])} brokers")
        if len(cluster["brokers"]) < 3:
            print(f"    [WARN] Cluster '{cluster['name']}' has fewer than 3 brokers configured")
    print(f"Alert Threshold: >= {LAG_THRESHOLD} messages")
    print(f"Check Interval: {CHECK_INTERVAL} seconds")
    print(f"Broker Health Checks: {'Enabled' if BROKER_HEALTH_ENABLED else 'Disabled'} (timeout {BROKER_CHECK_TIMEOUT_SECONDS}s)")
    print(f"Email Alerts: {'Enabled' if EMAIL_ENABLED else 'Disabled'}")
    print(f"Teams Alerts: {'Enabled' if TEAMS_ENABLED else 'Disabled'}")
    print(f"State File: {STATE_FILE}")
    print(f"Broker Health State File: {BROKER_HEALTH_STATE_FILE}")
    print()

    try:
        while True:
            check_lag_and_alert()
            time.sleep(CHECK_INTERVAL)
    except KeyboardInterrupt:
        print("\nMonitor stopped by user")


if __name__ == "__main__":
    # Show configuration summary
    print("=" * 60)
    print("Kafka Multi-Cluster Lag & Broker Health Monitor Configuration")
    print("=" * 60)
    clusters = get_kafka_clusters()
    print(f"Clusters: {len(clusters)}")
    for cluster in clusters:
        print(f"  - {cluster['name']}: {len(cluster['brokers'])} brokers")
    print(f"Lag Threshold: {LAG_THRESHOLD} messages")
    print(f"Check Interval: {CHECK_INTERVAL} seconds")
    print(f"Consumer Groups: {'All' if CONSUMER_GROUPS_TO_MONITOR is None else ', '.join(CONSUMER_GROUPS_TO_MONITOR)}")
    print(f"Broker Health Checks: {'Enabled' if BROKER_HEALTH_ENABLED else 'Disabled'} (timeout {BROKER_CHECK_TIMEOUT_SECONDS}s)")
    print(f"Email: {'Enabled' if EMAIL_ENABLED else 'Disabled'}")
    print(f"Teams: {'Enabled' if TEAMS_ENABLED else 'Disabled'}")
    print(f"State File: {STATE_FILE}")
    print(f"Broker Health State File: {BROKER_HEALTH_STATE_FILE}")
    print("=" * 60 + "\n")

    # Validate basic setup before starting
    if not EMAIL_ENABLED and not TEAMS_ENABLED:
        print("[WARN] No alert channels enabled! Set EMAIL_ENABLED or TEAMS_ENABLED to True.")

    main()