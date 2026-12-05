# Kafka Multi-Cluster Lag & Broker Health Monitor

A Python service that monitors one or more Kafka clusters for consumer group lag and broker health, then sends enterprise-grade email and Microsoft Teams alerts.

## Features

- Monitors multiple Kafka clusters independently
- Sends **separate alert cards per cluster** (email + Teams)
- Alert cards show only the **cluster name** — broker IPs are never displayed
- Detects broker down / unreachable / connection timeout / DNS / auth / TLS failures
- Independent broker-health loop (default **60s**) detects recovery quickly while lag scans stay at 5 minutes
- Skips lag checks for a cluster that is completely down, while continuing other clusters
- Detects lag resolution and sends "lag cleared" notifications
- Per-cluster state files so clusters cannot overwrite each other
- Automatic migration from the old single-cluster state format
- Dark, enterprise email card with collapsible Recommended Actions
- Teams Adaptive Card with 60/40 cluster status layout
- **12-hour AM/PM timestamps** on every alert card and log entry
- Timestamps fixed to **Asia/Kathmandu (NPT, UTC+05:45)** so alert times are correct regardless of server timezone
- Alert cards show **Next check at** and **Next alert fire at** in `hh:mm AM/PM`
- **Structured log file** with timestamp, broker health, cluster status, topics, consumer groups and lag
- **Kafka TLS/mTLS and SASL authentication** (`SSL`, `SASL_PLAINTEXT`, `SASL_SSL`, PLAIN/SCRAM)
- **Fully offline dependency bundle** in `assets/wheels/` (no CDN, CSS, JS, or web-font assets)
- SMTP relay, recipients, and Teams settings overridable via environment variables

## App directory structure

```
kafka-lag-monitor/
├── kafka_lag_monitor.py   # Main application
├── kafka-lag-monitor-state.json  # Lag state (migrated automatically)
├── kafka-broker-health-state.json  # Broker health state (migrated automatically)
├── assets/
│   ├── wheels/            # Pinned Python wheels (offline bundle)
│   ├── requirements.txt   # Exact dependency versions
│   ├── install-offline.sh # Installer with no network access
│   ├── README.md          # Offline bundle details
│   └── SHA256SUMS         # Checksums for transfer verification
├── kafka-alert.service    # EL9 systemd unit file
├── README.md              # This file
├── start.sh               # Manual start / restart script
└── stop.sh                # Manual stop script
```

## Prerequisites

- Python 3.9+ (EL9's default `python3` is 3.9)
- For an offline server: use the bundled wheels in `assets/wheels/` — no internet needed
- For local development with internet: `pip install -r assets/requirements.txt`

## Multi-Cluster Configuration

Edit `kafka_lag_monitor.py` and add one entry per cluster:

```python
KAFKA_CLUSTERS = [
    {
        "name": "prod-primary",
        "brokers": [
            "192.168.1.11:9092",
            "192.168.1.12:9092",
            "192.168.1.13:9092",
        ],
    },
    {
        "name": "prod-secondary",
        "brokers": [
            "192.168.2.11:9092",
            "192.168.2.12:9092",
            "192.168.2.13:9092",
        ],
        # Optional: override the global consumer group list for this cluster.
        # "consumer_groups": ["orders-consumer", "payments-consumer"],
    },
]
```

Rules:

- `name` must be unique — it is the only cluster identifier shown on alert cards.
- `brokers` should list all 3+ brokers so one failed broker does not make the cluster unreachable.
- `consumer_groups` is optional. `None` (or omitting it) uses `CONSUMER_GROUPS_TO_MONITOR`.
- Each cluster is checked independently. A DOWN cluster skips its lag check; other clusters continue.
- Every alerting cluster produces its own email and Teams card. Cards are never combined.

Clusters can also be supplied entirely through the environment. This keeps
credentials out of the source file and works well with a secret store:

```bash
KAFKA_CLUSTERS_JSON='[
  {
    "name": "prod-secure",
    "brokers": ["b1.internal:9093", "b2.internal:9093", "b3.internal:9093"],
    "security_protocol": "SASL_SSL",
    "sasl_mechanism": "SCRAM-SHA-512",
    "sasl_username": "kafka-alert",
    "sasl_password": "REPLACE_ME",
    "ssl_cafile": "/etc/kafka/ca.pem"
  }
]'
```

## Kafka TLS / SASL Authentication

The default remains plaintext with no authentication (`PLAINTEXT`), so existing
clusters work unchanged. TLS, mTLS and SASL can be enabled globally through
environment variables or per cluster in `KAFKA_CLUSTERS` / `KAFKA_CLUSTERS_JSON`.

| Variable | Default | Purpose |
|----------|---------|---------|
| `KAFKA_ALERT_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `KAFKA_ALERT_SASL_MECHANISM` | `PLAIN` | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `KAFKA_ALERT_SASL_USERNAME` | empty | SASL username |
| `KAFKA_ALERT_SASL_PASSWORD` | empty | SASL password |
| `KAFKA_ALERT_SSL_CAFILE` | empty | CA bundle that signed the broker certificates |
| `KAFKA_ALERT_SSL_CERTFILE` | empty | Client certificate for mTLS |
| `KAFKA_ALERT_SSL_KEYFILE` | empty | Client private key for mTLS |
| `KAFKA_ALERT_SSL_KEY_PASSWORD` | empty | Client key password (if encrypted) |
| `KAFKA_ALERT_SSL_CHECK_HOSTNAME` | `true` | Verify broker hostnames against certificates |
| `KAFKA_ALERT_REQUEST_TIMEOUT_MS` | `10000` | Kafka admin client request timeout |

Per-cluster overrides use the same names inside the cluster dict:

```python
{
    "name": "prod-secure",
    "brokers": ["b1.internal:9093", "b2.internal:9093", "b3.internal:9093"],
    "security_protocol": "SASL_SSL",
    "sasl_mechanism": "SCRAM-SHA-512",
    "sasl_username": "kafka-alert",
    "sasl_password": "REPLACE_ME",
    "ssl_cafile": "/etc/kafka/ca.pem",
    "ssl_check_hostname": True,
}
```

Credentials are never written to alert cards or log lines; configured secrets
are automatically redacted as `***`.

## Timezone

All alert cards, broker-health emails and structured log entries use
**Asia/Kathmandu (NPT, UTC+05:45)** by default, shown in 12-hour AM/PM format:

```
Timestamp : 2026-12-05 01:07:20 PM NPT
Next Check: 01:12 PM NPT
Next alert fire at: 01:12 PM NPT
```

Override with `KAFKA_ALERT_TIMEZONE` (any IANA name, e.g. `UTC` or
`America/New_York`). The conversion happens in code, so the server's own
timezone does not matter.

## Alerting Configuration

```python
LAG_THRESHOLD = 1
CHECK_INTERVAL = 300

BROKER_HEALTH_ENABLED = True
BROKER_CHECK_TIMEOUT_SECONDS = 10
BROKER_REALERT_INTERVAL = 1800   # 0 = only alert on state change
```

Broker health and consumer-group lag run on **two independent loops**:

| Loop | Interval | Configurable by |
|------|----------|-----------------|
| Broker health | 60 seconds | `KAFKA_ALERT_BROKER_CHECK_INTERVAL` (minimum 5s) |
| Consumer-group lag | 300 seconds | `CHECK_INTERVAL` in `kafka_lag_monitor.py` |

This means a broker that is down at `01:05` and recovers at `01:07` is detected
at the next health check (`01:08` with the default 60s interval), and the
recovery alert is sent then — not at the next lag scan (`01:10`).

Broker health alerts are sent when:

1. A cluster first becomes degraded or down
2. The cluster status changes (healthy → degraded → down)
3. The set of unhealthy brokers changes
4. The re-alert interval elapses while still unhealthy
5. The cluster recovers (one recovery notification)

## Lag Alert Behavior

Lag checks run every `CHECK_INTERVAL` (300s) and compare the current lag with
the state saved from the previous check:

| Scenario at the next lag check | Result |
|-------------------------------|--------|
| Group is still at or above `LAG_THRESHOLD` | Included in a new lag alert. Persistent lag alerts on every lag cycle; there is no lag re-alert suppression. |
| Group recovers between checks | Listed under **Lag Cleared (Resolved)**; one resolved email/Teams card is sent. |
| Group's lag value is unchanged | Still alerts; the lag value itself is not used for de-duplication. |
| Multiple groups are over threshold | All groups appear in the same per-cluster card (capped by `KAFKA_ALERT_MAX_GROUPS_IN_CARD`; the rest are summarized and fully logged). |
| Group newly crosses the threshold | Appears in the next lag alert. |

Timing example:

- `01:05` lag check: `orders-consumer` is over threshold → alert sent; the
  card footer shows **Next check at 01:10**.
- `01:08`: the consumer catches up.
- `01:10` lag check: the group is below threshold → **Lag Cleared**
  notification is sent.

Broker-health alerts suppress repeats until `BROKER_REALERT_INTERVAL` elapses;
lag alerts currently repeat on every lag check. Set a longer `CHECK_INTERVAL`
in `kafka_lag_monitor.py` if persistent lag alerts are too noisy.

## Email Configuration

Gmail is active by default for testing. Every SMTP setting can be overridden
with an environment variable, so the same code works with an internal relay on
an offline production server:

| Variable | Default | Purpose |
|----------|---------|---------|
| `KAFKA_ALERT_EMAIL_ENABLED` | `true` | Enable/disable email alerts |
| `KAFKA_ALERT_SMTP_SERVER` | `smtp.gmail.com` | SMTP host or internal relay |
| `KAFKA_ALERT_SMTP_PORT_PRIMARY` | `587` | First port attempted |
| `KAFKA_ALERT_SMTP_PORT_FALLBACK` | `465` | Second port attempted |
| `KAFKA_ALERT_SMTP_USERNAME` | Gmail test account | SMTP AUTH user; empty skips login |
| `KAFKA_ALERT_SMTP_PASSWORD` | Gmail test app password | SMTP AUTH password |
| `KAFKA_ALERT_EMAIL_FROM` | SMTP username | Sender address |
| `KAFKA_ALERT_EMAIL_TO` | `alerts@example.com` | Comma-separated recipients; change for your organization |
| `KAFKA_ALERT_SMTP_VERIFY_TLS` | `true` | Verify the SMTP server certificate |
| `KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH` | `false` | Allow AUTH on a plaintext connection (not recommended) |
| `KAFKA_ALERT_SMTP_TIMEOUT` | `30` | SMTP connect/read timeout in seconds |

Example internal relay (no internet, no SMTP AUTH):

```bash
KAFKA_ALERT_SMTP_SERVER="mail.internal.example.com"
KAFKA_ALERT_SMTP_PORT_PRIMARY="25"
KAFKA_ALERT_SMTP_PORT_FALLBACK="25"
KAFKA_ALERT_SMTP_USERNAME=""
KAFKA_ALERT_SMTP_PASSWORD=""
KAFKA_ALERT_EMAIL_FROM="kafka-alerts@example.com"
KAFKA_ALERT_EMAIL_TO="ops@example.com"
```

STARTTLS is used automatically when the relay advertises it, and server
certificates are verified by default. SMTP AUTH credentials are never sent over
an unencrypted connection unless `KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH="true"`
is explicitly set. For Microsoft 365, use `smtp.office365.com` on port `587`
with STARTTLS + SMTP AUTH, or port `25` without authentication if an internal
anonymous connector is available.

## Teams Configuration

| Variable | Default | Purpose |
|----------|---------|---------|
| `KAFKA_ALERT_TEAMS_ENABLED` | `true` | Enable/disable Teams alerts |
| `KAFKA_ALERT_TEAMS_WEBHOOK_URL` | Power Automate URL | Teams webhook |
| `KAFKA_ALERT_TEAMS_TIMEOUT` | `15` | Webhook request timeout in seconds |

The Teams webhook requires outbound HTTPS to Microsoft. On a fully air-gapped
server, set `KAFKA_ALERT_TEAMS_ENABLED="false"` and rely on email.

## State Files

State files are written relative to the working directory:

| File | Purpose |
|------|---------|
| `kafka_lag_monitor_state.json` | Per-cluster consumer group lag state |
| `kafka_broker_health_state.json` | Per-cluster broker health / alert state |

Both files are keyed by cluster name. Existing single-cluster state files are migrated automatically on the first write.

## Structured Logging

All significant events are written to a log file with a 12-hour AM/PM timestamp:

```
[2026-12-05 12:55:26 PM NPT] [INFO] Broker health check completed | cluster=prod-primary status=HEALTHY healthy=3/3 duration_ms=42
[2026-12-05 12:55:26 PM NPT] [INFO] Consumer group lag checked | cluster=prod-primary group=orders-consumer topics=orders.events,orders.audit lag=0 threshold=1 alerting=NO
[2026-12-05 12:55:26 PM NPT] [WARNING] Broker unreachable | cluster=prod-primary broker=10.13.134.162:9092 error=Timeout
[2026-12-05 12:55:26 PM NPT] [INFO] Alert sent | cluster=prod-primary type=LAG_ALERT groups=1 channel=EMAIL
```

| Variable | Default | Purpose |
|----------|---------|---------|
| `KAFKA_ALERT_LOG_FILE` | `kafka_lag_monitor.log` | Path of the structured log file |
| `KAFKA_ALERT_LOG_LEVEL` | `INFO` | Minimum level: `DEBUG`, `INFO`, `WARNING` or `ERROR` |
| `KAFKA_ALERT_MAX_GROUPS_IN_CARD` | `30` | Groups listed per alert card (1–100); all groups still go to the log |

Logged events include startup configuration, broker health per cluster, per-broker
reachability and latency, consumer group lag with consumed topics, alerts sent
per channel, lag resolution, and delivery errors.

## Running the Monitor

```bash
# Optional: load local overrides first (the script reads process environment)
set -a; source .env; set +a
python3 kafka_lag_monitor.py
```

The script prints a configuration summary, runs an initial broker-health pass,
then starts the health loop and the lag loop. A cluster marked DOWN by the
health loop is skipped by the lag loop until it recovers.

## Offline / Air-Gapped Deployment

The application loads **no external CSS, JavaScript, fonts, images, or CDN
assets**. The email uses inline styles only, and the Teams card is a JSON
payload rendered by Teams. The only runtime downloads were Python packages,
which are bundled in `assets/wheels/`.

`assets/` contains:

| Path | Purpose |
|------|---------|
| `wheels/` | Pinned wheels for EL9 Python 3.9, x86_64 + aarch64 |
| `requirements.txt` | Exact dependency versions |
| `install-offline.sh` | Installs the app, venv, dependencies, and service with no network |
| `README.md` | Offline bundle details and verification steps |
| `SHA256SUMS` | Transfer checksums |

Build a transfer bundle on the connected machine:

```bash
tar czf kafka-alert-offline.tar.gz \
  kafka_lag_monitor.py kafka-alert.service README.md assets/
scp kafka-alert-offline.tar.gz user@prod-server:/tmp/
```

On the offline server:

```bash
tar xzf /tmp/kafka-alert-offline.tar.gz -C /tmp/kafka-alert-src
cd /tmp/kafka-alert-src
sudo ./assets/install-offline.sh
```

The installer uses `pip install --no-index --find-links .../wheels` and never
contacts PyPI.

## EL9 systemd Deployment

The repository includes `kafka-alert.service` for RHEL 9 / Rocky 9 / AlmaLinux 9 / CentOS Stream 9.
The offline installer performs the full setup:

```bash
# 0. Base packages (from an internal repo if the server has no internet)
sudo dnf install -y python3 python3-pip

# 1. Install everything from the local bundle
sudo ./assets/install-offline.sh

# 2. Optional configuration / secrets
sudo tee /etc/sysconfig/kafka-alert >/dev/null <<'EOF'
KAFKA_ALERT_SMTP_SERVER="mail.internal.example.com"
KAFKA_ALERT_SMTP_PORT_PRIMARY="25"
KAFKA_ALERT_SMTP_PORT_FALLBACK="25"
KAFKA_ALERT_SMTP_USERNAME=""
KAFKA_ALERT_SMTP_PASSWORD=""
KAFKA_ALERT_EMAIL_FROM="kafka-alerts@example.com"
KAFKA_ALERT_EMAIL_TO="ops@example.com"
KAFKA_ALERT_TEAMS_ENABLED="false"
EOF
sudo chmod 600 /etc/sysconfig/kafka-alert

# 3. Restart to pick up the configuration
sudo systemctl restart kafka-alert

# 4. Check logs
journalctl -u kafka-alert -f
```

On SELinux-enforcing systems, relabel the application directory:

```bash
sudo restorecon -Rv /opt/kafka-alert /etc/systemd/system/kafka-alert.service
```

Manual install steps are documented in `assets/README.md` if the installer
cannot be used.

The unit:

- Runs as the unprivileged `kafkaalert` user
- Stores state in `/var/lib/kafka-alert` via `StateDirectory=`
- Restarts on failure with a crash-loop limit
- Applies EL9 systemd hardening (`ProtectSystem=strict`, `ProtectHome`, `NoNewPrivileges`, syscall filtering, empty capability set)
- Sends `SIGINT` on stop so Python can exit cleanly

## Production Server Directory Structure

After a successful offline install (or manual setup), the server will have this layout:

```
/opt/kafka-alert/                     # Application root (owned by root)
├─ kafka_lag_monitor.py              # Main Python script
├─ README.md                         # Runtime docs (copied from repo)
├─ venv/                             # Python virtual environment (owned by root)
│  ├─ bin/python3                    # Interpreter
│  ├─ bin/pip                        # Package manager
│  └─ lib/python3.9/site-packages/   # Installed packages
│        ├─ kafka_python-3.0.13.dist-info/
│        ├─ requests-2.32.5.dist-info/
│        ├─ certifi-2026.7.22.dist-info/
│        ├─ urllib3-2.6.3.dist-info/
│        ├─ idna-3.20.dist-info/
│        └─ charset_normalizer-3.5.3.dist-info/
├─ assets/                           # Offline bundle (optional; for re-deployment)
│  ├─ wheels/                        # Pinned .whl files
│  ├─ requirements.txt               # Exact dependency versions
│  ├─ install-offline.sh             # Installer (not needed post-install)
│  ├─ README.md                      # Bundle docs
│  └─ SHA256SUMS                     # SHA-256 checksums for verification
└─ state/                            # Runtime state directory
   ├─ kafka_lag_monitor_state.json   # Per-cluster lag state (auto-created by systemd)
   └─ kafka_broker_health_state.json # Per-cluster broker health state (auto-created by systemd)

/etc/systemd/system/kafka-alert.service  # Systemd unit file
/etc/sysconfig/kafka-alert             # Optional env overrides (secrets & config)
   # Example:
   # KAFKA_ALERT_SMTP_SERVER="mail.internal.example.com"
   # KAFKA_ALERT_SMTP_PORT_PRIMARY="25"
   # KAFKA_ALERT_SMTP_PORT_FALLBACK="25"
   # KAFKA_ALERT_SMTP_USERNAME=""
   # KAFKA_ALERT_SMTP_PASSWORD=""
   # KAFKA_ALERT_EMAIL_FROM="kafka-alerts@example.com"
   # KAFKA_ALERT_EMAIL_TO="ops@example.com"
   # KAFKA_ALERT_TEAMS_ENABLED="false"

/var/lib/kafka-alert/                 # Service runtime state (owned by kafkaalert user)
   (same files as above; created automatically by systemd StateDirectory)

/var/log/journal/                     # Systemd journal (view with journalctl -u kafka-alert)
```

### Directory ownership & permissions

| Path | Owner | Group | Mode | Notes |
|------|-------|-------|------|-------|
| `/opt/kafka-alert/` | `root` | `root` | `0755` | Application files; read-only for the service user |
| `/opt/kafka-alert/venv/` | `root` | `root` | `0755` | Virtual environment |
| `/var/lib/kafka-alert/` | `kafkaalert` | `kafkaalert` | `0750` | `StateDirectory=kafka-alert`; created automatically |
| `/etc/sysconfig/kafka-alert` | `root` | `root` | `0600` | Read only by root; secrets go here |
| `/etc/systemd/system/kafka-alert.service` | `root` | `root` | `0644` | Systemd unit |

### Runtime flow

1. **systemd** starts the service as `User=kafkaalert`
2. The service runs: `ExecStart=/opt/kafka-alert/venv/bin/python3 /opt/kafka-alert/kafka_lag_monitor.py`
3. Working directory is `/opt/kafka-alert` (set via `WorkingDirectory=` in the unit file)
4. State files are stored under `StateDirectory=kafka-alert`, which resolves to `/var/lib/kafka-alert/`
5. SMTP/Teams settings are read from `/etc/sysconfig/kafka-alert` (via `EnvironmentFile=-/etc/sysconfig/kafka-alert`)
6. Output goes to the systemd journal: `journalctl -u kafka-alert -f`

### Re-deploying to another EL9 host (air-gapped)

1. Copy the whole project directory (or at minimum `kafka_lag_monitor.py`, `kafka-alert.service`, and `assets/`) to the new host.
2. Run: `sudo ./assets/install-offline.sh`
3. Edit `/etc/sysconfig/kafka-alert` for your environment (SMTP, Teams, recipients).
4. `sudo systemctl restart kafka-alert`
5. Verify: `journalctl -u kafka-alert -f`

## Alert Card Contents

Email and Teams cards contain:

- Cluster name (never broker IPs)
- Status: healthy / degraded / down
- Brokers monitored, reachable, unreachable
- Failure summary by reason (for example: `Connection refused (1) · Connection timeout (1)`)
- Recommended actions (email: collapsible dropdown; Teams: intentionally omitted)
- Recovery notification when the cluster becomes healthy again

## Troubleshooting

1. **No alerts** — verify `KAFKA_ALERT_EMAIL_ENABLED` / `KAFKA_ALERT_TEAMS_ENABLED`, SMTP relay settings, and the Teams webhook.
2. **Cluster shows DOWN** — verify broker IPs/ports, firewall/security groups, DNS, and advertised listeners.
3. **Authentication failed** — validate SASL/TLS settings and SMTP AUTH (MS365 often requires an app password).
4. **State not updating** — ensure the service user can write to the working directory (`/var/lib/kafka-alert` under systemd).
5. **SELinux denials** — run `restorecon -Rv /opt/kafka-alert` and inspect `ausearch -m avc -ts recent`.
6. **Offline install fails** — confirm the server is EL9/Python 3.9 (or rebuild the wheels for its Python version) and run `sha256sum -c assets/SHA256SUMS`.
7. **Teams unreachable on an isolated network** — set `KAFKA_ALERT_TEAMS_ENABLED="false"` and use the internal SMTP relay for email alerts.

## License

This script is free to use and modify. Adapt it for your Kafka environment and alerting needs.
