# Installation Guide

This guide covers local runs, a self-contained production bundle, and systemd
deployment on RHEL 9 / Rocky Linux 9 / AlmaLinux 9 / CentOS Stream 9.

## Contents

1. [Requirements](#1-requirements)
2. [Get the code](#2-get-the-code)
3. [Configure Kafka clusters in .env](#3-configure-kafka-clusters-in-env)
4. [Configure email and Teams](#4-configure-email-and-teams)
5. [Sync .env with .env.example](#5-sync-env-with-envexample)
6. [Run locally](#6-run-locally)
7. [Production bundle](#7-production-bundle)
8. [Install on EL9 online](#8-install-on-el9-online)
9. [Install on EL9 offline](#9-install-on-el9-offline)
10. [Configure the systemd service](#10-configure-the-systemd-service)
11. [Runtime files and logs](#11-runtime-files-and-logs)
12. [Verify the installation](#12-verify-the-installation)
13. [Upgrade](#13-upgrade)
14. [Uninstall](#14-uninstall)
15. [Troubleshooting](#15-troubleshooting)

**Fast path:** [Quick install from GitHub](#quick-install-from-github-optional)

## Quick install from GitHub (optional)

If the server can reach GitHub, the bootstrap installer can download the
deployment bundle, install it, and start the systemd service in one command:

```bash
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash
```

The default uses the bundled offline wheels (no PyPI access) and installs
under `/opt/kafka-alert`. Useful options:

- `--online` — install Python dependencies from PyPI instead of the wheels
- `--ref REF` — download a specific tag or commit instead of `main`
- `--bundle-url URL` — download a specific `production-deployment.tar.gz`
- `--bundle-sha256 SHA` — verify the downloaded tarball checksum
- `--app-dir DIR` — change the install directory
- `--python-bin PATH` — select the Python interpreter for the venv
- `--skip-systemd` — install files only; do not enable/start the service

Examples:

```bash
# Use PyPI instead of the bundled wheels
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash -s -- --online

# Pin a release tag for repeatable installs
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/v1.0.0/install.sh | sudo bash -s -- --ref v1.0.0
```

> **Security note:** `curl ... | sudo bash` runs code from the network as root.
> For production, download and inspect the script first, and pin a tag/commit:
>
> ```bash
> curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh -o /tmp/kafka-alert-install.sh
> less /tmp/kafka-alert-install.sh
> sudo bash /tmp/kafka-alert-install.sh
> ```

After the installer completes, continue with
[section 10](#10-configure-the-systemd-service) to create
`/etc/sysconfig/kafka-alert` and restart the service. The manual online and
offline installers are still available in sections 8 and 9.

The bootstrap needs HTTPS access to `raw.githubusercontent.com` and
`github.com` / `codeload.github.com`. If those hosts are blocked, copy the
bundle to the server and use section 9 instead.

## 1. Requirements

- **OS:** EL9 (RHEL, Rocky, AlmaLinux, CentOS Stream 9) for the systemd
  install. macOS/Linux works for local development.
- **Python:** 3.9 or newer. **Python 3.9 is recommended** because the offline
  wheels in `assets/wheels/` are built for CPython 3.9 (`cp39`, x86_64 and
  aarch64).
- **Network:** outbound access to the Kafka brokers. Email needs SMTP access;
  Teams needs outbound HTTPS.
- **Privileges:** `sudo`/root for the systemd install. No root is needed for a
  local run.

On EL9, install the base packages:

```bash
sudo dnf install -y python3 python3-pip
python3 --version    # Python 3.9.x
```

## 2. Get the code

Clone the repository (or copy the bundle), then enter its directory:

```bash
git clone https://github.com/UnstopableSafar08/kafka-alert.git
cd kafka-alert
cp .env.example .env
chmod 600 .env
```

`.env` contains credentials and is gitignored. Keep it readable only by the
user that runs the monitor.

## 3. Configure Kafka clusters in .env

Kafka clusters can be managed entirely from `.env`; editing
`kafka_lag_monitor.py` is not required.

Configuration precedence, highest first:

1. `KAFKA_CLUSTER_N_*` numbered variables
2. `KAFKA_CLUSTERS_JSON`
3. The `KAFKA_CLUSTERS` list inside `kafka_lag_monitor.py` (advanced fallback;
   empty by default)

Broker addresses are no longer hardcoded in the Python file. Define at least
one cluster in `.env` or `/etc/sysconfig/kafka-alert`; otherwise startup exits
with `No Kafka clusters configured`.

### Option A: numbered variables (recommended)

```bash
KAFKA_CLUSTER_1_NAME=prod-primary
KAFKA_CLUSTER_1_BROKERS=broker1:9092,broker2:9092,broker3:9092
# Optional: monitor only these groups on this cluster.
# KAFKA_CLUSTER_1_CONSUMER_GROUPS=orders-consumer,payments-consumer
# Optional: ignore these groups on this cluster.
# KAFKA_CLUSTER_1_EXCLUDED_CONSUMER_GROUPS=console-consumer,test-group

KAFKA_CLUSTER_2_NAME=prod-secondary
KAFKA_CLUSTER_2_BROKERS=broker4:9092,broker5:9092,broker6:9092
```

Number the clusters sequentially from `1`. The **first missing `NAME` stops
the list**, so do not leave gaps. List every broker in the cluster so one failed
broker does not make the whole cluster look unreachable.

Exclude groups for every cluster (overridable per cluster with
`KAFKA_CLUSTER_N_EXCLUDED_CONSUMER_GROUPS`):

```bash
KAFKA_ALERT_EXCLUDED_CONSUMER_GROUPS=console-consumer,test-group
```

Exclusions always win over `CONSUMER_GROUPS_TO_MONITOR` /
`KAFKA_CLUSTER_N_CONSUMER_GROUPS`, and excluded groups are removed from alert
state without a "lag cleared" alert.

Per-cluster security overrides (all optional):

```bash
KAFKA_CLUSTER_1_SECURITY_PROTOCOL=SASL_SSL
KAFKA_CLUSTER_1_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_CLUSTER_1_SASL_USERNAME=kafka-alert
KAFKA_CLUSTER_1_SASL_PASSWORD=secret
KAFKA_CLUSTER_1_SSL_CAFILE=/etc/kafka/ca.pem
KAFKA_CLUSTER_1_SSL_CERTFILE=/etc/kafka/client.pem
KAFKA_CLUSTER_1_SSL_KEYFILE=/etc/kafka/client.key
KAFKA_CLUSTER_1_SSL_KEY_PASSWORD=
KAFKA_CLUSTER_1_SSL_CHECK_HOSTNAME=true
```

Global defaults are used when a cluster does not define its own values:

```bash
KAFKA_ALERT_SECURITY_PROTOCOL=PLAINTEXT
KAFKA_ALERT_SASL_MECHANISM=PLAIN
KAFKA_ALERT_SASL_USERNAME=
KAFKA_ALERT_SASL_PASSWORD=
KAFKA_ALERT_SSL_CAFILE=
KAFKA_ALERT_SSL_CERTFILE=
KAFKA_ALERT_SSL_KEYFILE=
KAFKA_ALERT_SSL_CHECK_HOSTNAME=true
KAFKA_ALERT_REQUEST_TIMEOUT_MS=10000
```

### Option B: JSON array

`KAFKA_CLUSTERS_JSON` must be a JSON array. Wrap it in **single quotes** in
`.env`; otherwise the shell removes the JSON double quotes when the file is
sourced.

```bash
KAFKA_CLUSTERS_JSON='[{"name":"prod-primary","brokers":["broker1:9092","broker2:9092"]},{"name":"prod-secondary","brokers":["broker3:9092","broker4:9092"]}]'
```

Verify that clusters were loaded by checking the startup log:

```text
[INFO] Configured cluster | name=prod-primary brokers=3 security_protocol=PLAINTEXT
[INFO] Configured cluster | name=prod-secondary brokers=3 security_protocol=PLAINTEXT
```

## 4. Configure email and Teams

Minimal SMTP configuration:

```bash
KAFKA_ALERT_EMAIL_ENABLED=true
KAFKA_ALERT_SMTP_SERVER=mail.internal.example.com
KAFKA_ALERT_SMTP_PORT_PRIMARY=25
KAFKA_ALERT_SMTP_PORT_FALLBACK=25
KAFKA_ALERT_SMTP_USERNAME=
KAFKA_ALERT_SMTP_PASSWORD=
KAFKA_ALERT_EMAIL_FROM=kafka-alerts@example.com
KAFKA_ALERT_EMAIL_TO=ops@example.com,oncall@example.com
```

### Microsoft 365 / Outlook on port 25

```bash
KAFKA_ALERT_SMTP_SERVER=smtp.office365.com
KAFKA_ALERT_SMTP_PORT_PRIMARY=25
KAFKA_ALERT_SMTP_PORT_FALLBACK=587
KAFKA_ALERT_SMTP_USERNAME=alerts@yourdomain.com
KAFKA_ALERT_SMTP_PASSWORD=your-app-password
KAFKA_ALERT_SMTP_VERIFY_TLS=true
KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH=false
KAFKA_ALERT_EMAIL_FROM=alerts@yourdomain.com
KAFKA_ALERT_EMAIL_TO=ops@yourdomain.com
```

Microsoft normally expects **port 587 with STARTTLS** for SMTP AUTH. Use port
25 only when your tenant, internal relay, or connector explicitly allows it.
For personal Outlook.com accounts use `smtp-mail.outlook.com` (port 587
recommended). If the relay does not offer STARTTLS, the monitor refuses to send
credentials unless `KAFKA_ALERT_SMTP_ALLOW_INSECURE_AUTH=true` is set; do that
only on a trusted network.

Teams:

```bash
KAFKA_ALERT_TEAMS_ENABLED=true
KAFKA_ALERT_TEAMS_WEBHOOK_URL=https://your-teams-webhook-url
KAFKA_ALERT_TEAMS_TIMEOUT=15
```

Set `KAFKA_ALERT_EMAIL_ENABLED=false` or `KAFKA_ALERT_TEAMS_ENABLED=false` to
disable a channel.

## 5. Sync .env with .env.example

The monitor compares `.env` with `.env.example` at startup and logs a warning
listing missing or unknown keys. To append missing active keys automatically:

```bash
./sync-env.sh
```

The script never overwrites existing values. It only adds uncommented
`KEY=VALUE` entries that are absent from `.env`, then prints the keys it added.
Optional settings that are commented out in `.env.example` stay optional.
Review any appended placeholder values before restarting the monitor.

To sync a different file (for example the systemd environment file):

```bash
ENV_FILE=/etc/sysconfig/kafka-alert ./sync-env.sh
```

## 6. Run locally

Install the dependencies into a local virtual environment:

```bash
python3 -m venv venv
./venv/bin/python -m pip install -r assets/requirements.txt
```

Start and stop the monitor:

```bash
./start.sh
./stop.sh
```

`start.sh` loads `.env`, creates `logs/`, `pid/`, and `state/`, and starts one
background process running both internal jobs. View the log:

```bash
tail -f logs/kafka_lag_monitor.log
```

For a foreground run:

```bash
set -a; source .env; set +a
python3 kafka_lag_monitor.py --role all
```

Connectivity-only smoke test (collector cycle, no alert firing):

```bash
set -a; source .env; set +a
python3 kafka_lag_monitor.py --role collector --once
```

## 7. Repository layout

This repository is a self-contained deployment bundle:

```text
kafka-alert/
├── kafka_lag_monitor.py
├── kafka-alert.service
├── start.sh
├── stop.sh
├── sync-env.sh
├── uninstall.sh
├── .env.example              # Outlook SMTP port 25 template
├── .gitignore
├── README.md
├── INSTALLATION.md
├── logs/
├── pid/
├── state/events/
└── assets/
    ├── install-online.sh
    ├── install-offline.sh
    ├── requirements.txt
    ├── wheels/
    ├── README.md
    └── SHA256SUMS
```

Copy the whole directory to the server and follow the online or offline steps
below from inside it. The bundle is a snapshot: re-copy it after changing the
application.

## 8. Install on EL9 online

When the server can reach PyPI (or an internal mirror), run from the repository
root:

```bash
sudo ./assets/install-online.sh
```

For an internal mirror or proxy:

```bash
sudo env PIP_INDEX_URL=https://pypi.internal.example.com/simple \
    HTTPS_PROXY=http://proxy.example.com:8080 \
    ./assets/install-online.sh
```

Useful options:

| Variable | Purpose |
|----------|---------|
| `APP_DIR=/opt/kafka-alert` | Install location |
| `SKIP_SYSTEMD=1` | Install files only, do not enable/start the service |
| `PIP_INDEX_URL` / `PIP_EXTRA_INDEX_URL` | Package index / mirror |
| `HTTPS_PROXY` | Proxy for pip downloads |
| `PYTHON_BIN=/usr/bin/python3.9` | Python used to build the venv |

The installer creates the `kafkaalert` user, copies the app to
`/opt/kafka-alert`, builds the venv, installs the pinned requirements from
`assets/requirements.txt`, and installs `kafka-alert.service`.

## 9. Install on EL9 offline

On a connected machine, create a transfer archive:

```bash
tar czf kafka-alert-offline.tar.gz \
  kafka_lag_monitor.py kafka-alert.service install.sh \
  README.md INSTALLATION.md .env.example .gitignore \
  start.sh stop.sh sync-env.sh uninstall.sh \
  assets/ logs/ pid/ state/
```

On the offline server:

```bash
sudo dnf install -y python3 python3-pip   # from an internal repo if needed
tar xzf kafka-alert-offline.tar.gz -C /tmp/kafka-alert-src
cd /tmp/kafka-alert-src
sudo ./assets/install-offline.sh
```

The offline installer uses `pip install --no-index --find-links .../wheels`
and never contacts PyPI. Verify the bundle with:

```bash
cd assets
sha256sum -c SHA256SUMS
```

## 10. Configure the systemd service

The systemd service does **not** read `.env`. It reads:

```ini
EnvironmentFile=-/etc/sysconfig/kafka-alert
```

from `kafka-alert.service`. The leading `-` makes the file optional, so the
service starts even when the file is missing, but SMTP/Teams settings are then
empty. The installers do not create this file.

Create it from your configured `.env`:

```bash
sudo install -m 600 .env /etc/sysconfig/kafka-alert
```

If you do not have a `.env` yet, start from the template and edit it:

```bash
sudo install -m 600 .env.example /etc/sysconfig/kafka-alert
sudo editor /etc/sysconfig/kafka-alert
```

Values in `/etc/sysconfig/kafka-alert` override the unit's `Environment=`
settings. Because the service runs with `ProtectSystem=strict` and writes
runtime files under `/var/lib/kafka-alert`, rewrite the local relative paths:

```bash
sudo sed -i \
  's|^KAFKA_ALERT_LOG_FILE=.*|KAFKA_ALERT_LOG_FILE=/var/lib/kafka-alert/logs/kafka_lag_monitor.log|' \
  /etc/sysconfig/kafka-alert

sudo sed -i \
  's|^KAFKA_ALERT_FIRE_STATE_FILE=.*|KAFKA_ALERT_FIRE_STATE_FILE=/var/lib/kafka-alert/state/kafka_alert_fire_state.json|' \
  /etc/sysconfig/kafka-alert

sudo sed -i \
  's|^KAFKA_ALERT_EVENT_DIR=.*|KAFKA_ALERT_EVENT_DIR=/var/lib/kafka-alert/state/events|' \
  /etc/sysconfig/kafka-alert
```

The `sed` commands only change lines that are uncommented. A minimal file looks
like this:

```bash
# Kafka clusters
KAFKA_CLUSTER_1_NAME=prod-primary
KAFKA_CLUSTER_1_BROKERS=broker1:9092,broker2:9092,broker3:9092
KAFKA_CLUSTER_2_NAME=prod-secondary
KAFKA_CLUSTER_2_BROKERS=broker4:9092,broker5:9092,broker6:9092

# Outlook SMTP on port 25, fallback 587
KAFKA_ALERT_SMTP_SERVER=smtp.office365.com
KAFKA_ALERT_SMTP_PORT_PRIMARY=25
KAFKA_ALERT_SMTP_PORT_FALLBACK=587
KAFKA_ALERT_SMTP_USERNAME=alerts@yourdomain.com
KAFKA_ALERT_SMTP_PASSWORD=your-app-password
KAFKA_ALERT_EMAIL_FROM=alerts@yourdomain.com
KAFKA_ALERT_EMAIL_TO=ops@yourdomain.com

# Teams
KAFKA_ALERT_TEAMS_ENABLED=true
KAFKA_ALERT_TEAMS_WEBHOOK_URL=https://your-real-webhook-url

# Runtime paths for systemd
KAFKA_ALERT_LOG_FILE=/var/lib/kafka-alert/logs/kafka_lag_monitor.log
KAFKA_ALERT_FIRE_STATE_FILE=/var/lib/kafka-alert/state/kafka_alert_fire_state.json
KAFKA_ALERT_EVENT_DIR=/var/lib/kafka-alert/state/events
```

Verify that systemd sees the file, then apply the configuration:

```bash
sudo file /etc/sysconfig/kafka-alert
sudo ls -l /etc/sysconfig/kafka-alert
sudo systemctl show kafka-alert -p EnvironmentFiles

sudo systemctl daemon-reload
sudo systemctl enable --now kafka-alert
sudo systemctl restart kafka-alert
sudo systemctl status kafka-alert --no-pager
```

Check the startup log. These warnings mean the file is missing, unreadable, or
still contains placeholders:

```text
Email alerts are enabled but KAFKA_ALERT_SMTP_SERVER is empty
Email alerts are enabled but KAFKA_ALERT_EMAIL_TO is empty
Teams alerts are enabled but KAFKA_ALERT_TEAMS_WEBHOOK_URL is empty
SMTP password is still the placeholder value
```

```bash
sudo journalctl -u kafka-alert -n 80 --no-pager
sudo journalctl -u kafka-alert -f | grep -E 'Email alert sent|Teams alert sent|delivery attempt failed'
```

Re-run `sudo systemctl restart kafka-alert` after every change to
`/etc/sysconfig/kafka-alert`. Keep the file mode `0600` because it contains
SMTP and Teams credentials.

Useful service commands:

```bash
sudo systemctl status kafka-alert
sudo systemctl restart kafka-alert
sudo systemctl stop kafka-alert
journalctl -u kafka-alert -f
```

## 11. Runtime files and logs

Local runs (`start.sh`) use the application directory:

```text
logs/kafka_lag_monitor.log       # structured log
logs/kafka_lag_monitor.err.log   # startup stderr
pid/kafka_lag_monitor.pid        # process id
state/kafka_alert_fire_state.json
state/events/                    # collector -> alerter spool
```

The systemd service uses the same layout under `/var/lib/kafka-alert/`:

```text
/var/lib/kafka-alert/logs/kafka_lag_monitor.log
/var/lib/kafka-alert/pid/
/var/lib/kafka-alert/state/kafka_alert_fire_state.json
/var/lib/kafka-alert/state/events/
```

State files are safe to delete while the service is stopped; doing so resets
de-duplication and may cause the current alerts to fire again. Keep them when
upgrading.

## 12. Verify the installation

1. Confirm the process or service is running:

   ```bash
   ./start.sh                 # local
   systemctl status kafka-alert --no-pager   # systemd
   ```

2. Confirm clusters loaded. The log should contain one line per cluster:

   ```text
   [INFO] Configured cluster | name=prod-primary brokers=3 security_protocol=PLAINTEXT
   ```

3. Confirm collector snapshots are being written every
   `KAFKA_ALERT_COLLECT_INTERVAL` seconds:

   ```text
   [INFO] Collector snapshot written | cluster=prod-primary broker_status=healthy ...
   ```

4. Confirm the alerter cycle runs every `KAFKA_ALERT_ALERT_INTERVAL` seconds:

   ```text
   [INFO] Alerter cycle completed | events_read=... clusters_processed=...
   ```

5. Confirm alert delivery when a real alert fires:

   ```text
   [INFO] Email alert sent | port=25 tls=... recipients=...
   [INFO] Teams alert sent | status_code=202 ...
   ```

6. If email fails, read the next log lines for the SMTP error. The alerter
   keeps the event files and retries on the next cycle.

## 13. Upgrade

```bash
# Local
./stop.sh
cp -a state state.bak.$(date +%Y%m%d)
# copy the new application files
./start.sh

# systemd (from the repository root)
sudo systemctl stop kafka-alert
sudo cp -a /var/lib/kafka-alert /var/lib/kafka-alert.bak.$(date +%Y%m%d)
sudo ./assets/install-online.sh    # or install-offline.sh
sudo systemctl restart kafka-alert
```

`install-*.sh` rewrite the venv and application files but leave
`/var/lib/kafka-alert` state in place.

## 14. Uninstall

The `uninstall.sh` script never deletes the project source directory.

Local run cleanup (default when no systemd unit is installed):

```bash
./uninstall.sh --local
```

This stops the monitor and removes `logs/`, `pid/`, `state/`, `venv/`, and
`.env`. Keep state and logs with:

```bash
./uninstall.sh --local --keep-data
```

Remove a systemd installation:

```bash
sudo ./uninstall.sh --systemd
```

This disables/removes `kafka-alert.service`, deletes `/opt/kafka-alert`,
`/var/lib/kafka-alert`, and `/etc/sysconfig/kafka-alert`, and removes the
`kafkaalert` user/group. Keep runtime data with:

```bash
sudo ./uninstall.sh --systemd --keep-data
```

Remove both local and systemd installations in one pass:

```bash
sudo ./uninstall.sh --all
```

Add `--yes` for non-interactive use. If you installed to a custom location,
set `APP_DIR`/`STATE_DIR` before running the script.

## 15. Troubleshooting

| Symptom | Fix |
|---------|-----|
| `Python 3.9+ is required` | Set `PYTHON_BIN=/usr/bin/python3.9` and rerun the installer. |
| Offline install cannot find a wheel | The server's Python is not 3.9. Rebuild the wheels for that version or use Python 3.9. |
| No clusters in the log | Check `KAFKA_CLUSTER_1_NAME` and `KAFKA_CLUSTER_1_BROKERS`; numbering must start at 1 with no gaps. |
| `KAFKA_CLUSTERS_JSON` ignored | The value must be a JSON array and must be single-quoted in `.env`. |
| `Environment file is missing variables` warning | Run `./sync-env.sh`, review the added values, restart. |
| Email auth fails on port 25 | Port 25 may block SMTP AUTH/STARTTLS. Try port 587, or use an internal relay that allows port 25. |
| Teams unreachable on an isolated network | Set `KAFKA_ALERT_TEAMS_ENABLED=false` and use email. |
| `State not updating` | Ensure the service user can write to `/var/lib/kafka-alert/{logs,state,state/events}`. |
| SELinux denials | Run `sudo restorecon -Rv /opt/kafka-alert` and inspect `ausearch -m avc -ts recent`. |
| Unknown variables warning | Compare `.env` with `.env.example`; unknown keys are usually typos. |
