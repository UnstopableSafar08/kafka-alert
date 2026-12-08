# Kafka Multi-Cluster Lag & Broker Health Monitor

Self-contained deployment bundle for EL9. See [INSTALLATION.md](INSTALLATION.md)
for the full guide.

## Overview

This project is a Python service that monitors one or more Kafka clusters and
alerts operators about consumer-group lag and broker connectivity problems. It
runs as a single systemd service with two internal jobs:

- **Collector** — every `KAFKA_ALERT_COLLECT_INTERVAL` seconds (default `5`),
  checks broker connectivity for each configured cluster and, when the cluster
  is reachable, calculates consumer-group lag from
  `end_offset - committed_offset` for every partition. Results are written
  atomically to a local event spool.
- **Alerter** — every `KAFKA_ALERT_ALERT_INTERVAL` seconds (default `300`),
  reads the newest event per cluster, applies alert, re-alert, and resolution
  rules, and sends email and Microsoft Teams cards.

Each cluster is monitored independently with its own state, so one unreachable
cluster does not stop checks for the others. The monitor sends separate alert
cards per cluster, shows only the cluster name (never broker IP addresses),
suppresses duplicate alerts, and sends recovery notifications when lag clears or
brokers become reachable again.

Consumer groups can be included or excluded globally or per cluster. All
configuration is environment-based; the systemd service reads
`/etc/sysconfig/kafka-alert`.

Health checks at a glance:

- Every configured broker is checked in parallel with a **10-second timeout**.
- A broker is `reachable` when Kafka metadata access (`describe_cluster()`) succeeds.
- Failures are classified as timeout, connection refused, DNS, auth, TLS, no brokers, or another connection error.
- Cluster status is `healthy` (all brokers), `degraded` (some), or `down` (none).
- A `down` cluster skips the lag scan for that cycle; other clusters continue.
- Alerts fire on state changes, re-alert every 30 minutes, and send recovery notifications.
- Not checked: ISR, under-replicated partitions, controller elections, disk, CPU, or memory.

## Contents

| Path | Purpose |
|------|---------|
| `kafka_lag_monitor.py` | Main application (collector + alerter) |
| `install.sh` | One-line GitHub installer (`curl ... | sudo bash`) |
| `kafka-alert.service` | EL9 systemd unit |
| `assets/` | Online/offline installers, requirements, and offline wheels |
| `.env.example` | Environment template with Outlook SMTP on port 25 |
| `start.sh` / `stop.sh` | Local start/stop scripts |
| `sync-env.sh` | Adds missing keys from `.env.example` to `.env` |
| `uninstall.sh` | Removes the local runtime or systemd installation |
| `logs/`, `pid/`, `state/` | Runtime directories used by `start.sh` |

> **systemd note:** the service reads `/etc/sysconfig/kafka-alert`, **not**
> `.env`. If that file is missing, the service still starts (the unit uses an
> optional `EnvironmentFile=-`) but SMTP/Teams settings are empty.

## Quick install from GitHub

On a server that can reach GitHub, install and start the service in one command:

```bash
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash
```

This downloads the deployment bundle, installs under `/opt/kafka-alert`, uses
the bundled offline wheels, creates the systemd unit, and starts the service.
Add `--online` to use PyPI, or `--skip-systemd` to install files only:

```bash
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh | sudo bash -s -- --online
```

For a safer workflow, download and inspect the script before running it:

```bash
curl -fsSL https://raw.githubusercontent.com/UnstopableSafar08/kafka-alert/main/install.sh -o /tmp/kafka-alert-install.sh
less /tmp/kafka-alert-install.sh
sudo bash /tmp/kafka-alert-install.sh
```

The bundle's own `install.sh` can also be run from a copied directory:

```bash
sudo ./install.sh
```

## Configure

From the repository root (or the copied bundle directory):

```bash
cp .env.example .env
chmod 600 .env
editor .env
```

These settings are for local runs (`start.sh`). For systemd, copy `.env` to
`/etc/sysconfig/kafka-alert` as shown below.

Set the Kafka clusters in `.env` (numbered variables are recommended):

```bash
KAFKA_CLUSTER_1_NAME=prod-primary
KAFKA_CLUSTER_1_BROKERS=broker1:9092,broker2:9092,broker3:9092
KAFKA_CLUSTER_2_NAME=prod-secondary
KAFKA_CLUSTER_2_BROKERS=broker4:9092,broker5:9092,broker6:9092
```

Ignore noisy consumer groups (optional, comma-separated):

```bash
# Per cluster
KAFKA_CLUSTER_1_EXCLUDED_CONSUMER_GROUPS=console-consumer,test-group
# Or globally for every cluster
KAFKA_ALERT_EXCLUDED_CONSUMER_GROUPS=console-consumer,test-group
```

Exclusions always win over the monitor list. Excluded groups are ignored by the
lag collector and removed from alert state without a "lag cleared" alert.

The template is preconfigured for Microsoft 365 / Outlook SMTP on port 25 with
a port 587 fallback:

```bash
KAFKA_ALERT_SMTP_SERVER=smtp.office365.com
KAFKA_ALERT_SMTP_PORT_PRIMARY=25
KAFKA_ALERT_SMTP_PORT_FALLBACK=587
KAFKA_ALERT_SMTP_USERNAME=alerts@yourdomain.com
KAFKA_ALERT_SMTP_PASSWORD=CHANGE_ME
```

Microsoft normally expects port 587 with STARTTLS for SMTP AUTH. Port 25 works
only if your tenant, relay, or connector allows it; the fallback tries 587.

## Install on EL9

```bash
# Online: dnf + PyPI (or an internal mirror)
sudo ./assets/install-online.sh

# Offline: bundled wheels, no internet
sudo dnf install -y python3 python3-pip
sudo ./assets/install-offline.sh
```

Both installers create `/opt/kafka-alert`, the venv, the `kafkaalert` user, the
systemd unit, and the runtime layout:

```text
/var/lib/kafka-alert/logs/
/var/lib/kafka-alert/pid/
/var/lib/kafka-alert/state/events/
```

Neither installer creates `/etc/sysconfig/kafka-alert`. The unit treats that
file as optional, so the service will start without it but will not send email
or Teams alerts until you configure it. Create it with the next section before
or after installation, then restart the service.

## Configure the systemd environment

The unit contains:

```ini
EnvironmentFile=-/etc/sysconfig/kafka-alert
Environment=... KAFKA_ALERT_LOG_FILE=/var/lib/kafka-alert/logs/kafka_lag_monitor.log ...
```

The leading `-` means the environment file is optional. If it does not exist,
the service starts successfully but with empty SMTP/Teams settings and the log
shows warnings such as:

```text
Email alerts are enabled but KAFKA_ALERT_SMTP_SERVER is empty
Teams alerts are enabled but KAFKA_ALERT_TEAMS_WEBHOOK_URL is empty
SMTP password is still the placeholder value
```

Create the environment file from `.env`:

```bash
sudo install -m 600 ./.env /etc/sysconfig/kafka-alert
```

Values in this file **override** the unit's `Environment=` settings, so convert
the local relative paths to the absolute systemd paths:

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

The `sed` commands only change lines that are uncommented.

A minimal `/etc/sysconfig/kafka-alert` looks like this:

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

Verify the file and reload the service:

```bash
sudo file /etc/sysconfig/kafka-alert
sudo ls -l /etc/sysconfig/kafka-alert
sudo systemctl show kafka-alert -p EnvironmentFiles
sudo systemctl restart kafka-alert
sudo journalctl -u kafka-alert -n 80 --no-pager
```

Confirm the empty-setting warnings are gone and check delivery:

```bash
sudo journalctl -u kafka-alert -f | grep -E 'Email alert sent|Teams alert sent|delivery attempt failed'
```

## Verify

```bash
sudo systemctl status kafka-alert --no-pager
journalctl -u kafka-alert -f
```

The startup log lists every loaded cluster:

```text
[INFO] Configured cluster | name=prod-primary brokers=3 security_protocol=PLAINTEXT
```

## Uninstall

```bash
# Local bundle run
./uninstall.sh --local

# systemd installation
sudo ./uninstall.sh --systemd

# Keep logs/state, or run non-interactively
./uninstall.sh --local --keep-data
sudo ./uninstall.sh --systemd --yes
```

## Screenshots

### Gmail alert

Consumer group lag report delivered by email.

![Gmail consumer group lag alert](images/gmail-alert.png)

### Lag cleared

Notification sent after a previously lagging group catches up.

![Lag cleared notification](images/lag-cleared.png)

### Teams alert

The same lag report delivered as a Microsoft Teams Adaptive Card.

![Microsoft Teams consumer group lag alert](images/teams-alert.png)

### Test cluster down

Broker health alert when all brokers in a cluster are unreachable.

![Broker health alert for a down cluster](images/test-cluster-down.png)

### Test cluster recovered

Recovery notification when the brokers become reachable again.

![Broker health alert for a recovered cluster](images/test-cluster-recovered.png)
