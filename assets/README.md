# Offline Assets

This directory contains everything needed to install and run the Kafka alert
monitor on an EL9 server with **no internet access**.

## What is (and is not) here

The application does **not** load any external CSS, JavaScript, web fonts,
images, or CDN resources:

- The email is a single HTML document with **inline CSS only**.
- Fonts are system fonts (`Segoe UI`, `Arial`, etc.).
- The Teams card is an Adaptive Card JSON payload rendered by Microsoft Teams.
  Its `$schema` value is only an identifier; Python never downloads it.
- No `<link>`, `<script>`, `@import`, `url(...)`, or `<img src=...>` exists in
  the generated alert cards.

The only runtime downloads were Python packages, and those are now bundled as
wheels in `wheels/`.

## Contents

| Path | Purpose |
|------|---------|
| `wheels/` | Pinned Python wheels for EL9 (Python 3.9, x86_64 and aarch64) |
| `requirements.txt` | Exact dependency versions installed from `wheels/` |
| `install-offline.sh` | Installs the app, venv, service, and dependencies with no network |
| `SHA256SUMS` | Checksums for transfer verification |

## Install on the offline server

Copy the whole project directory (or at least `kafka_lag_monitor.py`,
`kafka-alert.service`, and `assets/`) to the server, then run:

```bash
sudo ./assets/install-offline.sh
```

The installer:

1. Creates the `kafkaalert` system user.
2. Copies the app to `/opt/kafka-alert`.
3. Creates `/opt/kafka-alert/venv`.
4. Runs `pip install --no-index --find-links .../wheels -r requirements.txt`.
5. Installs and enables `kafka-alert.service`.

It never runs `pip install` against the internet.

## EL9 Python version

EL9's default `python3` is **3.9**, which is what these wheels target. If the
server uses a different Python (for example a `python3.11` module), rebuild the
wheel set on a connected machine:

```bash
python3 -m pip download --dest assets/wheels --only-binary=:all: \
  --platform manylinux2014_x86_64 --python-version 3.11 \
  --implementation cp --abi cp311 -r assets/requirements.txt
```

For aarch64, use `--platform manylinux2014_aarch64`. The pure-Python wheels
are shared by both architectures.

## Offline email and Teams

- **Email:** Gmail/Office 365 require internet access. On an isolated network,
  point the service at an internal SMTP relay in `/etc/sysconfig/kafka-alert`:

  ```bash
  KAFKA_ALERT_SMTP_SERVER="mail.internal.example.com"
  KAFKA_ALERT_SMTP_PORT_PRIMARY="25"
  KAFKA_ALERT_SMTP_PORT_FALLBACK="25"
  KAFKA_ALERT_SMTP_USERNAME=""
  KAFKA_ALERT_SMTP_PASSWORD=""
  KAFKA_ALERT_EMAIL_FROM="kafka-alerts@example.com"
  KAFKA_ALERT_EMAIL_TO="ops@example.com"
  ```

  Port 25 without credentials works if the relay allows it; STARTTLS is used
  automatically when the relay advertises it.

- **Teams:** the webhook needs outbound HTTPS to Microsoft. If the server has
  no route to Microsoft, disable Teams and rely on email:

  ```bash
  KAFKA_ALERT_TEAMS_ENABLED="false"
  ```

  If outbound access goes through a proxy, set `HTTPS_PROXY` in the same
  environment file; `requests` honors it automatically.

## Verify the bundle

On the offline server:

```bash
cd /opt/kafka-alert
./venv/bin/python -c "import kafka, requests; print('offline imports OK')"
sha256sum -c assets/SHA256SUMS
```

On a connected machine, verify the wheel set resolves for EL9 without
installing it:

```bash
python3 -m pip install --no-index --find-links assets/wheels \
  --target /tmp/kafka-alert-wheels-check --only-binary=:all: \
  --platform manylinux2014_x86_64 --python-version 3.9 \
  --implementation cp --abi cp39 -r assets/requirements.txt
```
