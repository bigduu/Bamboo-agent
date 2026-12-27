# How-to: deploy `bamboo serve`

Three ways to run Bamboo as a long-lived server, in increasing order of
isolation: bare binary, systemd unit, Docker.

## Option 1 — bare binary

```bash
cargo install --path .          # or: cargo install bamboo-agent
bamboo init --non-interactive --provider anthropic --api-key "sk-ant-..."
bamboo serve
```

Good for a single-user desktop/laptop setup, or as the target a sidecar
process manager (like Bodhi) launches directly.

### Password-protected access from the local network

Run the executable for your OS from a terminal and bind it to the server's
private IP address. Replace `192.168.1.50` with that address.

```text
bamboo serve --bind 192.168.1.50
```

On the first start, enter and confirm an access password in the terminal.
Bamboo saves the verifier in its credential store before accepting requests.
Open that server address on port `9562` and enter the password in Lotus.
The same password protects the API and WebSocket. Manage later password
changes under **Settings → System → Access Password**.

You can also set or change the saved password directly at startup.

```text
bamboo serve --bind 192.168.1.50 --password "<access-password>"
```

An explicit `--password` value enables password protection and takes effect
before the server accepts requests. The value can appear in process listings and
shell history. Use a terminal prompt or a password file for secret input.

For a background service, require authentication explicitly and supply the
initial password through a private UTF-8 file containing one line. The path
can be a regular filesystem path or a mounted secret.

```text
bamboo serve --bind 192.168.1.50 --password-file /path/to/access-password
```

`--password-file` enables `--require-password` and seeds the password only on
first setup. Later starts reuse the saved verifier. You can keep the
`--require-password` flag and remove the seed file after commissioning. A
protected start fails before listening if initial setup has no terminal or
usable password file. Once a standalone network server has a saved access
password, subsequent starts require authentication automatically.

For passwords and session cookies in transit, configure Bamboo's
[native TLS](../config-reference.md#server) with a certificate the visiting
devices trust. The same-origin page and API share one address. Page assets
have their own rate-limit budget on this listener.

### Run the binary in the background

Use the same command on macOS, Linux, or Windows to detach from the terminal.

```text
bamboo serve --background
```

For a first start bound to the local network, set a password with `--password`
or initialize it with `--password-file`.

```text
bamboo serve --background --bind 192.168.1.50 --password "<access-password>"
```

Later starts with the same data directory reuse the saved password. Bamboo
prints the PID and actual addresses after the listener is ready, then returns
control to the terminal. The data directory's `logs/` contains the rotating
server log and `background-stderr.log` for process errors. A failed start
returns a nonzero exit status and prints the path to that diagnostic file.

Stop the process with `kill -TERM <PID>` on macOS or Linux, or
`Stop-Process -Id <PID>` in Windows PowerShell.

## Option 2 — systemd (bare-metal Linux server)

```ini
# /etc/systemd/system/bamboo.service
[Unit]
Description=Bamboo agent server
After=network.target

[Service]
Type=simple
User=bamboo
Environment=BAMBOO_DATA_DIR=/var/lib/bamboo
Environment=BAMBOO_BIND=127.0.0.1
Environment=BAMBOO_PORT=9562
ExecStart=/usr/local/bin/bamboo serve
Restart=on-failure
RestartSec=5
# Hardening (optional but recommended for an always-on service)
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=/var/lib/bamboo
PrivateTmp=true

[Install]
WantedBy=multi-user.target
```

```bash
sudo useradd --system --home /var/lib/bamboo bamboo
sudo mkdir -p /var/lib/bamboo && sudo chown bamboo:bamboo /var/lib/bamboo
sudo -u bamboo BAMBOO_DATA_DIR=/var/lib/bamboo bamboo init --non-interactive --provider anthropic --api-key "sk-ant-..."
sudo systemctl enable --now bamboo
```

## Option 3 — Docker

```bash
cd docker && docker compose up -d --build
curl http://localhost:9562/api/v1/health
```

`docker-compose.yml` (in `docker/`) already does the right things by default:

- **Publishes to the host loopback only** (`127.0.0.1:9562:9562`) — see
  [Network exposure](#network-exposure-the-part-you-must-not-skip) below for
  why this matters.
- Runs as a non-root user, drops all Linux capabilities (`cap_drop: [ALL]`,
  the agent needs none), sets `no-new-privileges`, and caps `pids_limit`.
- Uses an isolated named volume (`bamboo-data`) rather than bind-mounting your
  entire `~/.bamboo` read-write into the container. Uncomment the alternate
  bind-mount line in the compose file if you specifically want to share the
  host profile.
- Sets `BAMBOO_DATA_DIR=/data`, `BAMBOO_PORT=9562`, `BAMBOO_BIND=0.0.0.0`
  (the in-container bind — actual host exposure is controlled at the
  `ports:` publish layer above, not this bind address).

Configure the provider either by mounting a `config.json` into the volume
before first start, or via the [provider API key env vars](../config-reference.md#environment-variables)
(`BAMBOO_ANTHROPIC_API_KEY`, etc.) added to the `environment:` block — these
are in-memory-only and never written to disk, which is the preferred pattern
for container/CI deploys. `docker/config.example.json` is a starting point if
you'd rather mount a file.

## Network exposure — the part you must not skip

For direct network access, use the
[password-protected listener](#password-protected-access-from-the-local-network)
with native TLS. Configure the Docker port mapping for the interface you intend
to serve. Legacy unattended starts with a fresh profile and no password options
keep their existing mode. Keep those deployments on loopback and use an
authenticating reverse proxy when serving other machines.

## Reverse proxy example (Caddy)

```
bamboo.example.com {
  reverse_proxy 127.0.0.1:9562
  basicauth {
    admin JDJhJDE0JC4uLg==   # bcrypt hash, generate with `caddy hash-password`
  }
}
```

Caddy handles TLS (via Let's Encrypt) and HTTP basic auth in front of a
loopback-only Bamboo.

### Bamboo password-cookie transport

The external-auth proxy example above is not a trusted-proxy configuration for
Bamboo's own password-verification cookie. For that cookie, the authoritative
transport is the native TLS listener or the existing protected Tailscale Serve
ingress. `Forwarded` and `X-Forwarded-Proto` cannot establish HTTPS or remove
`Secure` from a native HTTPS response.

Intentional local HTTP remains supported: the actual socket peer and all
presented Host authorities must be local under Bamboo's existing
loopback/private-network classification. This includes local container
networking; it does not grant local authentication bypass on a password-required
listener. Such cookies intentionally omit `Secure`; use native TLS for
confidentiality on a shared local network.

On other plaintext transports, Bamboo rejects nonempty password submissions
with 403 before comparing credentials, even with an HTTPS forwarding label.
It issues no cookie and leaves the failed-attempt count unchanged. An active
cooldown still returns 429 with `Retry-After`.

A generic proxy forwarding a public Host over plaintext to Bamboo cannot
support Bamboo password-cookie login. Use native TLS to Bamboo or the managed
Tailscale ingress for that login flow. Do not rewrite public requests as
localhost to obtain local treatment. Existing external
proxy authentication and device-token/WS authentication are separate and unchanged.
Cookie HttpOnly, SameSite=Lax, 12-hour lifetime and value verification are unchanged.

## CORS

If a browser-based client (e.g. a self-hosted Lotus frontend on a different
origin) talks to this server directly, set `BAMBOO_CORS_ALLOW_ORIGINS` (or
the equivalent config key) to an explicit allowlist — exact origins
(`https://app.example.com`), bare hosts (`app.example.com`), or wildcard
subdomains (`*.example.com`). Leave it empty for a same-origin-only setup
(e.g. Bodhi's embedded sidecar, which talks to `127.0.0.1` directly).

## Backing up a deployment

Back up the whole data directory (`BAMBOO_DATA_DIR`, default `~/.bamboo`) as
one unit — it holds `config.json`, `connect.json`, `schedules.json`,
`model_limits.json`, every session, and (critically) `.bamboo_encryption_key`.
Losing the key file without a copy of `BAMBOO_CONFIG_ENCRYPTION_KEY` makes
every encrypted-at-rest secret (provider API keys, IM bridge tokens,
notification push tokens, …) in that directory permanently unrecoverable —
see [Encryption at rest](../config-reference.md#encryption-at-rest).

## Health checks

`GET /api/v1/health` (used by the Docker example above) or `bamboo health`
(same check, from the CLI) — both exit/return non-zero if the server is
unreachable or unhealthy, so either works as a readiness/liveness probe.
