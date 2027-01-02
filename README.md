# deploy-guard

`deploy-guard` is a Go CLI and planned deployment coordinator for ordering
cooperating automation callers that apply infrastructure or service changes.

> **Status (`v0.1.0` bootstrap):** This release bootstraps packaging, CI,
> container, wheel, and release automation with a minimal CLI supporting
> `version` / `--version` and `doctor`. Coordinator scheduling, the
> `deploy-guard-driver.v1` protocol, ledger, drift checks, mTLS, WAL, and
> break-glass controls are planned; see
> [docs/architecture.md](docs/architecture.md).

`deploy-guard` orders cooperating callers and is **not** a security boundary
against a root shell or an adversary with direct host access. See
[SECURITY.md](SECURITY.md) for trust boundaries and non-claims.

## Install

Choose one channel (replace `X.Y.Z` with the published version):

- **GitHub Releases archive** (verify build provenance before unpacking):

  ```sh
  gh release download vX.Y.Z --repo mikomiel/deploy-guard --pattern 'deploy-guard_X.Y.Z_linux_amd64.tar.gz' && gh attestation verify deploy-guard_X.Y.Z_linux_amd64.tar.gz --repo mikomiel/deploy-guard
  ```

- **Container image (GHCR):**

  ```sh
  docker pull ghcr.io/mikomiel/deploy-guard:X.Y.Z
  ```

- **Python wheel (`mm-deploy-guard` via `uv`):**

  ```sh
  uv tool install mm-deploy-guard
  ```

- **Go toolchain:**

  ```sh
  go install github.com/mikomiel/deploy-guard/cmd/deploy-guard@vX.Y.Z
  ```

## Quick check

```sh
deploy-guard --version
deploy-guard version --short
deploy-guard doctor
```

`deploy-guard --version` (or `deploy-guard version`) prints JSON containing
`name` and `version`:

```json
{"name":"deploy-guard","version":"0.1.0"}
```

`deploy-guard version --short` (or `-short`) prints the plain version string
without JSON (for example, `0.1.0`).

`deploy-guard doctor` prints a JSON status report with `"status":"ok"` along
with `go_version`, `os`, and `arch` when the binary and runtime environment are
healthy.

## Daemon quickstart (shadow mode)

`deploy-guard` loads strict TOML configuration (unknown keys are rejected),
runs targets in `mode = "shadow"` by default (calling `plan` and recording
decisions without calling `run` or `stop`), and optionally exposes a
read-only mutual-TLS API (`[api]`) queried by `status`, `queue`, and `delivery`.

1. Copy [examples/deploy-guard.example.toml](examples/deploy-guard.example.toml)
   to `/etc/deploy-guard/deploy-guard.toml`, point each target at an absolute
   driver executable implementing `deploy-guard-driver.v1`, and add a
   `[targets.trigger]` block (`kind = "periodic_plan"` or `"forge_poll"` with
   `interval`) so the daemon polls the target.
2. Start the daemon:

   ```sh
   deploy-guard daemon --config /etc/deploy-guard/deploy-guard.toml
   ```

3. When `[api]` is configured with TLS 1.3 certificates and `allowed_clients`
   (`agent` or `operator`), inspect state over mTLS (write endpoints are not
   part of this server):

   ```sh
   deploy-guard status --addr 127.0.0.1:8443 \
     --cert /etc/deploy-guard/tls/op.crt \
     --key /etc/deploy-guard/tls/op.key \
     --ca /etc/deploy-guard/tls/ca.crt --json
   deploy-guard queue --addr 127.0.0.1:8443 \
     --cert /etc/deploy-guard/tls/op.crt \
     --key /etc/deploy-guard/tls/op.key \
     --ca /etc/deploy-guard/tls/ca.crt --json
   deploy-guard delivery --addr 127.0.0.1:8443 \
     --cert /etc/deploy-guard/tls/op.crt \
     --key /etc/deploy-guard/tls/op.key \
     --ca /etc/deploy-guard/tls/ca.crt --json
   ```

   An `agent` certificate sees only its own active `request_callers` entries on
   `queue`, redacted IDs on `status`, and `403` on `/v1/decisions` and
   `/v1/delivery`. Missing or untrusted certificates fail closed at TLS
   handshake.

4. Switching a target from `mode = "shadow"` to `mode = "execute"` requires a
   configuration change and daemon restart and does not replay prior shadow
   decisions.

## Documentation

- [Architecture (planned design)](docs/architecture.md)
- [Why we do it (decision ledger)](docs/decisions/WHY-WE-DO-IT.md)
- [Why we won't do it (decision ledger)](docs/decisions/WHY-WE-WONT-DO-IT.md)
- [Example configuration](examples/deploy-guard.example.toml)
- [Agent skill stub](skills/deploy-guard/SKILL.md)
- [Contributing](CONTRIBUTING.md)
- [Security policy and non-claims](SECURITY.md)
- [Code of conduct](CODE_OF_CONDUCT.md)
- [License (Apache-2.0)](LICENSE)
