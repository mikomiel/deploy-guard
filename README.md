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
