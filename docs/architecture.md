# Architecture

> **Status:** This document describes the planned architecture for
> `deploy-guard`. The `v0.1.0` release only implements the `version` /
> `--version` and `doctor` CLI commands and establishes the release pipeline.

`deploy-guard` orders cooperating deployment callers against shared targets so
concurrent runs do not clobber state, lose audit history, or skip preflight
checks. It is **not** a security boundary against a root shell or direct host
mutation.

## Planned components

1. **Coordinator**
   - Serializes deployment requests per target scope using leases and queues.
   - Enforces concurrency limits, maintenance windows, and freeze states.
   - Exposes an mTLS-authenticated API for CLI clients, automation, and runners.

2. **Write-ahead log (WAL) and ledger**
   - Records requested plans, lease transitions, approvals, outcomes, and
     break-glass overrides in `/var/lib/deploy-guard` before side effects run.
   - Supports crash recovery and append-only post-run auditing.
   - Fails closed if the WAL or ledger cannot be read or verified.

3. **Runner and `deploy-guard-driver.v1` protocol**
   - Executes target changes through explicit, operator-configured driver
     binaries speaking the versioned `deploy-guard-driver.v1` JSON protocol.
   - Separates structured protocol output on `stdout` from diagnostics on
     `stderr`.
   - Passes caller metadata as data, never as shell command fragments.

4. **Drift detection**
   - Invokes driver read-only drift checks before applying a change or on a
     schedule to flag out-of-band modifications.
   - Blocks overlapping applies when unexpected drift is detected unless an
     explicit policy permits reconciliation.

5. **Mutual TLS (mTLS) identity**
   - Separates coordinator server, runner, caller, and operator certificates.
   - Attributes every lease, ledger record, and break-glass action to a
     verified certificate identity.

6. **Break-glass overrides**
   - Allows an authorized operator identity to issue a time-bounded,
     reason-tagged override during emergencies.
   - Never deletes or bypasses ledger recording; every override remains
     auditable after recovery.

## High-level flow

```text
caller --mTLS--> coordinator --WAL/lease--> ledger (/var/lib/deploy-guard)
                      |
                      +--mTLS--> runner --deploy-guard-driver.v1--> target
```

## Current `v0.1.0` scope

- `deploy-guard --version` / `deploy-guard version`: JSON build metadata.
- `deploy-guard doctor`: JSON baseline environment check.
- Release packaging: Go archives, Python wheel (`mm-deploy-guard`), and
  multi-arch container image (`ghcr.io/mikomiel/deploy-guard`).
