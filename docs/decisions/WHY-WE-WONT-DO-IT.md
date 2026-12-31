# Why we won't do it

This file records what deploy-guard deliberately does not do.
Read before changing a decision. Counterpart: [Why we do it](WHY-WE-DO-IT.md).
An agent proposes an entry and the maintainer decides.
Never rewrite an entry: supersede it with a new one.
"Planned" means the decision is made and the code is not built yet.

## WONT-001: Not a security boundary against root

- **Status:** active, 2026-12-30
- **Decision:** deploy-guard only orders cooperating deployment callers. It does not
  claim to stop a root shell or direct host access, and is not a sandbox or a secrets
  manager.
- **Why:** A user with root, or with write access to target hosts, state directories or
  driver credentials, can bypass it entirely.
- **Rejected:** not recorded
- **Evidence:** [SECURITY.md](../../SECURITY.md#explicit-non-claims),
  [README](../../README.md), pull request #10
- **Revisit when:** not recorded

## WONT-002: No external message broker for queue state

- **Status:** active, 2026-12-30
- **Decision:** Do not store queue, reservation, or hold state in Redis/Valkey, RabbitMQ, or NATS.
- **Why:** Extra failure domain and at-least-once redelivery semantics fit poorly with non-idempotent deploys.
- **Rejected:** External queue brokers (`WHY-002`).
- **Evidence:** [schema.go](../../internal/store/schema.go), PR #19; issue #2; `WHY-002`.
- **Revisit when:** A measured workload cannot be served by PostgreSQL or SQLite transactions.

## WONT-003: No TTL-expiring resource reservations

- **Status:** active, 2026-12-30
- **Decision:** Reservations never expire on a TTL timer or missed heartbeat; only observation, reconcile, or operator override releases them. The unused bootstrap `examples/deploy-guard.example.yaml` still carries a stale `lease_ttl: 10m` field pending removal.
- **Why:** Timer expiry lets a second deploy overlap a slow or paused live run.
- **Rejected:** Lease TTLs and heartbeat auto-release (`WHY-004`).
- **Evidence:** [types.go](../../internal/contract/types.go), [claim.go](../../internal/store/claim.go), [store/reconcile.go](../../internal/store/reconcile.go), PRs #14, #23, #25; `WHY-004`.
- **Revisit when:** Never weaken this.

## WONT-004: No automatic retry of uncertain requests

- **Status:** active, 2026-12-30
- **Decision:** Never auto-retry `uncertain` requests or return started requests to `queued` after a crash or failover.
- **Why:** Unknown side effects cannot be distinguished from completed changes without read-only observation or operator action.
- **Rejected:** Auto-retry or re-queueing of uncertain or started runs (`WHY-003`, `WHY-005`).
- **Evidence:** [types.go](../../internal/contract/types.go), [reconcile.go](../../internal/wal/reconcile.go), [store/reconcile.go](../../internal/store/reconcile.go), PRs #14, #17, #25; `WHY-003`, `WHY-005`.
- **Revisit when:** Never weaken this.

## WONT-005: No green-ancestor fallback past LastDeployedSHA or around failed or held head

- **Status:** active, 2026-12-30
- **Decision:** Fallback runs only while push CI is still running on `head`; never walk past `LastDeployedSHA` or route around a failed, unavailable, or held `head`. Current `internal/policy/policy.go` enforces `HeldFailed`, `FAIL`, and non-running `UNAVAILABLE`/`NOT_RUN` refusals plus the `LastDeployedSHA` stop, but still enters fallback when `Head.Running` is `true` and `Head.Verdict` is `UNAVAILABLE`; rejecting that combination before fallback is a planned follow-up fix (not yet enforced on `main`).
- **Why:** Avoids silent rollbacks and bypassing CI or rollback holds.
- **Rejected:** Unbounded walks or fallback after `head` failure/hold (`WHY-007`).
- **Evidence:** [policy.go](../../internal/policy/policy.go), PR #26; issue #3; `WHY-007`.
- **Revisit when:** Never weaken rollback protection.

## WONT-006: No joining an already-running execution

- **Status:** active, 2026-12-30
- **Decision:** Coalesce identical callers only onto `queued` requests (when approval is not required), never onto `waiting_approval` or `running` executions. Canceling removes one caller and stops only when none remain.
- **Why:** A mid-run caller cannot assume earlier commit, parameters, or completed stages match.
- **Rejected:** Joining `running` or unapproved requests.
- **Evidence:** [store.go](../../internal/store/store.go), PR #19; issue #2.
- **Revisit when:** Never weaken this.

## WONT-007: No agent overrides of policy windows, rollbacks, running cancels or break-glass

- **Status:** active, 2026-12-30
- **Decision:** Agents cannot shorten settle bounds, bypass windows, roll back, clear holds, cancel running runs, or invoke break-glass; operator-only.
- **Why:** Callers waiving their own gates defeats those gates.
- **Rejected:** Agent-callable override, rollback, running-cancel, or break-glass controls (`WHY-010`).
- **Evidence:** [policy.go](../../internal/policy/policy.go), [SECURITY.md](../../SECURITY.md#planned-trust-boundaries), PR #26; issues #5, #8; `WHY-010`.
- **Revisit when:** Never weaken without a maintainer-approved threat-model change.

## WONT-008: No shell interpolation, PATH driver lookup or free-form CLI args over MCP

- **Status:** active, 2026-12-30
- **Decision:** Run configured drivers by absolute path only (`filepath.IsAbs`); no `sh -c`, no `PATH` lookup, and no free-form flags, extra vars, or paths in API/MCP inputs.
- **Why:** Untrusted caller text in shells, lookup paths, or flags becomes command execution.
- **Rejected:** Shell wrappers, `PATH` execution, and free-form MCP args (`WHY-006`).
- **Evidence:** [AGENTS.md](../../AGENTS.md), [SECURITY.md](../../SECURITY.md#planned-trust-boundaries), [protocol.go](../../internal/driver/protocol.go), [exec.go](../../internal/driver/exec.go), PR #20; issue #8; `WHY-006`.
- **Revisit when:** Never weaken this.

## WONT-009: No site-specific playbooks, private inventories or secrets in this repository

- **Status:** active, 2026-12-30
- **Decision:** Keep site playbooks, private inventories, real host names, and secret-manager integrations outside this repo, behind driver, manifest, and secret-provider hooks.
- **Why:** Prevents topology leaks and keeps the tool reusable.
- **Rejected:** Bundling private playbooks or secret backends in tree (`WHY-006`).
- **Evidence:** [AGENTS.md](../../AGENTS.md), [SECURITY.md](../../SECURITY.md), [check_public.py](../../scripts/check_public.py), issue #6; `WHY-006`.
- **Revisit when:** Never weaken this.

## WONT-010: No runtime coupling to pr-guard, merge-guard or an embedded approval broker

- **Status:** active, 2026-12-30
- **Decision:** Stay runtime-independent from sibling guards and verify signed external grants via a narrow port (planned, issue #8) instead of issuing approvals in-process.
- **Why:** Keeps review, merge, approval, and deploy trust boundaries separate.
- **Rejected:** In-process sibling coupling and embedded approval issuance (`WHY-010`, `WHY-013`).
- **Evidence:** [architecture.md](../architecture.md), issue #8; `WHY-010`, `WHY-013`.
- **Revisit when:** Never merge distinct trust boundaries into one service.

## WONT-011: No default-on unattended apply and no SYNCED verdict on partial or unknown drift

- **Status:** active, 2026-12-30
- **Decision:** Never default unattended apply on, and never report `SYNCED` on partial drift, unknown patterns, or probe errors (planned, issues #7, #9).
- **Why:** False `SYNCED` verdicts hide divergence and can trigger unsafe automated runs.
- **Rejected:** Default-on auto-apply; optimistic drift summaries (`WHY-012`).
- **Evidence:** [architecture.md](../architecture.md), issues #7, #9; `WHY-012`.
- **Revisit when:** Never weaken fail-closed drift reporting or default-off apply.

## WONT-012: No CGO requirement in release binaries

- **Status:** active, 2026-12-30
- **Decision:** Keep release builds `CGO_ENABLED=0` across all five targets using pure-Go `modernc.org/sqlite` and `pgx/v5`; CGO is only for `go test -race`.
- **Why:** Simpler, reproducible cross-builds and minimal container images without a C toolchain.
- **Rejected:** CGO SQLite drivers in release builds (`WHY-001`).
- **Evidence:** [Dockerfile](../../Dockerfile), [go.mod](../../go.mod), [CONTRIBUTING.md](../../CONTRIBUTING.md), [release-archives.yml](../../.github/workflows/release-archives.yml), PRs #10, #19; `WHY-001`.
- **Revisit when:** A required capability has no viable pure-Go option.

## WONT-013: No pull_request_target workflows or redirect-following forge auth

- **Status:** active, 2026-12-30
- **Decision:** Never use `pull_request_target` in workflows, and never follow HTTP redirects on authenticated forge clients (planned to merge in pull request #28).
- **Why:** Both paths can leak privileged credentials to untrusted code or hosts.
- **Rejected:** `pull_request_target` automation; default redirect following (`WHY-008`).
- **Evidence:** [check_policy.py](../../scripts/check_policy.py), [CONTRIBUTING.md](../../CONTRIBUTING.md), PRs #10, #28; `WHY-008`.
- **Revisit when:** Never weaken this.
