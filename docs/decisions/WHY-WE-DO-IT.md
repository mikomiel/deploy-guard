# Why we do it

Choices that shape deploy-guard and why. Read before changing one.
Counterpart: [Why we won't do it](WHY-WE-WONT-DO-IT.md).
An agent proposes an entry and the maintainer decides.
Never rewrite an entry: supersede it with a new one.
"Planned" means the decision is made and the code is not built yet.

## WHY-001: Single static Go binary for daemon, CLI and MCP

- **Status:** active, 2026-12-30
- **Decision:** Ship one `CGO_ENABLED=0` static Go binary (`deploy-guard`) via GitHub Releases (`SHA256SUMS` + attestations), multi-arch GHCR OCI image, and thin PyPI wheel wrapper (`mm-deploy-guard`). CLI bootstrap is in force; daemon and MCP are planned (issues #4, #5).
- **Why:** Simple cross-platform packaging and upgrades with no host runtime dependency.
- **Rejected:** Separate binaries per role; CGO in release builds (`WONT-012`).
- **Evidence:** [README.md](../../README.md), [Dockerfile](../../Dockerfile), [scripts/build_wheels.py](../../scripts/build_wheels.py), [release.yml](../../.github/workflows/release.yml), PRs #10, #11; issues #1, #5.
- **Revisit when:** A target requires a native C library with no pure-Go equivalent.

## WHY-002: PostgreSQL and SQLite durable queue instead of a message broker

- **Status:** active, 2026-12-30
- **Decision:** Store queue, callers, reservations, and rollback holds in PostgreSQL (multi-host/HA) or pure-Go SQLite (single-node) with serialized write transactions. In force in `internal/store`.
- **Why:** Claims, reservations, idempotency, and holds stay in one ACID transaction without an extra broker failure domain.
- **Rejected:** Redis/Valkey, RabbitMQ, NATS (`WONT-002`); CGO SQLite (`WONT-012`).
- **Evidence:** [schema.go](../../internal/store/schema.go), [store.go](../../internal/store/store.go), [go.mod](../../go.mod), PRs #19, #23; issue #2.
- **Revisit when:** Measured write contention exceeds a serialized database writer.

## WHY-003: Local fsynced crash-recovery WAL wins on failover

- **Status:** superseded by `WHY-017`, 2027-01-01
- **Decision:** Append SHA-256-checksummed JSONL events to a local fsynced WAL before DB commits for claim, reservation, start, uncertain, and terminal transitions. Run two-pass reconcile before claiming on startup or failover reconnect; WAL wins and started requests never return to `queued`. In force in `internal/wal` and `internal/store`.
- **Why:** Async standby failover can drop committed rows; a local journal written first prevents double execution of started deploys.
- **Rejected:** DB-only state; re-queueing started runs (`WONT-004`).
- **Evidence:** [wal.go](../../internal/wal/wal.go), [reconcile.go](../../internal/wal/reconcile.go), [claim.go](../../internal/store/claim.go), [store/reconcile.go](../../internal/store/reconcile.go), PRs #15, #17, #23, #25; issue #2.
- **Revisit when:** Never weaken this.

## WHY-004: Atomic whole-chain sorted resource reservations with no TTL

- **Status:** active, 2026-12-30
- **Decision:** Reserve all target and shared resources (e.g. `controller-venv:<host>`) atomically in canonical sorted order before start, held until terminal state with no TTL. Split contention into `BUSY_RETRYABLE` and `FOREIGN_MARKER_HELD`. Contracts in force (`internal/contract`, `internal/store`); runtime reporting implemented (`internal/api`, `cmd/deploy-guard`). The bootstrap YAML example carrying `lease_ttl` was removed by `WHY-020`.
- **Why:** Sorted locking prevents partial overlap and deadlocks; non-expiring holds stop slow runs from losing locks.
- **Rejected:** TTL/heartbeat auto-release (`WONT-003`); one generic busy code.
- **Evidence:** [types.go](../../internal/contract/types.go), [claim.go](../../internal/store/claim.go), PRs #14, #23; issues #2, #4.
- **Revisit when:** Never weaken deadlock-free locking or non-expiring holds.

## WHY-005: Non-terminal uncertain state blocks new claims until observed or overridden

- **Status:** active, 2026-12-30
- **Decision:** Keep `uncertain` non-terminal with reservations held (blocking all claims if an `uncertain` row has zero recorded reservations) until read-only `observe` reconcile or operator override. In force (`internal/contract`, `internal/store`); live-scope `observe` planned (issue #4).
- **Why:** Unknown side effects after a crash cannot be treated as failed or safe to overlap.
- **Rejected:** Auto-retrying `uncertain` (`WONT-004`); claiming while live scope ownership is unknown.
- **Evidence:** [types.go](../../internal/contract/types.go), [claim.go](../../internal/store/claim.go), [store/reconcile.go](../../internal/store/reconcile.go), PRs #14, #23, #25; issues #2, #4.
- **Revisit when:** Never weaken this.

## WHY-006: Versioned four-verb JSON driver protocol with one canonical stage order

- **Status:** active, 2026-12-30
- **Decision:** Run targets through `deploy-guard-driver.v1` (`plan`, `run`, `observe`, `stop`): JSON on `stdout`, diagnostics on `stderr`, lossless opaque `Params`, one topological `OrderStages` shared by `plan` and `run`, `filepath.IsAbs` checks, and strict exit-code/liveness checks. In force (`internal/driver`); Go runner/ledger/drift port planned (issues #6, #7).
- **Why:** Decouples coordination from target tooling, keeps plan and run order identical, and treats caller inputs as data.
- **Rejected:** Shell interpolation, `PATH` lookup (`WONT-008`); bundled playbooks (`WONT-009`).
- **Evidence:** [architecture.md](../architecture.md), [protocol.go](../../internal/driver/protocol.go), [exec.go](../../internal/driver/exec.go), PR #20; issues #3, #6, #7.
- **Revisit when:** Breaking changes require a new versioned contract.

## WHY-007: Rollback refusal latch and bounded admission policy

- **Status:** active, 2026-12-30
- **Decision:** Persist `(target_key, ref)` holds in `failed_deploys` without clearing other refs. Enforce multi-repo settle with `max_delay_seconds` cap across any dirty repo, IANA windows via embedded `time/tzdata`, and bounded green-ancestor fallback while push CI runs on `head`, stopping at `LastDeployedSHA` (see `WONT-005` for the open `Running` + `UNAVAILABLE` gap). In force (`internal/store`, `internal/policy`).
- **Why:** Continuous merges cannot starve deploys, DST cannot break windows, and failed or rolled-back refs stay blocked.
- **Rejected:** Single-repo settle clocks; host tzdata; fallback past `LastDeployedSHA` or held `head` (`WONT-005`).
- **Evidence:** [store.go](../../internal/store/store.go), [policy.go](../../internal/policy/policy.go), PRs #19, #26; issues #2, #3.
- **Revisit when:** New admission signals preserve non-bypassable rollback holds.

## WHY-008: Strictly read-only, fail-closed forge adapters

- **Status:** active, 2026-12-31
- **Decision:** Forgejo and GitHub adapters stay `GET`-only: refuse redirects, cap response size, enforce provider-specific status keys and combined-state consistency, anchor multi-page commit walks to page-1 head SHA, and return `ErrUnavailable` on multi-page check-run drift. Planned to merge in pull request #28 (issue #3).
- **Why:** Reads must never mutate forge state, leak tokens on redirects, or accept inconsistent or drifted CI verdicts.
- **Rejected:** Redirect-following auth (`WONT-013`); permissive decoding of conflicting check states.
- **Evidence:** issue #3, PR #28, [types.go](../../internal/contract/types.go).
- **Revisit when:** A new forge needs a read-only adapter under the same contract.

## WHY-009: Isolated transient execution scopes that survive daemon restarts

- **Status:** active, 2026-12-30
- **Decision:** Run work in transient systemd scopes (or isolated process groups) keyed by request ID, with per-target memory caps, optional read-only filesystem protections, and `SIGINT` masked during teardown so cleanup records terminal state. Daemon restarts reattach by request ID. Planned (issue #4).
- **Why:** Coordinator restarts must not kill or orphan active deploys, and teardown must preserve accurate state.
- **Rejected:** Child processes tied to daemon lifetime; unmasked `SIGINT` during teardown.
- **Evidence:** [architecture.md](../architecture.md), issue #4.
- **Revisit when:** A platform lacks systemd scopes and needs an equivalent supervisor.

## WHY-010: Mutual TLS identity and strict role separation between agents and operators

- **Status:** active, 2026-12-30
- **Decision:** Separate mTLS identities for daemon, runners, callers, and operators. Agents read, check, and cancel only their own queued requests; operators own overrides, rollbacks, running cancels, and break-glass. Non-routine mutating agent converges require a signed external grant bound to `(operation, sorted_hosts, tags, params_digest, commit_sha)`. Role guards in force (`internal/policy`); mTLS and grant port planned (issues #4, #5, #8).
- **Why:** Distinct identities give attribution, and bound grants stop approval reuse on modified requests.
- **Rejected:** Shared bearer tokens; agent overrides (`WONT-007`); embedded approval issuance (`WONT-010`).
- **Evidence:** [SECURITY.md](../../SECURITY.md#planned-trust-boundaries), [architecture.md](../architecture.md), [policy.go](../../internal/policy/policy.go), PR #26; issues #4, #5, #8.
- **Revisit when:** Never weaken without a maintainer-approved threat-model change.

## WHY-011: Local operator break-glass without daemon or database

- **Status:** active, 2026-12-30
- **Decision:** Provide local-only operator break-glass that checks live scopes, requires a reason, records the override locally, and works without daemon or database. Planned (issue #5).
- **Why:** Operators must recover the coordinator or database without skipping audit logs or colliding with live scopes.
- **Rejected:** Daemon-only overrides; unrecorded direct bypasses.
- **Evidence:** [architecture.md](../architecture.md), [SECURITY.md](../../SECURITY.md#planned-trust-boundaries), issue #5.
- **Revisit when:** Never drop local audit recording or live-scope checks.

## WHY-012: Opt-in unattended apply defaults off and fails closed

- **Status:** active, 2026-12-30
- **Decision:** Default unattended routine apply off. Enable only with `risk: routine`, `unattended: true`, explicit allowlist, verified drift accuracy, check-first gate, cause-keyed backoff, and operator pause/resume; partial drift or unknown patterns fail closed. Planned (issues #7, #9).
- **Why:** Auto-apply without verified drift accuracy risks repeated unintended target mutations.
- **Rejected:** Default-on unattended apply; `SYNCED` on partial or unknown drift (`WONT-011`).
- **Evidence:** [architecture.md](../architecture.md), issues #7, #9.
- **Revisit when:** Drift accuracy and check-first gating are verified for the scoped class.

## WHY-013: Shared vocabulary aligned with sibling guard tools

- **Status:** active, 2026-12-30
- **Decision:** Use closed JSON enums for outcomes (`ok`, `invalid_request`, `refused`, `canceled`, `uncertain`), verdicts (`PASS`, `FAIL`, `NOT_RUN`, `UNAVAILABLE`), contention (`BUSY_RETRYABLE`, `FOREIGN_MARKER_HELD`), and classes (`operator`, `deploy`, `converge`, `check`), while keeping runtimes decoupled (`WONT-010`). In force (`internal/contract`).
- **Why:** Consistent caller handling across tools without shared runtime failure domains.
- **Rejected:** Ad-hoc status strings; runtime coupling to sibling guards (`WONT-010`).
- **Evidence:** [types.go](../../internal/contract/types.go), PR #14; issue #2.
- **Revisit when:** New cross-caller states require a versioned contract update.

## WHY-014: Human maintainer merges code, policy and decision ledgers

- **Status:** superseded by `WHY-016`, 2027-01-01
- **Decision:** Limit `.github/merge-guard.toml` auto-merge to top-level docs/examples (`README.md`, `CHANGELOG.md`, `docs/*.md`, `examples/*.yaml`, `skills/deploy-guard/SKILL.md`). Code, build/release files, workflows, security docs, release/fork PRs, and `docs/decisions/` require a human maintainer merge after exact-head app approval and green checks. In force.
- **Why:** A human maintainer owns executable code, policy, and what the project does or refuses to do.
- **Rejected:** Broad `docs/**` auto-merge covering `docs/decisions/` or code.
- **Evidence:** [merge-guard.toml](../../.github/merge-guard.toml), [check_policy.py](../../scripts/check_policy.py), [CONTRIBUTING.md](../../CONTRIBUTING.md), PR #10.
- **Revisit when:** The maintainer explicitly changes the merge allowlist.

## WHY-015: Detached per-scope supervisor wrapped in transient systemd services

- **Status:** active, 2026-12-31
- **Decision:** Run each execution scope under a detached supervisor subprocess (`internal/scope/supervisor.go`) holding file locks, persisting `result.json`, and masking `SIGINT` during teardown. On Linux hosts with systemd, wrap the supervisor in a transient `.service` unit (`Type=exec`, `KillMode=control-group`, `StateDir`-hashed unit name, and random `OwnerToken` checked in `Description`); retain the process-group backend where systemd is unavailable. Refines `WHY-009` by using transient `.service` units instead of `.scope` units. Implemented (PRs #33, #37).
- **Why:** Process groups alone lose cgroup-wide containment and crash-time orphan detection if a supervisor dies; transient `.service` units provide deterministic cgroup teardown, cross-state-directory ownership checks, and safe reattachment without a shared daemon lifetime.
- **Rejected:** Daemon-owned child processes; transient `.scope` units without a supervisor; unhashed unit names or unchecked `systemctl stop` calls; deleting scope directories after ambiguous `systemd-run` failures.
- **Evidence:** [scope.go](../../internal/scope/scope.go), [supervisor.go](../../internal/scope/supervisor.go), [systemd.go](../../internal/scope/systemd.go), `WHY-009`, PRs #33, #37; issue #4.
- **Revisit when:** A target platform needs an equivalent cgroup or job-object supervisor backend.

## WHY-016: Human maintainer merges code, policy and decision ledgers (ExactMerge)

- **Status:** active, 2027-01-01
- **Decision:** Keep the rule of `WHY-014` under the new tool name: merge-guard is now ExactMerge, and the policy file is `.github/exactmerge.toml`. Auto-merge stays limited to `README.md`, `CHANGELOG.md`, `docs/*.md`, `examples/*.yaml` and `skills/deploy-guard/SKILL.md`. Code, build/release files, workflows, security docs, release/fork PRs, and `docs/decisions/` require a human maintainer merge after exact-head app approval and green checks. In force.
- **Why:** The tool changed its name; the reason of `WHY-014` did not change.
- **Rejected:** The policy file under the earlier name, because ExactMerge does not read it.
- **Evidence:** [exactmerge.toml](../../.github/exactmerge.toml), [check_policy.py](../../scripts/check_policy.py), [CONTRIBUTING.md](../../CONTRIBUTING.md), PR #45.
- **Revisit when:** The maintainer explicitly changes the merge allowlist.

## WHY-017: Extend local fsynced crash-recovery WAL to pre-claim queue mutations

- **Status:** active, 2027-01-01
- **Decision:** Supersede `WHY-003` by extending the local SHA-256-checksummed, fsynced JSONL WAL to record pre-claim queue mutations (`enqueue`, `join`, `approve`, `cancel_caller`, and pre-claim terminal `supersede`/`refuse`/`expire` events) in addition to claim, reservation, start, uncertain, override, and post-claim terminal transitions. Replay and reconcile pre-claim events deterministically onto empty or lagging standbys (`ActionSyncQueue`, `ActionAdoptTerminal`, caller sync, FIFO `created_seq` ordering, and `not_before` preservation) while keeping `enqueued` resources strictly separate from lock `reservations`.
- **Why:** Under `WHY-003`, pre-claim mutations lived only in the database, so failover to an async lagging standby could silently drop an acknowledged enqueue or execute a queued request whose final caller cancellation had already returned success.
- **Rejected:** Rewriting `WHY-003` in place; leaving pre-claim queue mutations DB-only; treating `enqueue` resources as active reservations.
- **Evidence:** [wal.go](../../internal/wal/wal.go), [reconcile.go](../../internal/wal/reconcile.go), [store.go](../../internal/store/store.go), [claim.go](../../internal/store/claim.go), [store/reconcile.go](../../internal/store/reconcile.go); `WHY-003`, issue #4.
- **Revisit when:** Never weaken WAL-first durability for acknowledged queue or lifecycle mutations.

## WHY-018: Reserve rollback refusal latch for failed deploys and explicit rollbacks

- **Status:** active, 2027-01-01
- **Decision:** Refine `WHY-007` so the coordinator records `(target_key, ref)` holds in `failed_deploys` only for `failed` deploys and explicit rollbacks. `partial` deploy completions preserve `unresolved_plans` without latching `failed_deploys`, allowing the same commit to retry once a transient optional target or post-deploy effect recovers.
- **Why:** Latching `partial` outcomes blocks catch-up retries for the same commit when core rollout already succeeded and only an optional host or post-deploy obligation remained incomplete. Reporting target-level `active_ref`, `incomplete_hosts`, and `owed_effects` keeps partial rollout state visible without presenting the older commit as active.
- **Rejected:** Latching `failed_deploys` on `partial` completions; dropping `unresolved_plans` on retry; rewriting `WHY-007` in place.
- **Evidence:** [coordinator.go](../../internal/daemon/coordinator.go), [coordinator_test.go](../../internal/daemon/coordinator_test.go), [delivery.go](../../internal/delivery/delivery.go); `WHY-007`, issue #4.
- **Revisit when:** A target policy explicitly requires blocking same-ref retries on specific partial failure classes.

## WHY-019: Temporary auto-merge of product code until v0.2.0

- **Status:** retired (removed ahead of `v0.2.0` release), 2027-01-02
- **Decision:** Make a time-limited exception to `WHY-016`: `cmd/**`, `internal/**` and `examples/*.toml` are eligible for automatic merge after green required checks and an exact-head app approval. Build and release files, workflows, scripts, `go.mod`, policy, security documents, `docs/decisions/`, release PRs and fork PRs still require a human maintainer merge. The change that removes the exception restores the `WHY-016` list.
- **Why:** The first runnable daemon path is many small code changes, and a human merge of each one stalls the work. A release still needs a maintainer merge of the release PR.
- **Rejected:** A permanent exception; auto-merge of `scripts/**`, `.github/**` or `go.mod`, which control the checks and the dependencies.
- **Evidence:** [exactmerge.toml](../../.github/exactmerge.toml), [check_policy.py](../../scripts/check_policy.py), [CONTRIBUTING.md](../../CONTRIBUTING.md); `WHY-016`.
- **Revisit when:** The `v0.2.0` release is due. The release pull request fails the policy check until the exception is removed.

## WHY-020: Strict TOML configuration with file-only secrets

- **Status:** active, 2027-01-01
- **Decision:** Use TOML (via pure-Go `github.com/pelletier/go-toml/v2` `v2.4.3`) for daemon configuration, with `DisallowUnknownFields()` enabled so unknown keys fail closed by naming the key and position without printing values. Require absolute paths and reference secrets only through `*_file` paths (never inline values). Describe only implemented keys in `examples/deploy-guard.example.toml`, replacing the unimplemented bootstrap YAML example (and resolving the pending `examples/deploy-guard.example.yaml` `lease_ttl` removal noted in `WHY-004` and `WONT-003`). (`WHY-019` is reserved by the temporary auto-merge exception PR #56.)
- **Why:** Unknown keys and silent inline secrets cause misconfiguration and credential exposure. `go-toml/v2` is pure Go (`WONT-012`), has zero transitive runtime dependencies, and exposes structured `StrictMissingError` keys/positions without dumping raw document text.
- **Rejected:** Retaining the unimplemented YAML example; permitting unknown keys; inline DSNs or tokens in configuration.
- **Evidence:** [config.go](../../internal/config/config.go), [config_test.go](../../internal/config/config_test.go), [deploy-guard.example.toml](../../examples/deploy-guard.example.toml), issue #57.
- **Revisit when:** A new configuration schema version requires breaking changes (`version` > 1).

## WHY-021: Explicit empty stages array signals no work on plan

- **Status:** active, 2027-01-02
- **Decision:** Enforce in `deploy-guard-driver.v1` `VerbPlan` validation (`internal/driver/protocol.go`) that `outcome: "ok"` requires an explicit JSON `stages` array. `stages: []` means no work to enqueue (skip with a decision record; never mark anything delivered). An absent or `null` `stages` member on `outcome: "ok"` is rejected as an invalid response. Keep the protocol name at `deploy-guard-driver.v1` without bumping to `v2`.
- **Why:** Treating omitted `stages` as "no work" lets a buggy driver silently skip deployments forever without failing. Keeping validation in `internal/driver/protocol.go` gives every caller one owner, and no `v2` bump is needed because tag `v0.1.0` had no `internal/driver` package (`cmd/deploy-guard` imported only `internal/buildinfo`) and documented `deploy-guard-driver.v1` as planned, so no released binary ever accepted absent or `null` `stages`.
- **Rejected:** Treating absent or `null` `stages` as no work; bumping the unreleased protocol to `v2`; enforcing the rule only in trigger callers; adding a separate `no_work` field to `driver.Response`.
- **Evidence:** [protocol.go](../../internal/driver/protocol.go), [driver_test.go](../../internal/driver/driver_test.go), [triggers.go](../../internal/daemon/triggers.go), issue #60.
- **Revisit when:** A future protocol version introduces explicit structured plan dispositions.
