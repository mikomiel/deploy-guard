---
name: deploy-guard
description: Check deploy-guard CLI version and baseline runtime health; outlines planned deployment-coordination commands.
---

# deploy-guard

Use `deploy-guard` to inspect the installed binary and verify basic runtime
readiness. `deploy-guard` orders cooperating callers and is not a security
boundary against a root shell.

## Available commands (`v0.1.0`)

- `deploy-guard --version` or `deploy-guard version`: print JSON build
  metadata (`{"name":"deploy-guard","version":"..."}`).
- `deploy-guard doctor`: print a JSON baseline health check containing
  `"status":"ok"` when healthy.

## Planned roadmap

Coordinator lease acquisition, `deploy-guard-driver.v1` execution, drift
checks, append-only WAL/ledger auditing, mTLS identity enforcement, and
time-bounded break-glass overrides are planned for future releases. See
`docs/architecture.md`.

## Safety rules

- Use synthetic paths and domains (such as `/var/lib/deploy-guard` and
  `example.test`) in bug reports, examples, and tests.
- Never embed credentials or private host details in CLI arguments or examples.
- Do not claim planned commands are available until implemented in the
  installed version.
