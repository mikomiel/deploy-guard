# Why we won't do it

This file records what deploy-guard deliberately does not do.
An agent proposes an entry and the maintainer decides.
An entry is never rewritten: a new entry supersedes it.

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
