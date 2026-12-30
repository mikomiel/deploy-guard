# Security

Only the latest release and the `main` branch receive security fixes. Report
vulnerabilities in `deploy-guard` or its repository automation through
[private vulnerability reporting](https://github.com/mikomiel/deploy-guard/security/advisories/new).
Do not open a public issue or pull request for security reports. Include the
version or commit SHA, impact, and a minimal reproduction using synthetic data.
Never send live credentials, private host names, or unsanitized logs.

## Explicit non-claims

- **Not a security boundary against a root shell:** `deploy-guard` coordinates
  and orders cooperating callers. A user or process with root privileges or
  direct write access to target hosts, state directories, or driver credentials
  can bypass it entirely.
- **Not a secrets manager or sandbox:** `deploy-guard` does not replace host
  isolation, least-privilege IAM, firewalls, or secret storage.

## Planned trust boundaries

- **Transport authentication:** Coordinator and runner APIs are planned to
  require mutual TLS (mTLS) with distinct caller, runner, and operator client
  identities.
- **Driver isolation:** The planned `deploy-guard-driver.v1` interface will
  treat caller parameters as untrusted data and execute only explicitly
  configured driver binaries by absolute path.
- **Fail-closed coordination:** When lease state, write-ahead log (WAL)
  integrity, or required drift checks cannot be verified, the coordinator will
  refuse new deployments instead of running degraded.
- **Break-glass auditability:** Break-glass overrides are planned to be
  explicit, time-bounded, identity-attributed, and recorded permanently in the
  append-only ledger.
- **Synthetic reports:** Use synthetic paths (such as `/var/lib/deploy-guard`),
  domains (such as `example.test`), and fabricated payloads in all issues, pull
  requests, and tests.
