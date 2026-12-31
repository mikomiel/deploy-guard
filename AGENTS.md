# Working on deploy-guard

Read [README.md](README.md), [CONTRIBUTING.md](CONTRIBUTING.md), and
[SECURITY.md](SECURITY.md) before editing. Use one branch and one pull request
per change. Run the documented checks and report anything not tested. Use
synthetic data only (for example `/var/lib/deploy-guard` and `example.test`).
Do not copy real logs, credentials, or host settings.

Before a design change, read `docs/decisions/`. If the task conflicts with an
active entry, stop and ask the maintainer. When a change settles a new design
decision or deliberate non-goal, propose a new entry in `docs/decisions/`
rather than rewriting an existing one.

Write structured JSON output to `stdout` and diagnostics to `stderr`. Keep
untrusted caller input separate from executable paths, driver commands,
credentials, and policy checks. Do not claim `deploy-guard` enforces kernel or
root-shell isolation.

Never self-approve, bypass checks, or merge a pull request as its authoring
agent. The maintainer publishes a release by merging the Release Please pull
request. Do not create a tag, package, or release in another way.
