"""Offline consumer contract for the pinned ExactMerge checkout."""

import json
import re
import sys
from dataclasses import replace
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / ".policy-engine"))
from exactmerge import policy
from exactmerge.cli import read_policy

rules = read_policy(".github/exactmerge.toml")
assert rules.repository == "mikomiel/deploy-guard" and rules.base_branch == "main"
assert rules.reviewer_id == 351676210
assert rules.reviewer_login == "ecomwizards-gandalf[bot]"
assert rules.reviewer_type == "Bot"
assert (
    rules.require_app_approval
    and rules.require_reviewed_head
    and rules.allow_clean_refresh
    and rules.human_approval_below == "write"
    and not rules.carry_unchanged_diff
)
assert rules.gate_context == "review" and not rules.dependency_update_exemption
assert rules.required_checks == ("checks", "public-content", "dependency-review")
assert rules.review_workflow == "exactmerge-review.yml"
assert rules.merge_workflow == "exactmerge-merge.yml"

expected_ordinary = {
    "README.md",
    "CHANGELOG.md",
    "docs/*.md",
    "examples/*.yaml",
    "examples/*.toml",
    "skills/deploy-guard/SKILL.md",
    # Temporary until v0.2.0 is released (WHY-019).
    "cmd/**",
    "internal/**",
}
assert set(rules.ordinary_paths) == expected_ordinary

# WHY-019: the v0.2.0 release pull request raises this version, so its checks
# fail until the temporary entries are gone.
temporary = {"cmd/**", "internal/**", "examples/*.toml"}
version = json.loads(Path(".release-please-manifest.json").read_text())["."]
assert tuple(map(int, version.split("."))) < (0, 2, 0) or not temporary & set(
    rules.ordinary_paths
), "v0.2.0: remove the temporary merge paths of WHY-019"

for path in (
    "README.md",
    "CHANGELOG.md",
    "docs/architecture.md",
    "examples/deploy-guard.example.yaml",
    "examples/deploy-guard.example.toml",
    "skills/deploy-guard/SKILL.md",
    "cmd/deploy-guard/main.go",
    "internal/buildinfo/version.go",
):
    assert policy.ordinary(path, rules), path

for path in (
    "internals/x.go",
    "docs/decisions/WHY-WE-DO-IT.md",
    "Dockerfile",
    ".dockerignore",
    "scripts/build_wheels.py",
    "scripts/test_build_wheels.py",
    "scripts/check_policy.py",
    "scripts/check_public.py",
    ".github/exactmerge.toml",
    ".github/dependabot.yml",
    ".github/PULL_REQUEST_TEMPLATE.md",
    ".github/ISSUE_TEMPLATE/bug_report.yml",
    ".github/ISSUE_TEMPLATE/feature_request.yml",
    ".github/ISSUE_TEMPLATE/question.yml",
    ".github/ISSUE_TEMPLATE/config.yml",
    ".github/workflows/ci.yml",
    ".github/workflows/container.yml",
    ".github/workflows/release.yml",
    ".github/workflows/release-archives.yml",
    ".github/workflows/release-wheels.yml",
    ".github/workflows/release-please.yml",
    ".github/workflows/exactmerge-review.yml",
    ".github/workflows/exactmerge-merge.yml",
    ".github/workflows/exactmerge-advance.yml",
    ".github/workflows/review-relay.yml",
    ".github/workflows/fork-scan.yml",
    ".github/workflows/govulncheck.yml",
    "go.mod",
    "go.sum",
    "release-please-config.json",
    ".release-please-manifest.json",
    "AGENTS.md",
    "CONTRIBUTING.md",
    "SECURITY.md",
    "CODE_OF_CONDUCT.md",
    "LICENSE",
    "docs/nested/architecture.md",
    "examples/nested/extra.yaml",
    "examples/nested/extra.toml",
    "unknown",
):
    assert not policy.ordinary(path, rules), path

workflows = Path(".github/workflows")
for wf in sorted(workflows.iterdir()):
    if wf.suffix in (".yml", ".yaml"):
        assert "pull_request_target" not in wf.read_text(), f"pull_request_target in {wf.name}"

relay = (workflows / "review-relay.yml").read_text()
gate = (workflows / rules.review_workflow).read_text()
merger = (workflows / rules.merge_workflow).read_text()
release_wf = (workflows / "release.yml").read_text()

assert "pypi-project: mm-deploy-guard" in release_wf

assert (
    "  pull_request:\n"
    "    branches: [main]\n"
    "    types: [opened, reopened, synchronize, ready_for_review, converted_to_draft, closed, edited]"
) in relay
assert "  pull_request_review:\n    types: [submitted, edited, dismissed]" in relay
assert "    if:" not in relay
assert "permissions: {}" in relay and relay.count("permissions:") == 1
assert "uses:" not in relay and "$" not in relay and relay.count("run:") == 1
assert relay.rstrip().endswith('- run: echo "Pull request or review event received"')

assert "github.event.pull_request" not in gate
assert 'workflows: ["CI", "review relay"]' in gate and "types: [completed]" in gate
assert "  schedule:" in gate and "ref: ${{ github.event.repository.default_branch }}" in gate
assert gate.count("persist-credentials: false") == 1 and "mode: review" in gate

assert "github.event.pull_request" not in merger
assert 'workflows: ["exactmerge review"]' in merger and "types: [completed]" in merger
assert "  schedule:" in merger and "ref: ${{ github.event.repository.default_branch }}" in merger
assert merger.count("persist-credentials: false") == 1 and "mode: merge" in merger

advance = (workflows / "exactmerge-advance.yml").read_text()
assert 'workflows: ["exactmerge merge"]' in advance and "types: [completed]" in advance
assert "pull_request" not in advance and "ref: ${{ github.event.repository.default_branch }}" in advance
assert advance.count("persist-credentials: false") == 1 and "mode: advance" in advance
# The key is in an environment that only `main` can use; the token of the job only reads.
assert "      name: exactmerge-advance\n" in advance
assert "permissions:\n  contents: read\n\n" in advance and advance.count("permissions:") == 1

revision = re.compile(r"mikomiel/exactmerge(?:/(?:actions|\.github/workflows)/[\w.-]+)?@(\S+)")
engine_head = Path(".policy-engine/.git/HEAD").read_text().strip()
assert re.fullmatch(r"[0-9a-f]{40}", engine_head), engine_head
for name in (
    "ci.yml",
    "release.yml",
    "release-archives.yml",
    rules.review_workflow,
    rules.merge_workflow,
    "exactmerge-advance.yml",
    "fork-scan.yml",
):
    found = set(revision.findall((workflows / name).read_text()))
    assert found == {engine_head}, (name, found, engine_head)

head = "1" * 40
bot = {"type": "Bot", "id": 351676210, "login": "ecomwizards-gandalf[bot]"}
human = {"type": "User", "id": 7, "login": "maintainer"}


def reviews(user, sha=head, edited=None):
    return [{
        "user": user,
        "id": 1,
        "state": "APPROVED",
        "commit_id": sha,
        "submitted_at": "2025-01-02T00:00:00Z",
        "edit_state": {"body": "Reviewed-Head: " + sha, "last_edited_at": edited},
    }]


def approved(user, sha=head, edited=None, policy_rules=rules):
    rows = reviews(user, sha, edited)
    state, _ = policy.review_verdict(rows, head, "author", {7}, policy_rules, "2025-01-01T00:00:00Z")
    return state == "success"


assert approved(bot) and not approved(human)
assert not approved(bot, "2" * 40) and not approved(bot, edited="2025-01-03T00:00:00Z")
assert not approved(dict(bot, id=8)) and not approved(bot, policy_rules=replace(rules, reviewer_id=8))
assert approved(human, policy_rules=replace(rules, require_app_approval=False))

base = "2" * 40
stamp = "2025-01-01T00:00:00Z"
pr = {
    "number": 1,
    "title": "docs: clarify architecture",
    "body": "Explain deployment ordering.",
    "state": "open",
    "draft": False,
    "user": {"login": "author"},
    "base": {"ref": "main", "repo": {"full_name": rules.repository}, "sha": base},
    "head": {"sha": head, "repo": {"full_name": rules.repository}},
    "mergeable": True,
    "mergeable_state": "clean",
    "changed_files": 1,
    "reviews": reviews(bot),
    "head_committed_at": stamp,
    "base_changed_at": None,
    "final_approvers": None,
}
runs = [
    {
        "id": n,
        "name": name,
        "app": {"id": policy.ACTIONS_APP_ID},
        "head_sha": head,
        "status": "completed",
        "conclusion": "success",
    }
    for n, name in enumerate(rules.required_checks, 1)
]
statuses = [{
    "id": 1,
    "context": "review",
    "state": "success",
    "creator": {"login": "github-actions[bot]", "type": "Bot"},
}]
comparison = {
    "base_commit": {"sha": base},
    "merge_base_commit": {"sha": base},
    "status": "ahead",
    "commits": [{"sha": head, "commit": {"committer": {"date": stamp}}}],
    "files": [{"status": "modified", "filename": "docs/architecture.md"}],
}


def decision(pull=pr, checks=runs, diff=comparison):
    return policy.merge_decision(pull, pull["reviews"], checks, statuses, diff, set(), rules)


assert decision() == (True, "eligible")
assert policy.review_plan([dict(pr, reviews=[])], rules)[head][0] == "pending"

veto = dict(pr["reviews"][0], id=2, state="CHANGES_REQUESTED", submitted_at="2025-01-03T00:00:00Z")
for updated in (
    dict(pr, draft=True),
    dict(pr, reviews=[]),
    dict(pr, reviews=[*pr["reviews"], veto]),
    dict(pr, reviews=reviews(bot, "3" * 40)),
    dict(pr, reviews=reviews(bot, edited="2025-01-03T00:00:00Z")),
    dict(pr, reviews=[dict(pr["reviews"][0], state="DISMISSED")]),
):
    assert policy.review_plan([updated], rules)[head][0] != "success"
    assert not decision(updated)[0]

fork = dict(pr, head=dict(pr["head"], repo={"full_name": "someone/deploy-guard"}))
assert decision(fork) == (False, "pull_request_from_fork")

closed = dict(pr, state="closed")
assert not decision(closed)[0] and not policy.same_refs(pr, closed, rules)
assert not decision(dict(closed, state="open", reviews=[]))[0]
assert not policy.same_refs(pr, dict(pr, head={"sha": "3" * 40}), rules)
assert not policy.same_refs(pr, dict(pr, base=dict(pr["base"], sha="4" * 40)), rules)

assert decision(checks=[dict(runs[0], conclusion="failure"), *runs[1:]]) == (
    False,
    "required_check_not_success",
)

renamed = {
    "status": "renamed",
    "previous_filename": "scripts/check_policy.py",
    "filename": "docs/architecture.md",
}
assert decision(diff=dict(comparison, files=[renamed])) == (False, "sensitive_paths")

mixed = [*comparison["files"], {"status": "modified", "filename": ".github/exactmerge.toml"}]
assert decision(dict(pr, changed_files=2), diff=dict(comparison, files=mixed)) == (
    False,
    "sensitive_paths",
)

print("Review policy checks passed")
