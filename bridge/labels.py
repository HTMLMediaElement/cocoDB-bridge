"""Issue label spec: three orthogonal prefixed dimensions, a synonym guard, inheritance.

Pure script, no agent step. The dimensions come from HTMLMediaElement/cocoDB#53:

- ``proj:<segment>``  project: a workspace path segment (``soft``, ``VM_dev``, ``qemu-xen``)
- ``branch:<token>``  product token found in a branch name (``vas``, ``vas3``)
- ``type:<kind>``     one of ``TYPES``

The spelling after the prefix is kept as given. Case, separators and ``ALIASES`` only
steer comparison, so a label that means the same as an existing one is reused and never
created twice. GitHub keeps every label ever created in the repository label list, so
comparing against that list also covers the labels of earlier, closed tasks.
"""

import json
import re

from bridge import issue_tree

DIMENSIONS = ("proj", "branch", "type")
TYPES = ("sa-dev", "review", "regression", "ops")
COLORS = {"proj": "1d76db", "branch": "5319e7", "type": "fbca04"}
MAX_NAME = 50  # GitHub rejects longer label names

# Comparison only: the key on the left compares equal to the spelling on the right.
ALIASES = {"proj": {"vmdev": "VM_dev", "qemuxen": "qemu-xen"}, "branch": {}, "type": {}}

# A branch name carries one product token among vendor, stage, date and ticket noise:
# amd-temp-vas-staging -> vas, cosdb-vas3-dom0-20261023 -> vas3, auto-vas2.0 -> vas2.
PRODUCT = re.compile(r"(?<![a-z0-9])(vas[0-9]*|ecarx|eap)(?![a-z])")

# Path segments that hold instances or worktrees rather than name a project.
CONTAINERS = {"work", "worktrees", "owner", "worker", "tmp", "~"}
INSTANCE = re.compile(r"[0-9a-f]{12,}|[0-9]+")

GITHUB_DEFAULTS = ("accessibility", "bug", "documentation", "duplicate", "enhancement",
                   "good first issue", "help wanted", "invalid", "question", "wontfix")


def key(value):
    return re.sub(r"[^a-z0-9]+", "-", str(value).lower()).strip("-")


ALIAS_KEYS = {dimension: {key(alias): value for alias, value in table.items()}
              for dimension, table in ALIASES.items()}


def normalize(value, dimension=None):
    """Comparison key of a value: alias-resolved, case-folded, separators unified."""
    alias = ALIAS_KEYS.get(dimension, {}).get(key(value))
    return key(alias if alias is not None else value)


def split(label):
    """(dimension, value) for a dimensioned label, else (None, label)."""
    prefix, sep, value = str(label).partition(":")
    return (prefix, value) if sep and prefix in DIMENSIONS and value else (None, str(label))


def comparable(label):
    dimension, value = split(label)
    return f"{dimension or ''}:{normalize(value, dimension)}"


def check(label):
    """Return ``label`` if it is a well-formed dimensioned label, else raise ValueError."""
    if not isinstance(label, str):
        raise ValueError("label must be a string")
    dimension, value = split(label)
    if dimension is None or not value.strip() or re.search(r"\s", value):
        raise ValueError(f"label must be proj:, branch: or type: plus a value: {label}")
    if dimension == "type" and value not in TYPES:
        raise ValueError(f"unknown label type: {value}")
    if len(label) > MAX_NAME:
        raise ValueError(f"label is longer than {MAX_NAME} characters: {label}")
    return label


def project_of(workspace):
    """Nearest workspace path segment that names a project, walking up from the leaf.

    Ticket hashes, numbers and worktree containers are skipped, so an Owner worktree
    ``/home/u/soft/cocodb-worktrees/owner/<ticket>`` yields ``soft``. The home directory
    and the user name never name a project.
    """
    parts = [part for part in re.split(r"[\\/]+", str(workspace or "")) if part not in ("", ".")]
    if parts[:1] == ["home"]:
        parts = parts[2:]
    elif parts[:1] == ["root"]:
        parts = parts[1:]
    for part in reversed(parts):
        lowered = part.lower()
        if not (INSTANCE.fullmatch(lowered) or lowered in CONTAINERS
                or lowered.endswith("-worktrees") or part.startswith(".")):
            return part
    return None


def branch_of(name):
    """Product token of a branch name, or None when it names no known product."""
    found = PRODUCT.search(str(name or "").lower())
    return found[1] if found else None


def compose(workspace=None, branch=None, kind=None):
    """The child's own labels; an empty dimension adds nothing. Raises on a bad value."""
    values = (("proj", project_of(workspace)), ("branch", branch_of(branch)), ("type", kind))
    return [check(dimension + ":" + re.sub(r"\s+", "-", value.strip()))
            for dimension, value in values if value and value.strip()]


def load_mapping(text):
    """``{"<issue>": ["proj:…", …]}`` → {issue: [label]}; every label is checked."""
    try:
        data = json.loads(text)
    except ValueError:
        raise ValueError("label mapping is not JSON") from None
    if not isinstance(data, dict) or not all(isinstance(names, list) for names in data.values()):
        raise ValueError("label mapping must be a JSON object of issue → label list")
    mapping = {}
    for issue, names in data.items():
        if not str(issue).isdigit() or int(issue) <= 0:
            raise ValueError(f"label mapping key is not an Issue number: {issue}")
        mapping[int(issue)] = [check(name) for name in names]
    return mapping


def inherit(parent_labels, own):
    """Parent labels, minus the dimensions the child sets itself, then the child's own."""
    dimensions = {split(label)[0] for label in own}
    return [label for label in parent_labels if split(label)[0] not in dimensions] + list(own)


def plan(desired, existing, current=None):
    """Writes needed to reach ``desired`` ({issue: [label]}) without a synonym label.

    ``creates``: labels absent from the repository by meaning and by name.
    ``adds``: per Issue, labels to attach in the repository's spelling, minus the ones
    ``current`` ({issue: [label]}) shows as attached already.
    ``conflicts``: a wanted label that matches an existing one under another spelling
    (reused) or shares its name with a label of another meaning (skipped).
    """
    by_meaning = {comparable(label): label for label in existing}
    by_name = {key(label): label for label in existing}
    creates, adds, conflicts = [], {}, []
    for issue in sorted(desired):
        attached = {name.lower() for name in (current or {}).get(issue, ())}
        names = []
        for label in desired[issue]:
            same = by_meaning.get(comparable(label))
            if same is None and key(label) in by_name:
                conflicts.append({"issue": issue, "wanted": label,
                                  "existing": by_name[key(label)], "action": "skipped"})
                continue
            if same is None:
                creates.append(label)
                by_meaning[comparable(label)] = by_name[key(label)] = same = label
            elif same != label:
                conflicts.append({"issue": issue, "wanted": label, "existing": same,
                                  "action": "reused"})
            if same.lower() not in attached and same not in names:
                names.append(same)
        if names:
            adds[issue] = names
    return {"creates": creates, "adds": adds, "conflicts": conflicts}


def stale_defaults(existing, used=()):
    """GitHub's stock labels present in the repository and attached to no listed Issue."""
    used = {str(label).lower() for label in used}
    return sorted(label for label in existing
                  if label.lower() in GITHUB_DEFAULTS and label.lower() not in used)


def brief(desired, existing, issues=None, stale=None):
    """Markdown for the signed brief: Issue → labels, creates, conflicts, stock labels.

    ``stale`` is the deletion candidate list; None means the read covered only part of
    the Issues, so no candidate list is offered.
    """
    issues = issues or {}
    current = {number: item.get("labels", []) for number, item in issues.items()}
    planned = plan(desired, existing, current)
    skipped_by_issue = {}
    for item in planned["conflicts"]:
        if item["action"] == "skipped":
            skipped_by_issue.setdefault(item["issue"], []).append(item["wanted"])

    def shown(names):
        return " ".join(f"`{name}`" for name in names) or "—"

    lines = ["| Issue | 现有标签 | 目标标签 |", "|---|---|---|"]
    for number in sorted(desired):
        title = str(issues.get(number, {}).get("title", "")).replace("|", "\\|")
        effective = list(current.get(number, []))
        for name in planned["adds"].get(number, []):
            if name not in effective:
                effective.append(name)
        target_text = shown(effective)
        skipped = skipped_by_issue.get(number, [])
        if skipped:
            omitted = " ".join(f"~~`{name}`~~(skipped)" for name in skipped)
            target_text = omitted if target_text == "—" else f"{target_text} {omitted}"
        lines.append(f"| #{number} {title}".rstrip() +
                     f" | {shown(current.get(number, []))} | {target_text} |")
    lines += ["", "新建标签：" + ("、".join(f"`{name}`" for name in planned["creates"]) or "无")]
    if planned["conflicts"]:
        lines += ["", "同义冲突（reused 沿用已有拼写；skipped 同名异义，不新建、不附加）："]
        lines += [f"- #{item['issue']}：期望 `{item['wanted']}`，已有 `{item['existing']}`"
                  f"（{item['action']}）" for item in planned["conflicts"]]
    if stale is None:
        lines += ["", "待删 GitHub 默认标签：本次只读取了部分 Issue，须用 `--state all` 或映射文件盘点。"]
    else:
        lines += ["", "待删 GitHub 默认标签（简报确认后另行删除，本工具不删除）：" +
                  ("、".join(f"`{name}`" for name in stale) or "无")]
    return "\n".join(lines)


def issue_labels(repo, number, runner=None):
    payload = issue_tree.api(f"repos/{repo}/issues/{number}", runner=runner)
    return [str(label["name"]) for label in payload.get("labels") or []]


def repository_labels(repo, runner=None):
    payload = issue_tree.api(f"repos/{repo}/labels?per_page=100", paginate=True, runner=runner)
    return [str(label["name"]) for label in issue_tree.pages(payload)]


def issue_list(repo, state="open", number=None, runner=None):
    """{number: {"title", "labels"}} for Issues; the endpoint's pull requests are dropped."""
    if number:
        items = [issue_tree.api(f"repos/{repo}/issues/{number}", runner=runner)]
    else:
        items = issue_tree.pages(issue_tree.api(f"repos/{repo}/issues?state={state}&per_page=100",
                                                paginate=True, runner=runner))
    return {int(item["number"]): {"title": item.get("title", ""),
                                  "labels": [str(label["name"]) for label in item.get("labels") or []]}
            for item in items if "pull_request" not in item}


def apply(repo, desired, existing, current=None, runner=None, dry_run=False):
    """Create the planned labels, then attach them, one call per Issue.

    Never removes a label: deleting stock labels is a separately confirmed step. A rerun
    plans against the labels GitHub then has, so an interrupted apply can be repeated.
    """
    planned = plan(desired, existing, current)
    if dry_run:
        return {"status": "dry-run", **planned}
    for label in planned["creates"]:
        issue_tree.api(f"repos/{repo}/labels", "POST",
                       {"name": label, "color": COLORS.get(split(label)[0], "ededed")}, runner=runner)
    for issue, names in planned["adds"].items():
        issue_tree.api(f"repos/{repo}/issues/{issue}/labels", "POST", {"labels": names}, runner=runner)
    return {"status": "applied", "created": planned["creates"], "attached": planned["adds"],
            "conflicts": planned["conflicts"]}


def inherit_to(repo, parent, child, own, runner=None, dry_run=False):
    """Give ``child`` its parent's labels plus ``own``; ``own`` passes the synonym guard."""
    wanted = inherit(issue_labels(repo, parent, runner=runner), own)
    if not wanted:
        return {"status": "skipped", "labels": []}
    # Parent labels exist already; only the child's own labels need the repository list.
    existing = repository_labels(repo, runner=runner) if own else wanted
    return {**apply(repo, {child: wanted}, existing, runner=runner, dry_run=dry_run),
            "labels": wanted}
