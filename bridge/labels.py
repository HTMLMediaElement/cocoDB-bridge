"""GitHub label spec: orthogonal dimensions, synonym guard, parent inheritance.

Pure logic, no agent step. The label set is the one the user fixed on Issue #53:

- ``proj:<workspace path segment>``   project dimension, from the workspace path
- ``branch:<branch fragment>``        branch/product dimension, from the branch name
- ``type:<kind>``                     type dimension (``sa-dev``, ``review``, ``regression``)

Every dimension has one prefix, so dimensions cannot be confused with each other,
and label names keep the user's spelling after the prefix (``proj:VM_dev`` is
accepted). Case, separator and alias normalization is used only for *comparison*,
never for naming.
"""

import json
import re

from bridge import issue_tree

DIMENSIONS = ("proj", "branch", "type")

DEFAULT_TYPES = ("sa-dev", "review", "regression")

# User-visible spelling is preserved; this table only steers comparison.
# Keys are the raw values an owner, a workspace path or a task directory may show.
ALIASES = {
    "proj": {
        "vm-dev": "VM_dev",
        "vmdev": "VM_dev",
        "vm_dev": "VM_dev",
        "vm-dev-docker": "VM_dev_docker",
        "agents-db-refine": "agentsdb-refine",
        "agentsdb": "agentsdb-refine",
        "opencode": "openclaw",
        "onekvm": "one-kvm",
        "qemuxen": "qemu-xen",
    },
    "branch": {},
    "type": {},
}

ALIAS_KEYS = {dimension: {re.sub(r"[^a-z0-9]+", "-", str(alias).lower()).strip("-"): value
                          for alias, value in table.items()}
              for dimension, table in ALIASES.items()}

DEFAULT_GITHUB_LABELS = (
    "bug", "documentation", "duplicate", "enhancement", "good first issue",
    "help wanted", "invalid", "question", "wontfix", "accessibility",
)


def normalize(value, dimension=None):
    """Comparison key: alias-resolved, case-folded, separators run together."""
    key = re.sub(r"[^a-z0-9]+", "-", str(value).lower()).strip("-")
    resolved = ALIAS_KEYS.get(dimension, {}).get(key)
    resolved = resolved if resolved is not None else value
    return re.sub(r"[^a-z0-9]+", "-", str(resolved).lower()).strip("-")


def split(label):
    """(dimension, value) for a dimensioned label, else (None, label)."""
    prefix, sep, value = str(label).partition(":")
    return (prefix, value) if sep and prefix in DIMENSIONS and value else (None, str(label))


def comparable(label):
    """Semantic identity of a label: dimensions and values are compared separately."""
    dimension, value = split(label)
    return f"{dimension or ''}:{normalize(value, dimension)}"


def _workspace_segments(path):
    segments = [re.sub(r"[^A-Za-z0-9._-]", "", part).strip("._-")
                for part in re.split(r"[\\/]+", str(path or ""))]
    return [part for part in segments if part]


def _is_work_instance(path):
    segments = _workspace_segments(path)
    return len(segments) > 1 and segments[-2] == "work"


def project_of(workspace=None, declared=None):
    """Workspace path segment, or the Owner's declared project when no path is given."""
    # A SuperAgent ``work/<ticket>`` path names no product: the ticket directory is an
    # instance id, so the declared project fills that dimension instead.
    if _is_work_instance(workspace):
        declared = str(declared or "").strip()
        return declared or None
    segments = _workspace_segments(workspace)
    return segments[-1] if segments else (str(declared).strip() if declared else None)


ROLE_SEGMENTS = {"agent", "fix", "feature", "feat", "bugfix", "hotfix", "main", "master",
                 "bot", "dev", "release"}


def branch_of(name):
    """Representative fragment of a branch name.

    Role segments (``agent``, ``fix``, ``feature``) and issue numbers are not
    products: ``fix/swdev608620-legacy-rate-limit`` → ``swdev608620-legacy-rate-limit``,
    ``agent/<slug>-<ticket>`` → ``<slug>``.
    """
    text = str(name or "").strip()
    if not text:
        return None
    parts = [part for part in re.split(r"[/]+", text) if part.strip("-._")]
    parts = [part for part in parts if part.lower() not in ROLE_SEGMENTS] or parts
    text = parts[0] if parts else ""
    text = re.sub(r"[-_.]?(issue|i)[0-9]+$", "", text)
    text = re.sub(r"^[0-9a-f]{12,}", "", text)  # ticket hashes are instances, not products
    text = re.sub(r"[-_.][0-9a-f]{12}$", "", text)  # trailing ticket hash
    return text.strip("-._") or None


def label_for(dimension, value):
    """Full label name with the one prefix of its dimension, or None when empty."""
    if dimension not in DIMENSIONS or not value:
        return None
    value = re.sub(r"\s+", "-", str(value).strip()).strip("-")
    return f"{dimension}:{value}" if value else None


def compose(project=None, branch=None, kind=None, *, workspace=None, declared=None):
    """The ordered label list for one Issue; empty dimensions are omitted.

    A workspace path and a declared project both feed ``proj``; the path wins because
    it is the observable fact, and the declaration covers tasks with no workspace.
    """
    values = (("proj", project_of(workspace=workspace, declared=project or declared)),
              ("branch", branch_of(branch)), ("type", kind))
    return [label for label in (label_for(dimension, value) for dimension, value in values)
            if label]


def plan(desired, existing):
    """Label writes needed to reach every desired label.

    A synonym twin is reused, never doubled.

    Returns ``creates`` (labels absent from GitHub by meaning and by name),
    ``adds`` (per Issue labels to attach) and ``conflicts`` (a desired label that
    already exists under another spelling and is attached as-is).
    """
    by_meaning = {comparable(label): label for label in existing}
    by_name = {normalize(label): label for label in existing}
    creates, adds, clashes = [], {}, []
    for issue in sorted(desired):
        for label in desired[issue]:
            same = by_meaning.get(comparable(label))
            twin = by_name.get(normalize(label))
            if same is not None and same != label:
                # Semantically equal; keep the spelling GitHub already has.
                clashes.append({"issue": issue, "wanted": label, "existing": same})
                adds.setdefault(issue, []).append(same)
            elif same is None and twin is not None:
                # Same normalized name, different meaning: creating it would fail or
                # silently attach the existing label, so nothing is created or added.
                clashes.append({"issue": issue, "wanted": label, "existing": twin})
            elif same is None:
                creates.append(label)
                by_meaning[comparable(label)] = label
                by_name[normalize(label)] = label
                adds.setdefault(issue, []).append(label)
            else:
                adds.setdefault(issue, []).append(label)
    return {"creates": sorted(set(creates)), "adds": adds, "conflicts": clashes}


def stale_defaults(existing, keep=()):
    """GitHub's stock starter labels that the repository never uses."""
    keep = {str(item).lower() for item in keep}
    return sorted(label for label in existing
                  if label.lower() in DEFAULT_GITHUB_LABELS and label.lower() not in keep)


def mapping_markdown(desired, existing, issue_titles=None):
    """Review table for the signed brief: Issue → labels, plus the create list."""
    titles = issue_titles or {}
    created = plan(desired, existing)
    lines = ["| Issue | 标签 |", "|---|---|"]
    for issue in sorted(desired):
        shown = " ".join(f"`{label}`" for label in desired[issue])
        title = titles.get(issue)
        lines.append(f"| #{issue} {title or ''} | {shown} |".rstrip())
    lines.append("")
    lines.append("新建标签：" + ("、".join(f"`{label}`" for label in created["creates"]) or "无"))
    if created["conflicts"]:
        lines.append("")
        lines.append("同义冲突（不新建，沿用已有拼写）：")
        for item in created["conflicts"]:
            lines.append(f"- #{item['issue']}：期望 `{item['wanted']}`，已有 `{item['existing']}`")
    return "\n".join(lines)


def summary(desired, existing):
    """Machine-readable record published with the brief, so a rerun stays auditable."""
    return json.dumps({"spec": "proj/branch/type", "issues": desired, "existing": sorted(existing)},
                      ensure_ascii=False, sort_keys=True)


def issue_labels(repo, number, runner=None):
    """Label names on one Issue, read through the bridge's GitHub command."""
    payload = issue_tree.api(f"repos/{repo}/issues/{number}", runner=runner)
    return sorted(str(label["name"]) for label in payload.get("labels") or [])


def repository_labels(repo, runner=None):
    payload = issue_tree.api(f"repos/{repo}/labels", paginate=True, runner=runner)
    return sorted(str(label["name"]) for label in issue_tree.pages(payload))


def apply(repo, desired, existing, runner=None, dry_run=False):
    """Create the missing labels, then attach every planned label to its Issue.

    Writes only the labels the plan names, one call per Issue, and never removes a
    label: removal is the briefed, separately confirmed cleanup step.
    """
    created = plan(desired, existing)
    if dry_run:
        return {"status": "dry-run", **created, "attached": {}}
    for label in created["creates"]:
        issue_tree.api(f"repos/{repo}/labels", "POST", {"name": label}, runner=runner)
    attached = {}
    for issue, names in created["adds"].items():
        issue_tree.api(f"repos/{repo}/issues/{issue}/labels", "POST", {"labels": names},
                       runner=runner)
        attached[issue] = names
    return {"status": "applied", "created": created["creates"], "attached": attached,
            "conflicts": created["conflicts"]}


def inherit(parent_labels, project=None, branch=None, kind=None):
    """Label set a new child Issue gets: the parent's labels plus its own dimensions.

    Child-specific labels come last, so a child's own project or type replaces a
    parent value in the same dimension while unrelated dimensions are inherited.
    """
    own = compose(project=project, branch=branch, kind=kind)
    dimensions = {split(label)[0]: label for label in own}
    inherited = [label for label in parent_labels if split(label)[0] not in dimensions]
    return inherited + own


def attach(repo, number, names, runner=None):
    """Attach the inherited label set to a newly created child Issue."""
    if names:
        issue_tree.api(f"repos/{repo}/issues/{number}/labels", "POST", {"labels": list(names)},
                       runner=runner)
    return list(names)
