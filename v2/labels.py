"""Issue label spec for the v2 controller: three orthogonal prefixed dimensions.

The dimensions come from HTMLMediaElement/cocoDB#53, as implemented for the bridge in
``bridge/labels.py``. v2 is a separate package, so the rules are restated here rather
than imported: a label is a projection of a machine-readable field, never a model call.

- ``proj:<segment>``  project: workspace path segment (``soft``, ``VM_dev``)
- ``branch:<token>``  product token in a branch name (``vas``, ``vas3``)
- ``type:<kind>``     one of ``TYPES``

Each dimension answers one question, has one value per Issue, and can change without
moving the others. A dimension with no value adds nothing.
"""

import re

def comparable(label):
    """Stable comparison spelling, including the two project aliases."""
    dimension, sep, value = str(label).partition(":")
    if not sep or dimension not in DIMENSIONS or not value:
        dimension, value = "", str(label)
    value = re.sub(r"[^a-z0-9]+", "-", value.lower()).strip("-")
    if dimension == "proj":
        value = {"vmdev": "vm-dev", "qemuxen": "qemu-xen"}.get(value, value)
    return f"{dimension}:{value}"

DIMENSIONS = ("proj", "branch", "type")
TYPES = ("sa-dev", "review", "regression", "ops")
MAX_NAME = 50  # GitHub rejects longer label names

# A workspace under a worktrees container names its project by the segment *before* the
# container; the worktree itself is an instance, not a project. ``bridge/labels.py``
# only skips container segments, so it reports ``proj:p10-agy-capacity-fix`` for a
# worktree of that name -- the pitfall this function exists to avoid.
CONTAINERS = {"work", "worktrees", "owner", "worker", "tmp", "~"}
INSTANCE = re.compile(r"[0-9a-f]{12,}|[0-9]+")
PRODUCT = re.compile(r"(?<![a-z0-9])(vas[0-9]*|ecarx|eap)(?![a-z])")


def project_of(workspace):
    """Project segment of a workspace path, or None.

    Ticket hashes, numbers and instance containers never name a project. A path that
    passes through a worktrees container names its project by the segment before that
    container, so a worktree directory never becomes a project of its own.
    """
    parts = [part for part in re.split(r"[\\/]+", str(workspace or "")) if part not in ("", ".")]
    if parts[:1] == ["home"]:
        parts = parts[2:]
    elif parts[:1] == ["root"]:
        parts = parts[1:]
    for index in range(len(parts) - 1, -1, -1):
        if _container(parts[index]):
            parts = parts[:index]
            break
    return _named(parts)


def _container(part):
    lowered = part.lower()
    return lowered in CONTAINERS or lowered.endswith("-worktrees")


def _named(parts):
    """Nearest earlier segment that can name a project; containers are already clipped."""
    for part in reversed(parts):
        lowered = part.lower()
        if not (INSTANCE.fullmatch(lowered) or _container(part) or part.startswith(".")):
            return part
    return None


def branch_of(name):
    """Product token of a branch name, or None when it names no known product."""
    found = PRODUCT.search(str(name or "").lower())
    return found[1] if found else None


def check(label):
    """Return ``label`` when it is a well-formed dimensioned label, else raise ValueError."""
    if not isinstance(label, str):
        raise ValueError("label must be a string")
    dimension, sep, value = label.partition(":")
    if not sep or dimension not in DIMENSIONS or not value.strip():
        raise ValueError(f"label must be proj:, branch: or type: plus a value: {label}")
    if re.search(r"\s", value):
        raise ValueError(f"label value must not contain whitespace: {label}")
    if dimension == "type" and value not in TYPES:
        raise ValueError(f"unknown label type: {value}")
    if len(label) > MAX_NAME:
        raise ValueError(f"label is longer than {MAX_NAME} characters: {label}")
    return label


def compose(workspace=None, branch=None, type_label=None, parent_labels=()):
    """Project root proj/branch and the child's own fields; valid own fields override.

    The type comes only from the child's kind registry entry. Unlabelable values are
    dropped rather than retried forever.
    """
    result = {}
    for item in parent_labels or ():
        label = str(item.get("name", "") if isinstance(item, dict) else item)
        dimension = label.partition(":")[0]
        if dimension in ("proj", "branch"):
            try:
                result.setdefault(dimension, check(label))
            except ValueError:
                continue
    type_value = (type_label.removeprefix("type:")
                  if isinstance(type_label, str) and type_label.startswith("type:") else None)
    values = (("proj", project_of(workspace)), ("branch", branch_of(branch)), ("type", type_value))
    for dimension, value in values:
        if not value or not value.strip():
            continue
        try:
            result[dimension] = check(dimension + ":" + re.sub(r"\s+", "-", value.strip()))
        except ValueError:
            continue
    return [result[dimension] for dimension in DIMENSIONS if dimension in result]
