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

# Comparison (case, separators, aliases) is the bridge's spec, imported rather than
# re-implemented: a copy would drift and then silently skip or twin a real label.
from bridge.labels import key, normalize

DIMENSIONS = ("proj", "branch", "type")
TYPES = ("sa-dev", "review", "regression", "ops")
MAX_NAME = 50  # GitHub rejects longer label names

# kind -> type. Only kinds whose work is a delivery get a type; an advisor is consulted
# and a manually attached session is a human's, so neither claims a delivery type.
# ``ops`` was added by the maintainer's decision on cocoDB#95: operations work is its
# own delivery type, not a variety of ``sa-dev``.
KIND_TYPES = {"worktree_coder": "sa-dev", "cross_reviewer": "review", "host_ops": "ops"}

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


def type_of(kind):
    """Delivery type of a registered kind, or None when the kind has no type."""
    return KIND_TYPES.get(kind)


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


def compose(workspace=None, branch=None, kind=None):
    """The labels a child earns from its own fields; an empty dimension adds nothing.

    A value that cannot form a legal label is dropped rather than raised: a field that
    will never become valid must not leave the child operation retrying forever.
    """
    values = (("proj", project_of(workspace)), ("branch", branch_of(branch)), ("type", type_of(kind)))
    result = []
    for dimension, value in values:
        if not value or not value.strip():
            continue
        try:
            result.append(check(dimension + ":" + re.sub(r"\s+", "-", value.strip())))
        except ValueError:
            continue
    return result
