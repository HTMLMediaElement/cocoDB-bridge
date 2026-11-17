"""Repair only cocoDB-bot Issue bodies/comments; dry-run unless requested."""

import argparse
import difflib
import json
import sys

from bridge import issue_tree, markdown, message

REPO = "HTMLMediaElement/cocoDB"
BOT = "cocodb-bot"


def _bot(item):
    return ((item.get("user") or {}).get("login") or "").casefold() == BOT


def _snippets(before, after):
    """Report just the changed fragments, with bounded surrounding context."""
    changes = []
    for tag, a, b, c, d in difflib.SequenceMatcher(None, before, after).get_opcodes():
        if tag != "equal":
            changes.append({"before": before[max(0, a - 60):b + 60],
                            "after": after[max(0, c - 60):d + 60]})
    return changes


def _repair(item, issue, comment, apply, runner):
    if not _bot(item):
        return None
    original = item.get("body") or ""
    signed = message.MARKER_HEAD in original
    marker = message.MARKER.fullmatch(original.rstrip()) if signed else None
    body = marker[1] if marker else original
    guarded = markdown.guarded(body)
    if body == guarded:
        return None
    ident = item["id"] if comment else issue
    result = {"kind": "comment" if comment else "issue", "id": ident,
              "issue": issue, "signed": signed, "status": "planned",
              "changes": _snippets(body, guarded)}
    if signed and (marker is None or not message.verify(original)["valid"]):
        result.update(status="skipped", reason="invalid signature; cannot safely resign")
        return result
    if not apply:
        return result
    endpoint = (f"repos/{REPO}/issues/comments/{ident}" if comment
                else f"repos/{REPO}/issues/{issue}")
    # Do not overwrite an intervening edit or a changed author.
    current = issue_tree.api(endpoint, runner=runner)
    if not _bot(current) or (current.get("body") or "") != original:
        result.update(status="skipped", reason="author or body changed since scan")
        return result
    if signed:
        message.resign(REPO, guarded, comment_id=ident if comment else None,
                       issue=None if comment else issue, runner=runner)
    else:
        issue_tree.api(endpoint, "PATCH", {"body": guarded}, runner=runner)
    result["status"] = "updated"
    return result


def run(apply=False, runner=None):
    """Scan open/closed Issues and their comments using an injectable gh runner."""
    changes = []
    issues = issue_tree.pages(issue_tree.api(
        f"repos/{REPO}/issues?state=all&per_page=100", paginate=True, runner=runner))
    for issue in issues:
        if "pull_request" in issue:
            continue
        number = issue["number"]
        result = _repair(issue, number, False, apply, runner)
        if result:
            changes.append(result)
        comments = issue_tree.pages(issue_tree.api(
            f"repos/{REPO}/issues/{number}/comments?per_page=100",
            paginate=True, runner=runner))
        for comment in comments:
            result = _repair(comment, number, True, apply, runner)
            if result:
                changes.append(result)
    return changes


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true", help="PATCH the listed bot content")
    args = parser.parse_args(argv)
    try:
        changes = run(apply=args.apply)
    except (RuntimeError, ValueError, OSError) as error:
        print(f"cocodb-fix-links: {error}", file=sys.stderr)
        return 1
    print(json.dumps({"dry_run": not args.apply, "changes": changes},
                     ensure_ascii=False, indent=2))
    return 0
