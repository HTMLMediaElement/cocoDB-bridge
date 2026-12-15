"""Default-branch Actions gate. Only the merge write uses a PR number."""
import json
import os
import re
import subprocess
import sys

BOT = "chatgpt-codex-connector[bot]"
JOB = "cocoDB v2 unittest"
STATE = re.compile(r"<!-- codex-review-state:v1 (.+?) -->")
BLOCKER = re.compile(r"\bP[01]\b", re.I)


def eligible(pr, repo, authors):
    return (pr["state"] == "open" and pr["draft"] is False
            and pr["base"]["ref"] == "main"
            and (pr["head"]["repo"] or {}).get("full_name") == repo
            and str(pr["user"]["id"]) in authors)


def codex(item):
    return (item.get("user") or {}).get("login") == BOT


def review_state(body, sha, *, comment=False):
    """None means no applicable evidence. False vetoes other positive evidence."""
    if comment and sha not in body:
        return None
    match = STATE.search(body)
    if not match:
        return False if "codex-review-state:" in body else None
    try:
        state = json.loads(match[1])["code_review"]
        if state["commit_sha"] != sha:
            # Issue comments span all commits, but the review already claimed this head.
            return None if comment else False
        return (state["status"] == "completed" and state["has_unresolved_findings"] is False
                and state["has_any_findings"] is False)
    except (json.JSONDecodeError, KeyError, TypeError):
        return False


def review_ok(sha, comments, reviews, threads):
    """Only explicit clean review state bound to the current SHA can pass."""
    if threads["pageInfo"]["hasNextPage"] or any(
            t["isResolved"] is not True for t in threads["nodes"]):
        return False
    passed = False
    for review in reviews:
        if not codex(review) or review["commit_id"] != sha:
            continue
        body = review["body"] or ""
        if review["state"] in {"CHANGES_REQUESTED", "DISMISSED"} or BLOCKER.search(body):
            return False
        state = review_state(body, sha)
        if state is False:
            return False
        if state:
            passed = True

    for comment in comments:
        if not codex(comment):
            continue
        body = comment["body"]
        state = review_state(body, sha, comment=True)
        if state is False or (sha in body and BLOCKER.search(body)):
            return False
        if state:
            passed = True
    return passed


def latest_ci(runs, number, base, sha):
    title = f"PR #{number} to {base} draft=false"
    return max((run for run in runs if run["display_title"] == title
                and run["head_sha"] == sha and run["event"] == "pull_request"),
               key=lambda run: run["id"], default=None)


def ci_ok(run, jobs):
    return (run["status"] == "completed" and run["conclusion"] == "success"
            and any(j["name"] == JOB and j["conclusion"] == "success" for j in jobs))


def api(path, *, method="GET", pages=False, **fields):
    args = ["gh", "api", path, "--method", method]
    if pages:
        args.extend(["--paginate", "--slurp"])
    for key, value in fields.items():
        args.extend(["-F" if isinstance(value, int) else "-f", f"{key}={value}"])
    return json.loads(subprocess.check_output(args))


def rows(path, key=None):
    for page in api(path, pages=True):
        yield from page[key] if key else page


QUERY = """
query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      headRefOid
      commits(last:1) { nodes { commit { statusCheckRollup { state } } } }
      reviewThreads(first:100) { pageInfo { hasNextPage } nodes { isResolved } }
    }
  }
}
"""


def touches_gate(file):
    for path in (file["filename"], file.get("previous_filename", "")):
        if path.startswith(".github/workflows/") or path == "scripts/pr_gate.py":
            return True
    return False


def inspect_pr(repo, number, authors):
    root = f"repos/{repo}"
    pull = f"{root}/pulls/{number}"
    issue = f"{root}/issues"
    pr = api(pull)
    if not eligible(pr, repo, authors):
        print(f"::notice::PR #{number} no longer eligible")
        return
    sha, base = pr["head"]["sha"], pr["base"]["ref"]
    runs = rows(f"{root}/actions/workflows/pr-ci.yml/runs?event=pull_request&head_sha={sha}",
                "workflow_runs")
    run = latest_ci(runs, number, base, sha)
    if not run:
        print(f"::notice::PR #{number} no matching CI run")
        return
    comments = list(rows(f"{issue}/{number}/comments"))
    if not ci_ok(run, rows(f"{root}/actions/runs/{run['id']}/jobs", "jobs")):
        print(f"::notice::PR #{number} CI not successful")
        return
    owner, name = repo.split("/")
    data = api("graphql", method="POST", query=QUERY, owner=owner, name=name, number=number)
    current = data["data"]["repository"]["pullRequest"]
    rollup = current["commits"]["nodes"][0]["commit"]["statusCheckRollup"]
    if current["headRefOid"] != sha or not rollup or rollup["state"] != "SUCCESS":
        print(f"::notice::PR #{number} head changed or checks not successful")
        return
    if not review_ok(sha, comments, rows(f"{pull}/reviews"), current["reviewThreads"]):
        print(f"::notice::PR #{number} review or threads not clear")
        return
    files = list(rows(f"{pull}/files?per_page=100"))
    if len(files) != pr["changed_files"] or any(map(touches_gate, files)):
        print(f"::notice::PR #{number} changes gate files or file list incomplete")
        return
    fresh = api(pull)
    if (eligible(fresh, repo, authors) and fresh["head"]["sha"] == sha
            and fresh["base"]["ref"] == base and fresh["mergeable"] is True
            and fresh["mergeable_state"] == "clean"):
        result = api(f"{pull}/merge", method="PUT", sha=sha, merge_method="merge")
        if result["merged"] is not True:
            raise RuntimeError("Merge refused")
        print(f"#{number} merged {sha}")
    else:
        print(f"::notice::PR #{number} changed or not cleanly mergeable")


def author_ids():
    value = os.environ.get("AUTO_MERGE_AUTHOR_IDS", "").strip()
    if not value:
        return {"12874452", "356232242"}
    authors = {part.strip() for part in value.split(",")}
    if not all(part.isdecimal() for part in authors):
        raise ValueError("Configure comma-separated numeric author IDs")
    return authors


def main():
    repo = os.environ["GITHUB_REPOSITORY"]
    authors = author_ids()
    failed = False
    for pr in rows(f"repos/{repo}/pulls?state=open&per_page=100"):
        if eligible(pr, repo, authors):
            try:
                inspect_pr(repo, pr["number"], authors)
            except (subprocess.CalledProcessError, KeyError, ValueError, TypeError, RuntimeError):
                print(f"::error::Gate failed for PR #{pr['number']}", file=sys.stderr)
                failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
