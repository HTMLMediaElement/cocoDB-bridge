"""Trusted default-branch gate: request review, then merge a verified head."""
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


def review_ok(sha, comments, reviews, threads, reactions=()):
    """Only explicit clean review state bound to the current SHA can pass."""
    if threads["pageInfo"]["hasNextPage"] or any(
            t["isResolved"] is not True for t in threads["nodes"]):
        return False
    for thread in threads["nodes"]:
        comments_on_thread = thread["comments"]
        if comments_on_thread["pageInfo"]["hasNextPage"]:
            return False
        if any((c.get("commit") or {}).get("oid") == sha
               and BLOCKER.search(c.get("body") or "")
               for c in comments_on_thread["nodes"]):
            return False
    passed = any(codex(r) and r.get("content") == "+1" for r in reactions)
    for review in reviews:
        if review["commit_id"] != sha:
            continue
        body = review["body"] or ""
        if review["state"] in {"CHANGES_REQUESTED", "DISMISSED"} or BLOCKER.search(body):
            return False
        if not codex(review):
            continue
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


def api(path, *, method="GET", pages=False, review_token=False, **fields):
    args = ["gh", "api", path, "--method", method]
    if pages:
        args.extend(["--paginate", "--slurp"])
    for key, value in fields.items():
        args.extend(["-F" if isinstance(value, int) else "-f", f"{key}={value}"])
    env = os.environ.copy()
    if review_token:
        token = env.get("CODEX_REVIEW_TOKEN")
        if not token:
            raise RuntimeError("CODEX_REVIEW_TOKEN is required")
        env["GH_TOKEN"] = token
    # Never expose command stderr or exception details that may include API data.
    try:
        return json.loads(subprocess.check_output(args, env=env, stderr=subprocess.DEVNULL))
    except subprocess.CalledProcessError as error:
        # Include only a numeric status and our own operation, never response text.
        try:
            status = str(json.loads(error.output).get("status", "unknown"))
        except (ValueError, TypeError, AttributeError):
            status = "unknown"
        if not status.isdecimal():
            status = "unknown"
        detail = f"GitHub API {method} {path} failed (HTTP {status})"
        # This gate uses GraphQL POST only for queries.
        if status == "403" and method in {"POST", "PUT", "PATCH", "DELETE"} and path != "graphql":
            token_name = "CODEX_REVIEW_TOKEN" if review_token else "GH_TOKEN"
            detail += (f"; write access forbidden: check repository access, {token_name} permissions,"
                       " and repository/organization policies")
        raise RuntimeError(detail) from None


def request_review(repo, number, sha, comments):
    """Bind the request to the token identity, PR and head; edited requests veto."""
    requester = api("user", review_token=True)["id"]
    expected = os.environ.get("CODEX_REQUESTER_ID", "").strip()
    if expected and expected != str(requester):
        raise RuntimeError("CODEX_REQUESTER_ID does not match token identity")
    marker = f"<!-- cocodb-review:{sha} -->"
    requests = [c for c in comments if c.get("user", {}).get("id") == requester
                and marker in (c.get("body") or "")]
    for comment in requests:
        if comment["created_at"] != comment["updated_at"]:
            raise RuntimeError("Review request was edited")
        if "@codex review" not in comment["body"]:
            raise RuntimeError("Invalid review request")
    if requests:
        return requests
    comment = api(f"repos/{repo}/issues/{number}/comments", method="POST",
                  review_token=True, body=f"@codex review\n\n{marker}")
    print(f"#{number} requested review for {sha}")
    return [comment]


def rows(path, key=None):
    for page in api(path, pages=True):
        yield from page[key] if key else page


QUERY = """
query($owner:String!, $name:String!, $number:Int!) {
  repository(owner:$owner, name:$name) {
    pullRequest(number:$number) {
      headRefOid
      commits(last:1) { nodes { commit { statusCheckRollup { state } } } }
      reviewThreads(first:100) {
        pageInfo { hasNextPage }
        nodes {
          isResolved
          comments(first:100) {
            pageInfo { hasNextPage }
            nodes { body commit { oid } }
          }
        }
      }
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
    requests = request_review(repo, number, sha, comments)
    reactions = [reaction for request in requests
                 for reaction in rows(f"{issue}/comments/{request['id']}/reactions")]
    owner, name = repo.split("/")
    data = api("graphql", method="POST", query=QUERY, owner=owner, name=name, number=number)
    current = data["data"]["repository"]["pullRequest"]
    rollup = current["commits"]["nodes"][0]["commit"]["statusCheckRollup"]
    if current["headRefOid"] != sha or not rollup or rollup["state"] != "SUCCESS":
        print(f"::notice::PR #{number} head changed or checks not successful")
        return
    if not review_ok(sha, comments, rows(f"{pull}/reviews"), current["reviewThreads"], reactions):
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
            except (subprocess.CalledProcessError, KeyError, ValueError, TypeError, RuntimeError) as error:
                detail = str(error) if isinstance(error, RuntimeError) else type(error).__name__
                print(f"::error::Gate failed for PR #{pr['number']}: {detail}", file=sys.stderr)
                failed = True
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
