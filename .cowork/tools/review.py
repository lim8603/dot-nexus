"""Round trip between the main clone and the review clone for dot-nexus.

Each side writes only its own files, so nothing is ever merged:
  - requests  .cowork/members/sage/requests/REQ-NNN_*.md   written by the main clone
  - reports   .cowork/members/sage/reviews/review_*.md      created by the review clone
  - handling  the "처리" section of a report                written by the main clone

A report passes from one side to the other once: the review clone may revise it until
the main clone writes its handling, and never after.

Review clone (remote `main` = the main clone folder):
  python .cowork/tools/review.py sync
  python .cowork/tools/review.py finish --model "<model name>" [--advance [<commit>]]
Main clone (on main branch only):
  python .cowork/tools/review.py pull

A request is open until some report names its id; a report is handled once it carries a
line starting with `> 처리 =`.

The main clone decides where the default scope starts: a request may carry a `기준점` row,
the commit before which every change has been sent for review. The round that closes
that request passes it to `finish --advance <commit>`.
"""

import argparse
import datetime
import os
import re
import subprocess
import sys

REVIEWS = ".cowork/members/sage/reviews"
REQUESTS = ".cowork/members/sage/requests"
BRANCH = "sage/reviews"
MAIN_REMOTE = "main"
MAIN_BRANCH = "main"
MAIN_REF = f"{MAIN_REMOTE}/{MAIN_BRANCH}"
LAST_REF = "refs/review/last"
HANDLED_MARK = "> 처리 ="


def git(*args, check=True):
    done = subprocess.run(["git", *args], capture_output=True, text=True, encoding="utf-8")
    if check and done.returncode != 0:
        sys.exit(f"git {' '.join(args)} failed:\n{done.stderr.strip()}")
    return done.stdout.strip()


def ref_exists(ref):
    return subprocess.run(["git", "rev-parse", "-q", "--verify", ref], capture_output=True).returncode == 0


def names_at(ref, folder):
    """File names under `folder` in the tree of `ref`."""
    if not ref_exists(ref):
        return set()
    out = git("ls-tree", "--name-only", f"{ref}:{folder}", check=False)
    return {line for line in out.splitlines() if line}


def read_at(ref, path):
    return git("show", f"{ref}:{path}", check=False)


def baseline_of(text):
    """The commit a request's `기준점` row names, or None."""
    match = re.search(r"^\|\s*기준점\s*\|\s*`?([0-9a-f]{7,40})`?", text, re.MULTILINE)
    return match.group(1) if match else None


def open_requests(ref):
    # Only the reviewer's part answers a request: a handling section that mentions
    # the next request must not close it.
    reports = " ".join(
        read_at(ref, f"{REVIEWS}/{name}").split("\n## 처리", 1)[0] for name in names_at(ref, REVIEWS)
    )
    found = []
    for name in sorted(names_at(ref, REQUESTS)):
        match = re.match(r"(REQ-\d+)", name)
        if match and match.group(1) not in reports:
            text = read_at(ref, f"{REQUESTS}/{name}")
            title = text.splitlines()[:1]
            baseline = baseline_of(text)
            line = f"{name}  {title[0] if title else ''}"
            if baseline:
                line += f"\n      closing it: finish --advance {baseline}"
            found.append(line)
    return found


def unhandled_reports(ref):
    return sorted(
        name
        for name in names_at(ref, REVIEWS)
        if name.startswith("review_") and HANDLED_MARK not in read_at(ref, f"{REVIEWS}/{name}")
    )


def revised_reports(theirs, ours):
    """Reports both refs hold that `ours` has not handled yet and `theirs` has changed."""
    return {
        name
        for name in set(unhandled_reports(ours)) & names_at(theirs, REVIEWS)
        if read_at(theirs, f"{REVIEWS}/{name}") != read_at(ours, f"{REVIEWS}/{name}")
    }


def next_report_name(ref):
    today = datetime.date.today().isoformat()
    taken = [int(m.group(1)) for n in names_at(ref, REVIEWS) if (m := re.match(rf"review_{today}_(\d+)\.md$", n))]
    return f"review_{today}_{max(taken, default=0) + 1:03d}.md"


def cmd_sync(args):
    if MAIN_REMOTE not in git("remote").split():
        sys.exit(f"no `{MAIN_REMOTE}` remote: run sync in the review clone")
    git("fetch", MAIN_REMOTE)
    # A report or revision the main clone has not pulled yet would be lost by the reset below.
    pending = (names_at(BRANCH, REVIEWS) - names_at(MAIN_REF, REVIEWS)) | (
        revised_reports(BRANCH, MAIN_REF) if ref_exists(BRANCH) else set()
    )
    if pending and not args.force:
        sys.exit(
            "not pulled by the main clone yet: " + ", ".join(sorted(pending))
            + "\nask the main session to run `review.py pull` (or pass --force to drop them)"
        )
    git("checkout", "-f", "-B", BRANCH, MAIN_REF)
    git("clean", "-fdq", "--", REVIEWS)
    head = git("rev-parse", "--short", "HEAD")
    print(f"synced: {BRANCH} = {MAIN_REF} ({head})")
    if ref_exists(LAST_REF):
        last = git("rev-parse", "--short", LAST_REF)
        count = git("rev-list", "--count", f"{LAST_REF}..{MAIN_REF}")
        print(f"default scope: {last}..{head} ({count} commits)")
    else:
        print(f"default scope: {LAST_REF} is not set")
    requests = open_requests("HEAD")
    print("open requests: " + ("none" if not requests else ""))
    for line in requests:
        print(f"  {line}")
    print(f"write your report as: {REVIEWS}/{next_report_name('HEAD')}")
    print("then: uv run --no-project python .cowork/tools/review.py finish --model \"<model name>\" [--advance [<commit>]]")


def cmd_finish(args):
    # The main clone may have handled a report since `sync`; only its current state tells.
    git("fetch", MAIN_REMOTE)
    handled_on_main = names_at(MAIN_REF, REVIEWS) - set(unhandled_reports(MAIN_REF))
    open_reports = set(unhandled_reports("HEAD")) - handled_on_main
    # Not through `git()`: stripping would eat the leading space of a " M" status.
    changed = subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=all"],
        capture_output=True, text=True, encoding="utf-8", check=True,
    ).stdout.splitlines()
    new, revised, other = [], [], []
    for line in changed:
        state, path = line[:2], line[3:].strip('"')
        in_reviews = path.startswith(REVIEWS + "/") and path.endswith(".md")
        if state in ("??", "A ") and in_reviews:
            new.append(path)
        elif state in (" M", "M ", "MM") and in_reviews and os.path.basename(path) in open_reports:
            revised.append(path)
        else:
            other.append(line)
    if other:
        sys.exit(
            "only new reports, or reports the main clone has not handled yet, may change; "
            "revert these first:\n  " + "\n  ".join(other)
        )
    if not new and not revised:
        sys.exit(f"no new or revised report under {REVIEWS}/")
    git("add", "--", *new, *revised)
    names = ", ".join(
        [os.path.basename(p) for p in new] + [f"revise {os.path.basename(p)}" for p in revised]
    )
    git(
        "commit", "-q",
        f"--author=Sage ({args.model}) <sage@dot-nexus.invalid>",
        "-m", f"docs(sage): {names} by {args.model}",
    )
    print(f"committed {git('rev-parse', '--short', 'HEAD')}: {names}")
    if args.advance:
        target = git("rev-parse", "--verify", f"{args.advance}^{{commit}}")
        if subprocess.run(["git", "merge-base", "--is-ancestor", target, MAIN_REF]).returncode != 0:
            sys.exit(f"{args.advance} is not on {MAIN_REF}; {LAST_REF} stays")
        if ref_exists(LAST_REF) and subprocess.run(
            ["git", "merge-base", "--is-ancestor", target, LAST_REF]
        ).returncode == 0:
            sys.exit(f"{args.advance} is not past {LAST_REF}; it stays")
        git("update-ref", LAST_REF, target)
        print(f"{LAST_REF} -> {git('rev-parse', '--short', LAST_REF)}")


def cmd_pull(args):
    # Reports belong on main, next to the handling the main session writes.
    branch = git("branch", "--show-current", check=False)
    if branch != MAIN_BRANCH:
        print(f"review pull: skipped on branch `{branch or 'detached HEAD'}` - reports are imported on {MAIN_BRANCH} only")
        return
    here = git("rev-parse", "--show-toplevel")
    clone = os.environ.get("NEXUS_REVIEW_CLONE") or os.path.join(os.path.dirname(here), "dot-nexus-review")
    if not os.path.isdir(clone) or os.path.samefile(clone, here):
        return
    if subprocess.run(["git", "fetch", "-q", clone, BRANCH], capture_output=True).returncode != 0:
        return
    wanted = (names_at("FETCH_HEAD", REVIEWS) - names_at("HEAD", REVIEWS)) | revised_reports("FETCH_HEAD", "HEAD")
    imported = []
    if wanted:
        if subprocess.run(["git", "diff", "--cached", "--quiet"]).returncode != 0:
            print(f"review pull: {len(wanted)} report(s) waiting, but the index has staged changes")
            return
        # `git cherry` leaves out commits already picked (same patch, other hash), and only
        # commits `finish` made are taken: a hand-made revert would delete a report here.
        for line in git("cherry", "HEAD", "FETCH_HEAD").splitlines():
            if not line.startswith("+ "):
                continue
            commit = line[2:]
            if not git("log", "-1", "--format=%s", commit).startswith("docs(sage): "):
                continue
            files = git("diff-tree", "--no-commit-id", "--name-only", "-r", commit).splitlines()
            if not files or any(not f.startswith(REVIEWS + "/") for f in files):
                continue
            if not {os.path.basename(f) for f in files} & wanted:
                continue
            if subprocess.run(["git", "cherry-pick", commit], capture_output=True).returncode != 0:
                git("cherry-pick", "--abort", check=False)
                print(f"review pull: cherry-pick of {commit[:8]} failed; left for a manual import")
                break
            author = git("log", "-1", "--format=%an", "HEAD")
            imported += [f"{os.path.basename(f)} ({author})" for f in files]
    for line in imported:
        print(f"review pull: imported {line}")
    for name in unhandled_reports("HEAD"):
        print(f"review pull: not handled yet - {REVIEWS}/{name} (verify each finding, then add the 처리 section)")


def main():
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    # Act on the clone this copy of the script belongs to, whatever the caller's working directory.
    os.chdir(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sync = sub.add_parser("sync", help=f"review clone: start a round from the main clone's {MAIN_BRANCH}")
    sync.add_argument("--force", action="store_true", help="drop reports the main clone has not pulled")
    finish = sub.add_parser("finish", help="review clone: commit the new report")
    finish.add_argument("--model", required=True, help="model that wrote the report, recorded as the author")
    finish.add_argument(
        "--advance", nargs="?", const=MAIN_REF, default=None, metavar="COMMIT",
        help=f"move {LAST_REF} to COMMIT: the `기준점` of the request this round closes; "
        f"without COMMIT, to {MAIN_REF} (only after reviewing the whole default scope)",
    )
    sub.add_parser("pull", help="main clone: import new reports from the review clone")
    args = parser.parse_args()
    {"sync": cmd_sync, "finish": cmd_finish, "pull": cmd_pull}[args.command](args)


if __name__ == "__main__":
    main()
