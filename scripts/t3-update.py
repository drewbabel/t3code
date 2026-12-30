#!/usr/bin/env python3
import argparse
import contextlib
import ctypes
import datetime
import errno
import fcntl
import glob
import hashlib
import json
import os
import plistlib
import re
import shutil
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid

HOME = os.path.expanduser("~")
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRANCH = "drew"
WORK_BRANCH = "drew-update"
UPSTREAM = "upstream"
BASE = f"{HOME}/.t3-update"
APP = "/Applications/T3 Code (Beta).app"
APP_ID = "com.t3tools.t3code"
DATA = f"{HOME}/.t3/userdata"
SUPPORT = f"{HOME}/Library/Application Support/t3code-v2"
SIGNING = f"{HOME}/.t3-signing"
DATABASE = "statev2.sqlite"
DATABASE_FILES = tuple(DATABASE + end for end in ("", "-wal", "-shm", "-journal"))
NOT_SAVED = ("secrets", "logs")
MONITOR = "native/resource-monitor"
REUSE_MONITOR = "T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR"
BUILT_FROM = "built-from.json"
OUTER_NAMES = ("CLAUDE", "MCP_", "T3CODE_", "ANTHROPIC_", "ELECTRON_")
RELEASE_TAG = re.compile(r"v(\d+)\.(\d+)\.(\d+)")
COLOR = re.compile(r"\x1b\[[0-9;]*m")
FAILED_TEST = re.compile(r"^ FAIL  (?:\|[^|\n]+\| )?(\S+)(?: > (.+)| \[ .+ \])$", re.M)
RENAME_SWAP = 2
KEPT = 2
BUSY = """
select thread.title, work.thread_id from (
  select thread_id from orchestration_v2_projection_runs
  where status in ('queued', 'preparing', 'starting', 'running', 'waiting')
    and not (status = 'queued' and json_valid(payload_json)
      and json_extract(payload_json, '$.queueHeld') is 1)
  union
  select coalesce(provider_thread.thread_id, provider_thread.provider_thread_id)
  from orchestration_v2_projection_provider_threads as provider_thread
  where not exists (
      select 1 from orchestration_v2_projection_threads as owner
      where owner.thread_id = provider_thread.thread_id and owner.deleted_at is not null
    )
    and exists (
      select 1 from json_each(
        case when json_valid(provider_thread.payload_json)
        then provider_thread.payload_json else '{}' end,
        '$.pendingBackgroundTasks'
      ) as task
      where json_extract(task.value, '$.awaited') = 1
        or json_extract(task.value, '$.kind') in ('subagent', 'background_task')
    )
  union
  select agent.thread_id from orchestration_v2_projection_subagents as agent
  join orchestration_v2_projection_threads as owner on owner.thread_id = agent.thread_id
  where agent.origin = 'provider_native' and agent.status = 'running'
    and owner.deleted_at is null and owner.archived_at is null
) as work
left join orchestration_v2_projection_threads as thread on thread.thread_id = work.thread_id
"""
CHATS = """
select thread_id, updated_at from orchestration_v2_projection_threads
where deleted_at is null
  and json_extract(payload_json, '$.lineage.relationshipToParent') is not 'subagent'
  and json_extract(payload_json, '$.lineage.sideChat') is not 1
  and json_extract(payload_json, '$.lineage.workflowStep') is not 1
"""


class Stop(Exception):
    pass


def run(*args, ok=True, **options):
    result = subprocess.run(args, capture_output=True, text=True, **options)
    if ok and result.returncode:
        text = (result.stderr or result.stdout).strip()
        raise Stop(f"{' '.join(args[:4])} failed: {text[-600:]}")
    return result


def git(folder, *args, ok=True):
    return run("git", "-C", folder, *args, ok=ok)


def logged(name, args, cwd, env):
    path = f"{BASE}/logs/{name}.log"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    print(f"{name}: running, log in {path}", flush=True)
    started = time.time()
    with open(path, "w") as log:
        code = subprocess.run(args, cwd=cwd, env=env, stdout=log, stderr=log).returncode
    if code:
        with open(path, errors="replace") as log:
            tail = "".join(log.readlines()[-25:])
        raise Stop(f"{name} failed, nothing was installed. End of {path}:\n{tail}")
    print(f"{name}: passed in {round(time.time() - started)} s", flush=True)


def write_json(path, value):
    with open(path + ".new", "w") as out:
        json.dump(value, out, indent=1)
        out.flush()
        os.fsync(out.fileno())
    os.replace(path + ".new", path)


def read_json(path):
    with open(path) as source:
        return json.load(source)


def file_hash(path):
    with open(path, "rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


@contextlib.contextmanager
def one_at_a_time():
    os.makedirs(BASE, exist_ok=True)
    with open(f"{BASE}/lock", "w") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Stop("another run of this script is still going") from None
        yield


def is_ancestor(folder, old, new):
    code = git(folder, "merge-base", "--is-ancestor", old, new, ok=False).returncode
    if code > 1:
        raise Stop(f"git cannot compare {old} with {new}")
    return code == 0


def newest_release(with_main=True):
    listed = git(REPO, "ls-remote", "--tags", "--refs", UPSTREAM).stdout.split()
    names = [name.removeprefix("refs/tags/") for name in listed[1::2]]
    releases = [name for name in names if RELEASE_TAG.fullmatch(name)]
    if not releases:
        raise Stop(f"{UPSTREAM} lists no release")
    tag = max(releases, key=lambda name: [int(n) for n in RELEASE_TAG.fullmatch(name).groups()])
    main = ["main"] if with_main else []
    git(REPO, "fetch", "--no-tags", UPSTREAM, *main, f"refs/tags/{tag}:refs/tags/{tag}")
    return tag


def find_commit(name):
    branch = name.removeprefix(f"{UPSTREAM}/")
    if branch != name:
        listed = git(REPO, "ls-remote", UPSTREAM, f"refs/heads/{branch}").stdout.split()
        if not listed:
            raise Stop(f"{UPSTREAM} has no branch {branch}")
        git(REPO, "fetch", "--no-tags", "--refmap=", "--no-write-fetch-head", UPSTREAM, listed[1])
        return listed[0]
    ask = ["rev-parse", "--verify", "--quiet", f"{name}^{{commit}}"]
    found = git(REPO, *ask, ok=False).stdout.strip()
    if not found:
        git(REPO, "fetch", "--no-tags", UPSTREAM, f"refs/tags/{name}:refs/tags/{name}", ok=False)
        found = git(REPO, *ask, ok=False).stdout.strip()
    if not found:
        raise Stop(f"neither this repository nor {UPSTREAM} has a tag, branch or commit named {name}")
    return found


def clashes(commit):
    try_merge = ["merge-tree", "--write-tree", "--name-only", "--no-messages", "-z", BRANCH, commit]
    done = git(REPO, *try_merge, ok=False)
    if done.returncode not in (0, 1):
        raise Stop(f"git could not try the merge: {done.stderr.strip()[-400:]}")
    return [name for name in done.stdout.split("\0")[1:] if name]


def look(rebuild, against):
    name = against or newest_release(with_main=False)
    commit = find_commit(name)
    day = git(REPO, "log", "-1", "--format=%cs", commit).stdout.strip()
    title, newest_one = f"{name} ({day})", "" if against else ", the newest T3 Code release"
    new = not is_ancestor(REPO, commit, BRANCH)
    if new:
        added = int(git(REPO, "rev-list", "--count", f"{BRANCH}..{commit}").stdout)
        print(f"{title}{newest_one and newest_one + ','} adds {several(added, 'upstream commit')} to {BRANCH}")
        files = clashes(commit)
        found = f"clashes in {several(len(files), 'file')}, each with the commits on {BRANCH} that touched it:"
        print(found if files else "no clashes")
        together = {}
        for file in files:
            own = ["log", "--no-merges", "--format=    %h %s", BRANCH, "--not", commit, "--", f":(literal){file}"]
            together.setdefault(git(REPO, *own).stdout.rstrip(), []).append(f"  {file}")
        for commits, names in together.items():
            print("\n".join(names))
            print(commits or "    no commit; a merge changed it or upstream renamed it")
    else:
        print(f"nothing newer: {BRANCH} already holds {title}{newest_one}")
    if against:
        print("no branch and no file was changed")
    elif new:
        print(f"it would be merged into {BRANCH}, checked and built; only the tag was fetched")
    elif rebuild:
        print(f"{BRANCH} would be checked and built as it is; only the tag was fetched")


def unmerged(folder):
    return git(folder, "diff", "--name-only", "--diff-filter=U").stdout.split("\n")[:-1]


def conflict(folder, files):
    names = "\n".join(f"  {name}" for name in files)
    return Stop(
        f"the merge has conflicts in:\n{names}\n"
        f"Resolve them in {folder}, commit there, then run this script again. "
        f"The branch {BRANCH} and the installed app are unchanged."
    )


def merge(tag):
    folder = f"{REPO}-update"
    if not os.path.isdir(folder):
        git(REPO, "worktree", "prune")
        exists = git(REPO, "rev-parse", "--verify", "--quiet", WORK_BRANCH, ok=False).returncode == 0
        create = [folder, WORK_BRANCH] if exists else ["-b", WORK_BRANCH, folder, BRANCH]
        git(REPO, "worktree", "add", *create)
    current = git(folder, "symbolic-ref", "--short", "HEAD", ok=False).stdout.strip()
    if current != WORK_BRANCH:
        raise Stop(f"{folder} is on {current or 'no branch'}, not on {WORK_BRANCH}")
    if files := unmerged(folder):
        raise conflict(folder, files)
    if git(folder, "status", "--porcelain").stdout.strip():
        raise Stop(f"{folder} has changes that are not committed; commit or remove them first")
    if git(folder, "rev-parse", "--verify", "--quiet", "MERGE_HEAD", ok=False).returncode == 0:
        raise Stop(f"a merge in {folder} is resolved but not committed; commit it first")
    if is_ancestor(folder, "HEAD", BRANCH):
        git(folder, "merge", "--ff-only", BRANCH)
    for ref in (BRANCH, tag):
        if is_ancestor(folder, ref, "HEAD"):
            continue
        name = f"T3 Code {ref}" if ref == tag else f"branch {ref}"
        done = git(folder, "merge", "--no-ff", "-m", f"[sw] Merge {name}", ref, ok=False)
        if files := unmerged(folder):
            raise conflict(folder, files)
        if done.returncode:
            raise Stop(f"git could not merge {ref}: {(done.stderr or done.stdout).strip()[-600:]}")
    left = git(folder, "grep", "-lE", "^(<{7}|>{7}) ", "HEAD", "--", *ours(folder, tag), ok=False)
    if left.stdout.strip():
        raise Stop(f"conflict markers are still in:\n{left.stdout.strip()}")
    must_fit(head(folder))
    return folder


def head(folder):
    return git(folder, "rev-parse", "HEAD").stdout.strip()


def on_branch():
    return git(REPO, "symbolic-ref", "--short", "HEAD", ok=False).stdout.strip() == BRANCH


def must_fit(commit):
    if is_ancestor(REPO, commit, BRANCH):
        return
    if not on_branch():
        done = git(REPO, "fetch", "--dry-run", ".", f"{commit}:refs/heads/{BRANCH}", ok=False)
        if done.returncode:
            reason = done.stderr.strip()[-400:]
            raise Stop(f"{BRANCH} could not move to the merge; it and the installed app are unchanged: {reason}")
        return
    for mark, step in (("MERGE_HEAD", "merge"), ("CHERRY_PICK_HEAD", "cherry-pick")):
        if git(REPO, "rev-parse", "--verify", "--quiet", mark, ok=False).returncode == 0:
            raise Stop(
                f"a {step} in {REPO} is not finished; commit or abort it, then run this script again. "
                f"The branch {BRANCH} and the installed app are unchanged."
            )
    changed = git(REPO, "diff", "--name-only", "--no-renames", "-z", BRANCH, commit).stdout.split("\0")
    listed = git(REPO, "status", "--porcelain", "--no-renames", "--untracked-files=all", "-z").stdout.split("\0")
    if names := sorted(set(changed) & {entry[3:] for entry in listed if entry}):
        raise Stop(
            f"the merge changes files that have uncommitted edits in {REPO}:\n"
            + "\n".join(f"  {name}" for name in names)
            + "\nCommit or set aside those edits, then run this script again. "
            f"The branch {BRANCH} and the installed app are unchanged."
        )


def nearest_base(folder, tag):
    bases = [git(folder, "merge-base", ref, "HEAD").stdout.strip() for ref in (tag, f"{UPSTREAM}/main")]
    return min(bases, key=lambda base: int(git(folder, "rev-list", "--count", f"{base}..HEAD").stdout))


def ours(folder, tag):
    base = nearest_base(folder, tag)
    listed = git(folder, "diff", "--name-only", "--diff-filter=d", "-z", base, "HEAD").stdout
    return [f":(literal){name}" for name in listed.split("\0") if name] or ["."]


def monitor_source(folder, ref="HEAD"):
    return git(folder, "rev-parse", f"{ref}:{MONITOR}").stdout.strip()


def built_from(target):
    with contextlib.suppress(OSError, ValueError, KeyError, TypeError):
        return read_json(f"{target}/{BUILT_FROM}")["source"]


def reuse_monitor(folder):
    wanted = monitor_source(folder)
    kept, here = f"{REPO}/{MONITOR}/target", f"{folder}/{MONITOR}/target"
    if os.path.isdir(kept) and not built_from(kept):
        print(f"{kept} has no usable record of the source it was built from.")
        print(f"On this first use the record is assumed, not checked: it says the present {BRANCH}")
        write_json(f"{kept}/{BUILT_FROM}", {"source": monitor_source(REPO, BRANCH)})
    if built_from(kept) == wanted:
        shutil.rmtree(here, ignore_errors=True)
        shutil.copytree(kept, here, symlinks=True)
        return True
    if built_from(here) == wanted:
        return True
    if not shutil.which("cargo"):
        raise Stop(
            f"no build of the present {MONITOR} is kept, and building it needs Rust, which is not installed. "
            "Install it with rustup (https://rustup.rs), open a new Terminal window and run this script again"
        )
    shutil.rmtree(here, ignore_errors=True)
    return False


def prepare(folder):
    env = {name: value for name, value in os.environ.items() if not name.startswith(OUTER_NAMES)}
    env |= {"CI": "1", "PATH": f"{folder}/node_modules/.bin:{os.environ['PATH']}", "npm_config_cache": f"{HOME}/.npm"}
    if reuse_monitor(folder):
        env[REUSE_MONITOR] = "true"
    package = read_json(f"{folder}/package.json")
    manager = package["packageManager"].split("+")[0]
    tools = ["npx", "--yes", "-p", f"node@{package['engines']['node']}", "-p", manager, "--"]
    logged("install", [*tools, "pnpm", "install", "--frozen-lockfile"], folder, env)
    return env, tools


def failed_tests(folder):
    with open(f"{BASE}/logs/checks.log", errors="replace") as log:
        text = COLOR.sub("", log.read())
    steps, _, summary = text.rpartition("check:changed summary")
    bad = re.findall(r"^  (FAIL|TIMEOUT)  (.+?)  ", summary, re.M)
    if len(bad) != 1 or bad[0][0] != "FAIL" or not bad[0][1].startswith("test ("):
        return {}
    said = steps.rpartition(f"\n> vp {bad[0][1]}  FAIL  ")[2].split("\n> vp ")[0]
    count = re.search(r"^ Test Files  (\d+) failed", said, re.M)
    found = {}
    for name, title in FAILED_TEST.findall(said):
        found.setdefault(name, []).append(title or "the whole file")
    if not count or int(count[1]) != len(found) or re.search(r"^ +Errors  \d", said, re.M):
        return {}
    tracked = git(folder, "ls-files", "-z").stdout.split("\0")
    again = {}
    for name, titles in found.items():
        paths = [path for path in tracked if f"/{path}".endswith(f"/{name}")]
        if not paths:
            return {}
        for path in paths:
            again.setdefault(path, []).extend(titles)
    return again


def run_checks(command, folder, env, tools):
    try:
        logged("checks", command, folder, env)
        return
    except Stop:
        again = failed_tests(folder)
        if not again:
            raise
    print("checks: only tests failed; each file with a failed test runs once more, alone")
    for number, path in enumerate(again, 1):
        print(f"  {path}")
        logged(f"checks-again-{number}", [*tools, "vp", "test", "run", path], folder, env)
    print("checks: passed, but these tests failed in the full run and passed only in a second run, alone:")
    for path, titles in again.items():
        for title in dict.fromkeys(titles):
            print(f"  {path}: {title}")


def check(folder, tag, env, tools):
    command = [*tools, "node", "scripts/check-changed.ts", nearest_base(folder, tag)]
    command += ["--concurrency", "2", "--timeout", "3600"]
    with tempfile.TemporaryDirectory(prefix="t3-home-", dir="/tmp", ignore_cleanup_errors=True) as spot:
        room = {"HOME": f"{os.path.realpath(spot)}/home", "TMPDIR": f"{os.path.realpath(spot)}/tmp"}
        for path in room.values():
            os.mkdir(path)
        browsers = {"PLAYWRIGHT_BROWSERS_PATH": f"{HOME}/Library/Caches/ms-playwright"}
        run_checks(command, folder, {**env, **browsers, **room}, tools)


def requirement(app):
    text = run("codesign", "-d", "-r-", app).stdout
    found = re.search(r"designated => (.+)", text)
    if not found:
        raise Stop(f"{app} has no signature to compare with")
    return found.group(1)


def app_info(app):
    with open(f"{app}/Contents/Info.plist", "rb") as source:
        return plistlib.load(source)


def marked_local(app):
    unreadable = (OSError, struct.error, ValueError, KeyError, TypeError, AttributeError)
    with contextlib.suppress(*unreadable), open(f"{app}/Contents/Resources/app.asar", "rb") as source:
        size, length = struct.unpack("<4xI4xI", source.read(16))
        entry = json.loads(source.read(length))["files"]["package.json"]
        source.seek(8 + size + int(entry["offset"]))
        return json.loads(source.read(entry["size"])).get("t3codeLocalBuild") is True
    return False


def must_only_notify(app):
    lost = []
    if not os.path.isfile(f"{app}/Contents/Resources/app-update.yml"):
        lost.append("app-update.yml, so it would never tell about a new release")
    if not marked_local(app):
        lost.append("the t3codeLocalBuild mark, so it would install the stock T3 Code over itself")
    if lost:
        raise Stop(f"{app} is not used: it lacks " + ", and it lacks ".join(lost))


def verify(app, signed_like=None):
    run("codesign", "--verify", "--deep", "--strict", app)
    if signed_like:
        run("codesign", "--verify", f"-R={requirement(signed_like)}", app)
    if app_info(app)["CFBundleIdentifier"] != APP_ID:
        raise Stop(f"{app} is not T3 Code")
    if signed_like:
        must_only_notify(app)


def clone(source, target):
    run("cp", "-cRp", source, target)


def copy_from_dmg(dmg, target):
    for left in glob.glob(f"{BASE}/mount-*"):
        run("hdiutil", "detach", "-force", left, ok=False)
        with contextlib.suppress(OSError):
            os.rmdir(left)
    spot = tempfile.mkdtemp(prefix="mount-", dir=BASE)
    run("hdiutil", "attach", "-nobrowse", "-readonly", "-mountpoint", spot, dmg)
    try:
        apps = glob.glob(f"{glob.escape(spot)}/*.app")
        if len(apps) != 1:
            raise Stop(f"{dmg} holds {len(apps)} apps")
        run("ditto", apps[0], target)
    finally:
        run("hdiutil", "detach", spot, ok=False)
        with contextlib.suppress(OSError):
            os.rmdir(spot)


def open_unused(path):
    return sqlite3.connect(f"file:{path}?mode=ro&immutable=1", uri=True)


def open_to_read(path, timeout):
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=timeout)
    try:
        connection.execute("pragma schema_version").fetchone()
        return connection
    except sqlite3.OperationalError as problem:
        connection.close()
        if problem.sqlite_errorcode != sqlite3.SQLITE_CANTOPEN or os.path.exists(f"{path}-wal"):
            raise
    return open_unused(path)


def copy_database(source, target, source_grows=False):
    old = open_to_read(source, 30)
    new = sqlite3.connect(target)
    try:
        old.backup(new)
        if new.execute("pragma quick_check").fetchone()[0] != "ok":
            raise Stop(f"the copy of {source} is damaged")
        copied = thread_count(new)
        if thread_count(old) > copied and not source_grows:
            raise Stop(f"the copy of {source} misses chats")
        return copied
    finally:
        old.close()
        new.close()


def thread_count(connection):
    return connection.execute("select count(*) from orchestration_v2_projection_threads").fetchone()[0]


def read_database(path, statement, *values, unused=False):
    connection = open_unused(path) if unused else open_to_read(path, 5)
    try:
        return connection.execute(statement, values).fetchall()
    finally:
        connection.close()


def holds_chats(path):
    try:
        with contextlib.closing(open_unused(path)) as saved:
            return saved.execute("pragma quick_check").fetchone()[0] == "ok" and thread_count(saved) > 0
    except sqlite3.Error:
        return False


def answers(port, child, seconds):
    until = time.time() + seconds
    while time.time() < until:
        if child.poll() is not None:
            return False
        with contextlib.suppress(OSError):
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=10) as page:
                if page.status == 200:
                    return True
        time.sleep(0.5)
    return False


def try_app(app, root):
    log_path = f"{BASE}/logs/packed-app.log"
    print(f"packed app: running on a copy of the data, log in {log_path}", flush=True)
    data, config, home = f"{root}/t3/userdata", f"{root}/claude", f"{root}/home"
    session = str(uuid.uuid4())
    transcript = f"{config}/projects/-check/{session}.jsonl"
    for folder in (data, home, os.path.dirname(transcript)):
        os.makedirs(folder)
    before = copy_database(f"{DATA}/{DATABASE}", f"{data}/{DATABASE}", source_grows=True)
    stamp = time.strftime("%Y-%m-%dT%H:%M:%S.000Z", time.gmtime())
    with open(transcript, "w") as out:
        for role in ("user", "assistant"):
            record = {
                "type": role,
                "uuid": str(uuid.uuid4()),
                "timestamp": stamp,
                "cwd": home,
                "sessionId": session,
                "entrypoint": "cli",
                "message": {"role": role, "content": f"{role} {session}"},
            }
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
    account = {"driver": "claudeAgent", "config": {"homePath": config, "binaryPath": "/nonexistent/claude"}}
    settings = {
        "syncClaudeSessions": True,
        "telemetryTier": "off",
        "providerInstances": {"codex": {"driver": "codex", "enabled": False}, "claudeAgent": account},
    }
    write_json(f"{data}/settings.json", settings)
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    rules = (
        "(version 1)(allow default)(deny file-write*)"
        f'(allow file-write* (subpath "{root}") (subpath "/dev"))'
        f'(deny file-read* (subpath "{HOME}/.t3") (subpath "{SIGNING}"))'
        '(deny network-outbound)(allow network-outbound (remote ip "localhost:*"))'
        "(allow network-outbound (remote unix-socket))"
    )
    env = {
        "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
        "HOME": home,
        "TMPDIR": root,
        "T3CODE_HOME": f"{root}/t3",
        "CLAUDE_CONFIG_DIR": config,
        "T3CODE_TELEMETRY_ENABLED": "0",
        "ELECTRON_RUN_AS_NODE": "1",
    }
    command = [
        "/usr/bin/sandbox-exec",
        "-p",
        rules,
        f"{app}/Contents/MacOS/{app_info(app)['CFBundleExecutable']}",
        f"{app}/Contents/Resources/app.asar/apps/server/dist/bin.mjs",
        *("serve", "--host", "127.0.0.1", "--port", str(port)),
    ]
    problem = None
    with open(log_path, "w") as log:
        child = subprocess.Popen(command, cwd=home, env=env, stdout=log, stderr=log, start_new_session=True)
        try:
            if not answers(port, child, 300):
                problem = "the new server did not start"
            else:
                wanted = "select count(*) from orchestration_v2_projection_messages where payload_json like ?"
                until = time.time() + 120
                while not problem:
                    with contextlib.suppress(sqlite3.OperationalError):
                        if read_database(f"{data}/{DATABASE}", wanted, f"%assistant {session}%")[0][0]:
                            break
                    if child.poll() is not None:
                        problem = "the new server stopped by itself"
                    elif time.time() > until:
                        problem = "a new terminal chat did not arrive"
                    time.sleep(0.5)
        finally:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(child.pid, signal.SIGTERM)
            try:
                child.wait(60)
            except subprocess.TimeoutExpired:
                os.killpg(child.pid, signal.SIGKILL)
                child.wait()
    if not problem:
        left = sqlite3.connect(f"{data}/{DATABASE}")
        if left.execute("pragma quick_check").fetchone()[0] != "ok":
            problem = "the new server damaged the copy of the chats"
        elif thread_count(left) < before + 1:
            problem = "chats are missing after the new server ran"
        left.close()
    if problem:
        raise Stop(f"packed app: {problem}, nothing was installed; log in {log_path}")
    print(f"packed app: passed, {before} chats kept and a new terminal chat synced", flush=True)


def build(folder, tag):
    env, tools = prepare(folder)
    check(folder, tag, env, tools)
    commit = head(folder)
    place = f"{BASE}/releases/{tag}-{commit[:10]}"
    shutil.rmtree(place, ignore_errors=True)
    os.makedirs(place)
    env["T3CODE_DESKTOP_UPDATE_REPOSITORY"] = "pingdotgg/t3code"
    command = [*tools, "node", "scripts/build-desktop-artifact.ts", "--platform", "mac", "--target", "dmg"]
    command += ["--arch", "arm64", "--build-version", tag.removeprefix("v"), "--output-dir", f"{place}/files"]
    logged("build", command, folder, {**env, "T3CODE_MACOS_LOCAL_SIGNING_DIR": SIGNING})
    if REUSE_MONITOR not in env:
        write_json(f"{folder}/{MONITOR}/target/{BUILT_FROM}", {"source": monitor_source(folder)})
    images = glob.glob(f"{place}/files/*.dmg")
    if len(images) != 1:
        raise Stop(f"the build left {len(images)} DMG files in {place}/files")
    os.rename(images[0], f"{place}/T3.dmg")
    shutil.rmtree(f"{place}/files")
    copy_from_dmg(f"{place}/T3.dmg", f"{place}/T3.app")
    try:
        verify(f"{place}/T3.app", APP)
        for left in glob.glob(f"{BASE}/check-*"):
            shutil.rmtree(left, ignore_errors=True)
        with tempfile.TemporaryDirectory(prefix="check-", dir=BASE, ignore_cleanup_errors=True) as spot:
            try_app(f"{place}/T3.app", os.path.realpath(spot))
    finally:
        shutil.rmtree(f"{place}/T3.app", ignore_errors=True)
    must_be_unchanged(folder, commit)
    record = {"tag": tag, "commit": commit, "built": time.time(), "sha256": file_hash(f"{place}/T3.dmg")}
    return place, record


def must_be_unchanged(folder, commit):
    if git(folder, "status", "--porcelain").stdout.strip() or commit != head(folder):
        raise Stop(f"{folder} changed during the build, so the build is not used")


def catch_up(folder, tag, commit):
    while not is_ancestor(REPO, commit, BRANCH) and not is_ancestor(REPO, BRANCH, commit):
        print(f"{BRANCH} has new commits since the build began; they are merged and checked now", flush=True)
        merge(tag)
        commit = head(folder)
        check(folder, tag, *prepare(folder))
        must_be_unchanged(folder, commit)
    return commit


def take_into_branch(commit):
    if is_ancestor(REPO, commit, BRANCH):
        return
    if on_branch():
        done = git(REPO, "merge", "--ff-only", commit, ok=False)
    else:
        done = git(REPO, "fetch", ".", f"{commit}:refs/heads/{BRANCH}", ok=False)
    if done.returncode:
        raise Stop(f"{BRANCH} could not move to the build, so the build is not used; run again: {done.stderr.strip()[-400:]}")
    print(f"{BRANCH} is now at {commit[:10]}; push it with: git -C {REPO} push origin {BRANCH}")


def update(rebuild, only_look, against=None):
    if only_look:
        look(rebuild, against)
        return
    tag = newest_release()
    if is_ancestor(REPO, tag, BRANCH) and not rebuild:
        print(f"nothing newer: {BRANCH} already holds {tag}, the newest T3 Code release")
        return
    os.nice(15)
    folder = merge(tag)
    place, record = build(folder, tag)
    commit = catch_up(folder, tag, record["commit"])
    write_json(f"{place}/release.json", record)
    try:
        take_into_branch(commit)
    except BaseException:
        os.remove(f"{place}/release.json")
        raise
    if commit != record["commit"]:
        print(f"the commits {BRANCH} gained meanwhile are not in this build; --rebuild makes one with them")
    print(f"built and checked. Install it from Terminal with: {os.path.abspath(__file__)} --install")


def newest(kind, name):
    found = [os.path.dirname(path) for path in glob.glob(f"{BASE}/{kind}/*/{name}")]
    return sorted(found, key=lambda place: read_json(f"{place}/{name}")["built" if kind == "releases" else "saved"])


def app_processes():
    listed = run("ps", "-axo", "pid=,comm=").stdout.splitlines()
    pairs = [line.strip().split(None, 1) for line in listed]
    return [int(pair[0]) for pair in pairs if len(pair) == 2 and pair[1].startswith(f"{APP}/Contents/")]


def inside_app():
    parents = dict(line.split() for line in run("ps", "-axo", "pid=,ppid=").stdout.splitlines())
    apps = {str(pid) for pid in app_processes()}
    pid = str(os.getpid())
    while pid in parents and pid != "1":
        if pid in apps:
            return True
        pid = parents[pid]
    return False


def busy_chats():
    return [str(title or thread) for title, thread in read_database(f"{DATA}/{DATABASE}", BUSY)]


def refuse_if_busy():
    if not app_processes():
        return
    try:
        busy = busy_chats()
    except sqlite3.Error as problem:
        raise Stop(f"the list of chats could not be read, so T3 stays open: {problem}") from None
    if busy:
        raise Stop(
            "still working in T3, nothing was changed: "
            + "; ".join(busy)
            + ". If T3 hangs and nothing works in it, quit it yourself and run this again"
        )


def database_users():
    paths = [f"{DATA}/{name}" for name in DATABASE_FILES if os.path.isfile(f"{DATA}/{name}")]
    return run("/usr/sbin/lsof", "-t", "--", *paths, ok=False).stdout.split() if paths else []


def quit_app():
    if app_processes():
        run("osascript", "-e", f'tell application id "{APP_ID}" to quit', ok=False)
    for _ in range(90):
        if not app_processes() and not database_users():
            return
        time.sleep(1)
    raise Stop("T3 did not close within 90 seconds; the app and its data are unchanged")


def must_be_closed():
    if app_processes() or database_users():
        raise Stop("T3 was opened again during the change")


def open_app():
    run("open", APP, ok=False)


def came_up(since):
    until = time.time() + 300
    while time.time() < until:
        with contextlib.suppress(OSError, ValueError, KeyError):
            state = f"{DATA}/server-runtime.json"
            if os.stat(state).st_mtime >= since:
                with urllib.request.urlopen(read_json(state)["origin"], timeout=10) as page:
                    if page.status == 200:
                        return True
        time.sleep(1)
    return False


def must_not_run():
    if app_processes():
        raise Stop("T3 was opened again during the change")


def stamp():
    return datetime.datetime.now().strftime("%Y-%m-%d-%H%M%S-%f")


def exchange(first, second):
    library = ctypes.CDLL(None, use_errno=True)
    if library.renamex_np(os.fsencode(first), os.fsencode(second), RENAME_SWAP):
        code = ctypes.get_errno()
        raise OSError(code, os.strerror(code), first)


def code_hash(app):
    return re.search(r"^CDHash=(\w+)", run("codesign", "-dvvv", app).stderr, re.M).group(1)


def settle_interrupted():
    for path in glob.glob(f"{BASE}/saved/*/pending.json"):
        wanted = read_json(path)["code_hash"]
        try:
            done = not os.path.isdir(APP) or code_hash(APP) == wanted
        except (Stop, AttributeError):
            done = True
        os.rename(path, f"{os.path.dirname(path)}/{'saved' if done else 'not-installed'}.json")


def drop_drafts():
    for draft in glob.glob(f"{BASE}/unfinished/[0-9]*"):
        shutil.rmtree(draft, ignore_errors=True)


def settle_undo():
    finished = []
    for path in glob.glob(f"{BASE}/saved/*/undoing.json"):
        place = os.path.dirname(path)
        marks = read_json(path)["folders"]
        done = [os.path.exists(live) and os.stat(live).st_ino == number for live, number in marks]
        if os.path.exists(f"{place}/saved.json"):
            if any(done) and not all(done):
                continue
            if all(done):
                os.rename(f"{place}/saved.json", f"{place}/undone.json")
        os.remove(path)
        if os.path.exists(f"{place}/undone.json"):
            finished.append(place)
    return finished


def room_for(size):
    free = shutil.disk_usage(HOME).free
    if free < size:
        raise Stop(f"{size >> 30} GB of free disk are needed and {free >> 30} GB are left")


def database_size():
    paths = [f"{DATA}/{name}" for name in DATABASE_FILES]
    return sum(os.path.getsize(path) for path in paths if os.path.exists(path))


@contextlib.contextmanager
def no_interruption():
    names = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
    before = {name: signal.signal(name, signal.SIG_IGN) for name in names}
    try:
        yield
    finally:
        for name, handler in before.items():
            signal.signal(name, handler)


def save_data(place):
    os.makedirs(f"{place}/userdata")
    for name in os.listdir(DATA):
        path = f"{DATA}/{name}"
        if name in NOT_SAVED or name in DATABASE_FILES:
            continue
        if os.path.isdir(path) or os.path.isfile(path):
            clone(path, f"{place}/userdata/{name}")
    copy_database(f"{DATA}/{DATABASE}", f"{place}/userdata/{DATABASE}")
    run("ditto", SUPPORT, f"{place}/support")


def install(only_look):
    settle_interrupted()
    if not only_look:
        drop_drafts()
    settle_undo()
    if glob.glob(f"{BASE}/saved/*/undoing.json"):
        raise Stop("the last undo was cut short; finish it with --undo first")
    releases = newest("releases", "release.json")
    if not releases:
        raise Stop("no checked build is there yet; run this script without --install first")
    place = releases[-1]
    release = read_json(f"{place}/release.json")
    if file_hash(f"{place}/T3.dmg") != release["sha256"]:
        raise Stop(f"{place}/T3.dmg is not the file that was checked")
    if not os.path.isdir(APP):
        raise Stop(f"{APP} is missing; bring the saved one back with --undo")
    try:
        verify(APP)
    except Stop as problem:
        raise Stop(f"the installed app is damaged; bring the saved one back with --undo ({problem})") from None
    kept = newest("saved", "saved.json")
    if kept and read_json(f"{kept[-1]}/saved.json")["sha256"] == release["sha256"]:
        raise Stop(f"this build of {release['tag']} is installed already")
    room_for(3 * database_size() + (4 << 30))
    stage = f"{BASE}/stage"
    shutil.rmtree(stage, ignore_errors=True)
    os.makedirs(stage)
    staged = f"{stage}/{os.path.basename(APP)}"
    copy_from_dmg(f"{place}/T3.dmg", staged)
    try:
        verify(staged, APP)
        if only_look:
            busy = busy_chats() if app_processes() else []
            print(f"{release['tag']} ({release['commit'][:10]}) is ready to install; nothing was changed")
            print("chats working now: " + ("; ".join(busy) or "none"))
            return
        if inside_app():
            raise Stop("run this in Terminal; inside T3 it would close itself halfway")
        refuse_if_busy()
        with no_interruption():
            put_in(staged, release)
    finally:
        shutil.rmtree(stage, ignore_errors=True)


def put_in(staged, release):
    name = stamp()
    place = f"{BASE}/saved/{name}"
    draft = f"{BASE}/unfinished/{name}"
    try:
        quit_app()
        save_data(draft)
        clone(APP, f"{draft}/old.app")
        verify(f"{draft}/old.app")
        must_be_closed()
        record = {"saved": time.time(), "sha256": release["sha256"], "replaced_by": release["commit"]}
        write_json(f"{draft}/pending.json", {**record, "code_hash": code_hash(staged)})
        os.makedirs(f"{BASE}/saved", exist_ok=True)
        os.rename(draft, place)
        os.sync()
        must_not_run()
        exchange(APP, staged)
        try:
            verify(APP)
        except BaseException:
            exchange(APP, staged)
            raise
        os.rename(f"{place}/pending.json", f"{place}/saved.json")
    except BaseException:
        shutil.rmtree(draft, ignore_errors=True)
        with contextlib.suppress(Exception):
            settle_interrupted()
        open_app()
        raise
    started = time.time()
    open_app()
    print(f"{release['tag']} is installed; the old app and data are in {place}")
    if report(started, "To go back, run this script with --undo"):
        prune()


def report(started, advice):
    answered = came_up(started)
    if answered:
        print("T3 is open and its server answers")
    else:
        print(f"T3 has not answered for 5 minutes. {advice}")
    return answered


def prune():
    saves = newest("saved", "saved.json")[:-KEPT] + newest("saved", "not-installed.json")[:-KEPT]
    old = [place for place in saves if not glob.glob(f"{glob.escape(place)}/replaced-*")]
    builds = newest("releases", "release.json")[-KEPT:]
    old += [place for place in glob.glob(f"{BASE}/releases/*") if place not in builds]
    for place in old:
        shutil.rmtree(place, ignore_errors=True)
    if old:
        print(f"older saves and builds removed: {len(old)}; the newest {KEPT} of each stay in {BASE}")


def several(count, thing):
    return f"{count} {thing}{'' if count == 1 else 's'}"


def leaving(place):
    cut_short = os.path.exists(f"{place}/undoing.json")
    since = "then" if cut_short else "the install"
    told = "the last undo was cut short after it had put the newer chats aside; " if cut_short else ""
    try:
        now = dict(read_database(f"{DATA}/{DATABASE}", CHATS))
        then = dict(read_database(f"{place}/userdata/{DATABASE}", CHATS, unused=True))
    except sqlite3.Error as problem:
        return f"{told}the chats made since {since} could not be counted ({problem}); all of them would leave T3"
    made = len(now.keys() - then.keys())
    changed = sum(now[chat] != then[chat] for chat in now.keys() & then.keys())
    newer = f"what is new in {several(changed, 'older chat')}"
    return f"{told}{several(made, 'chat')} made since {since} and {newer} would leave T3"


def agreed(question):
    if not sys.stdin or not sys.stdin.isatty():
        return False
    try:
        return input(f"{question} Type yes to go on: ").strip().lower() in ("y", "yes")
    except EOFError:
        return False


def undo(only_look):
    settle_interrupted()
    if not only_look:
        drop_drafts()
    if finished := settle_undo():
        print(f"the last undo was complete already; what it replaced is in {finished[0]}")
        return
    kept = newest("saved", "saved.json")
    if not kept:
        raise Stop(f"there is nothing to undo in {BASE}/saved")
    place = kept[-1]
    verify(f"{place}/old.app")
    if not holds_chats(f"{place}/userdata/{DATABASE}"):
        raise Stop(f"the saved chats in {place} are missing or damaged, so nothing was changed")
    print(f"{leaving(place)}.")
    print(f"They are not deleted: the undo keeps them in {place}, in a folder named replaced- and the time")
    if only_look:
        print(f"{place} is whole and would come back; nothing was changed")
        return
    if inside_app():
        raise Stop("run this in Terminal; inside T3 it would close itself halfway")
    if not agreed("Bring back the old app and its chats?"):
        raise Stop("the undo was not confirmed by a yes typed in Terminal, so nothing was changed")
    refuse_if_busy()
    room_for(database_size() + (4 << 30))
    with no_interruption():
        put_back(place)


def swap(path, other):
    if os.path.lexists(path):
        exchange(path, other)
    else:
        os.rename(other, path)


def swap_back(path, other):
    if os.path.lexists(other):
        exchange(path, other)
    else:
        os.rename(path, other)


def go_back(swapped):
    failed = []
    if swapped:
        with contextlib.suppress(Exception):
            quit_app()
    for path, other in reversed(swapped):
        try:
            swap_back(path, other)
        except OSError as problem:
            failed.append(f"{path} (now in {other}): {problem}")
    return failed


def bring_the_rest(data, target):
    for name in os.listdir(data):
        path = f"{data}/{name}"
        known = name in DATABASE_FILES or os.path.lexists(f"{target}/{name}")
        if not known and (os.path.isdir(path) or os.path.isfile(path)):
            clone(path, f"{target}/{name}")
    shutil.copystat(data, target)


def put_back(place):
    name = f"replaced-{stamp()}"
    aside = f"{place}/{name}"
    data, support = os.path.realpath(DATA), os.path.realpath(SUPPORT)
    pairs = [(data, f"{aside}/userdata"), (support, f"{aside}/support"), (APP, f"{aside}/new.app")]
    swapped = []
    os.makedirs(aside, mode=0o700)
    try:
        clone(f"{place}/userdata", f"{aside}/userdata")
        run("ditto", f"{place}/support", f"{aside}/support")
        clone(f"{place}/old.app", f"{aside}/new.app")
        verify(f"{aside}/new.app")
        quit_app()
        if os.path.isdir(data):
            bring_the_rest(data, f"{aside}/userdata")
        os.sync()
        must_be_closed()
        write_json(f"{place}/undoing.json", {"folders": [[path, os.stat(other).st_ino] for path, other in pairs]})
        for path, other in pairs:
            must_not_run()
            swap(path, other)
            swapped.append((path, other))
        must_not_run()
    except BaseException as problem:
        failed = go_back(swapped)
        if not failed:
            with contextlib.suppress(OSError):
                os.makedirs(f"{BASE}/unfinished", exist_ok=True)
                os.rename(aside, f"{BASE}/unfinished/{name}")
            with contextlib.suppress(OSError):
                os.remove(f"{place}/undoing.json")
        open_app()
        if failed:
            raise Stop(f"{problem}. Not put back: {'; '.join(failed)}. No chat is lost; run --undo again") from None
        if swapped:
            print(f"the undo was taken back; anything written while it ran is in {BASE}/unfinished/{name}")
        raise
    os.rename(f"{place}/saved.json", f"{place}/undone.json")
    os.remove(f"{place}/undoing.json")
    started = time.time()
    open_app()
    print("the old app and its chats are back; the newer ones are in:")
    for folder in sorted(glob.glob(f"{glob.escape(place)}/replaced-*")):
        print(f"  {folder}")
    report(started, f"The old app is in place already; its logs are in {DATA}/logs")


def main():
    if sys.version_info < (3, 11):
        found = ".".join(str(part) for part in sys.version_info[:3])
        sys.exit(f"stop: this script needs Python 3.11 or newer and was started with {found}; nothing was changed")
    parser = argparse.ArgumentParser(
        description="Bring the newest T3 Code release into the drew branch, check it and build the app. "
        "Building never closes T3. Installing and undoing are separate steps, run from Terminal."
    )
    steps = parser.add_mutually_exclusive_group()
    steps.add_argument("--rebuild", action="store_true", help="check and build even when no release is newer")
    steps.add_argument("--install", action="store_true", help="put the newest checked build in, if no chat is working")
    steps.add_argument("--undo", action="store_true", help="bring back the app and chats saved by the last install")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="say what would happen and change no branch, file or app; "
        "for an update it fetches the release tag and lists the files that would clash with drew",
    )
    parser.add_argument(
        "--against",
        metavar="REF",
        help="with --dry-run: compare drew with this tag, branch or commit, such as upstream/main, "
        "in place of the newest release",
    )
    chosen = parser.parse_args()
    if chosen.against and (not chosen.dry_run or chosen.install or chosen.undo):
        parser.error("--against only goes with --dry-run, without --install or --undo")
    try:
        with one_at_a_time():
            if chosen.install:
                install(chosen.dry_run)
            elif chosen.undo:
                undo(chosen.dry_run)
            else:
                update(chosen.rebuild, chosen.dry_run, chosen.against)
    except Stop as reason:
        sys.exit(f"stop: {reason}")
    except sqlite3.Error as reason:
        sys.exit(f"stop: a database could not be read or copied: {reason}")
    except OSError as reason:
        kind = "macOS refused a file change" if reason.errno in (errno.EPERM, errno.EACCES) else "a file step failed"
        sys.exit(f"stop: {kind}: {reason}")


if __name__ == "__main__":
    main()
