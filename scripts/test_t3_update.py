import contextlib
import importlib.util
import io
import json
import os
import plistlib
import pty
import shutil
import sqlite3
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
SPEC = importlib.util.spec_from_file_location("t3_update", f"{HERE}/t3-update.py")


def git(folder, *args):
    done = subprocess.run(["git", "-C", folder, *args], capture_output=True, text=True)
    if done.returncode:
        raise AssertionError(done.stderr)
    return done.stdout.strip()


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as out:
        out.write(text)


def read(path):
    with open(path) as source:
        return source.read()


def load(root):
    tool = importlib.util.module_from_spec(SPEC)
    SPEC.loader.exec_module(tool)
    replace(tool, HOME=root, BASE=f"{root}/base", SIGNING=f"{root}/none")
    return tool


def replace(tool, **values):
    for name, value in values.items():
        setattr(tool, name, value)


def make_harmless(tool, root):
    replace(
        tool,
        APP=f"{root}/Applications/T3.app",
        DATA=f"{root}/t3/userdata",
        SUPPORT=f"{root}/support",
        copy_from_dmg=lambda dmg, target: tool.clone(f"{root}/new.app", target),
        requirement=lambda app: 'identifier "com.t3tools.t3code"',
        app_processes=lambda: [],
        database_users=lambda: [],
        quit_app=lambda: None,
        open_app=lambda: None,
        came_up=lambda since: True,
        room_for=lambda size: None,
        agreed=lambda question: True,
    )


def die_at(root, action, name, count):
    tool, calls = load(root), []
    make_harmless(tool, root)
    real = getattr(tool, name)

    def last(*args):
        calls.append(args)
        if len(calls) > int(count):
            os._exit(9)
        return real(*args)

    setattr(tool, name, last)
    getattr(tool, action)(False)


def pack(app, package):
    first, last = b"another file", json.dumps(package).encode()
    files = {"a.js": {"size": len(first), "offset": "0"}, "package.json": {"size": len(last), "offset": str(len(first))}}
    header = json.dumps({"files": files}).encode()
    padded = header + bytes(-len(header) % 4)
    with open(f"{app}/Contents/Resources/app.asar", "wb") as out:
        out.write(struct.pack("<4I", 4, len(padded) + 8, len(padded) + 4, len(header)) + padded + first + last)


def undo_asking(root):
    tool = load(root)
    ask = tool.agreed
    make_harmless(tool, root)
    tool.agreed = ask
    try:
        tool.undo(False)
    except tool.Stop as reason:
        sys.exit(f"stop: {reason}")


class Case(unittest.TestCase):
    def setUp(self):
        self.root = os.path.realpath(tempfile.mkdtemp(prefix="t3-update-"))
        self.addCleanup(shutil.rmtree, self.root, ignore_errors=True)
        self.tool = load(self.root)

    def set(self, **values):
        replace(self.tool, **values)

    def make_app(self, app, text, package=None, feed=False):
        write(f"{app}/Contents/MacOS/T3", f"#!/bin/sh\necho {text}\n")
        os.chmod(f"{app}/Contents/MacOS/T3", 0o755)
        with open(f"{app}/Contents/Info.plist", "wb") as out:
            plistlib.dump({"CFBundleIdentifier": "com.t3tools.t3code", "CFBundleExecutable": "T3"}, out)
        write(f"{app}/Contents/Resources/app.asar", "not an archive")
        if package is not None:
            pack(app, package)
        if feed:
            write(f"{app}/Contents/Resources/app-update.yml", "provider: github\n")
        subprocess.run(["codesign", "-s", "-", app], check=True, capture_output=True)

    def quiet(self, action, *args):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            action(*args)
        return out.getvalue()


class Starting(Case):
    def test_an_old_python_is_refused_at_once(self):
        with mock.patch.object(sys, "version_info", (3, 10, 4)), mock.patch.object(sys, "argv", ["t3-update.py", "--help"]):
            with self.assertRaisesRegex(SystemExit, "needs Python 3.11 or newer and was started with 3.10.4"):
                self.quiet(self.tool.main)


class Merging(Case):
    def setUp(self):
        super().setUp()
        self.up, self.repo = f"{self.root}/up", f"{self.root}/repo"
        os.makedirs(self.up)
        git(self.up, "init", "-b", "main")
        for name, value in (("user.name", "t"), ("user.email", "t@example.com"), ("commit.gpgsign", "false")):
            git(self.up, "config", name, value)
        self.release({"a.txt": "one\n", "b.txt": "one\n"}, "v0.1.18")
        git(self.root, "clone", "-o", "upstream", self.up, self.repo)
        for name, value in (("user.name", "t"), ("user.email", "t@example.com"), ("commit.gpgsign", "false")):
            git(self.repo, "config", name, value)
        git(self.repo, "switch", "-c", "drew")
        write(f"{self.repo}/a.txt", "ours\n")
        git(self.repo, "commit", "-am", "ours")
        self.set(REPO=self.repo)
        self.old = git(self.repo, "rev-parse", "drew")

    def release(self, files, tag):
        for name, text in files.items():
            write(f"{self.up}/{name}", text)
        git(self.up, "add", ".")
        git(self.up, "commit", "-m", tag)
        git(self.up, "tag", tag)

    def test_nothing_newer(self):
        git(self.up, "tag", "v0.1.19-nightly.20270101.1")
        said = self.quiet(self.tool.update, False, False)
        self.assertIn("nothing newer", said)
        self.assertFalse(os.path.exists(f"{self.repo}-update"))

    def look(self, *extra):
        before = git(self.repo, "for-each-ref", "refs/heads", "refs/remotes") + git(self.repo, "status", "--porcelain")
        with mock.patch.object(sys, "argv", ["t3-update.py", "--dry-run", *extra]):
            said = self.quiet(self.tool.main)
        after = git(self.repo, "for-each-ref", "refs/heads", "refs/remotes") + git(self.repo, "status", "--porcelain")
        self.assertEqual((after, os.path.exists(f"{self.repo}-update")), (before, False))
        return said.splitlines()

    def test_a_dry_run_lists_clashes_with_our_commits(self):
        odd = "docs/[id] \u00e9.txt"
        self.commit_ours(odd, "ours\n")
        write(f"{self.repo}/z.txt", "ours\n")
        git(self.repo, "add", "z.txt")
        git(self.repo, "commit", "--amend", "--no-edit")
        self.release({"b.txt": "two\n"}, "v0.1.19")
        day = git(self.up, "log", "-1", "--format=%cs")
        last = "it would be merged into drew, checked and built; only the tag was fetched"
        first = f"v0.1.19 ({day}), the newest T3 Code release, adds 1 upstream commit to drew"
        self.assertEqual(self.look(), [first, "no clashes", last])
        self.release({"a.txt": "theirs\n", odd: "theirs\n", "z.txt": "theirs\n"}, "v0.1.20")
        ours, more = git(self.repo, "log", "--format=%h %s", "-2", "drew").splitlines()[::-1]
        listed = [
            "clashes in 3 files, each with the commits on drew that touched it:",
            *("  a.txt", f"    {ours}", f"  {odd}", "  z.txt", f"    {more}"),
        ]
        first = f"v0.1.20 ({day}), the newest T3 Code release, adds 2 upstream commits to drew"
        self.assertEqual(self.look(), [first, *listed, last])

    def test_a_dry_run_compares_with_a_given_ref(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.release({"b.txt": "three\n"}, "v0.1.20-nightly.1")
        self.release({"a.txt": "theirs\n"}, "later")
        git(self.up, "tag", "-d", "later")
        day, same = git(self.up, "log", "-1", "--format=%cs"), "no branch and no file was changed"
        nightly = f"v0.1.20-nightly.1 ({day}) adds 2 upstream commits to drew"
        self.assertEqual(self.look("--against", "v0.1.20-nightly.1"), [nightly, "no clashes", same])
        said = self.look("--against", "upstream/main")
        self.assertEqual(said[0], f"upstream/main ({day}) adds 3 upstream commits to drew")
        self.assertEqual((said[2], said[-1]), ("  a.txt", same))
        self.assertEqual(self.look("--against", "v0.1.18"), [f"nothing newer: drew already holds v0.1.18 ({day})", same])
        for name in ("upstream/none", "none"):
            with self.assertRaisesRegex(SystemExit, "stop: .* has (no|a) .*none"):
                self.look("--against", name)

    def test_against_is_only_for_looking(self):
        for others in ((), ("--rebuild",), ("--dry-run", "--install"), ("--dry-run", "--undo")):
            said = io.StringIO()
            with mock.patch.object(sys, "argv", ["t3-update.py", "--against", "v0.1.18", *others]):
                with self.subTest(others), contextlib.redirect_stderr(said), self.assertRaises(SystemExit):
                    self.tool.main()
            self.assertIn("--against only goes with --dry-run", said.getvalue())

    def test_versions_compare_as_numbers(self):
        self.release({"b.txt": "nine\n"}, "v0.1.9")
        self.assertEqual(self.tool.newest_release(), "v0.1.18")

    def test_clean_merge_leaves_the_branch_until_built(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        folder = self.tool.merge(self.tool.newest_release())
        self.assertEqual((read(f"{folder}/a.txt"), read(f"{folder}/b.txt")), ("ours\n", "two\n"))
        self.assertEqual(git(folder, "log", "-1", "--format=%B"), "[sw] Merge T3 Code v0.1.19")
        self.assertEqual(git(self.repo, "rev-parse", "drew"), self.old)
        self.quiet(self.tool.take_into_branch, git(folder, "rev-parse", "HEAD"))
        self.assertEqual(read(f"{self.repo}/b.txt"), "two\n")

    def test_conflict_names_files_and_resumes(self):
        self.release({"a.txt": "theirs\n"}, "v0.1.19")
        tag = self.tool.newest_release()
        for _ in range(2):
            with self.assertRaisesRegex(self.tool.Stop, r"conflicts in:\n  a\.txt\n"):
                self.tool.merge(tag)
        folder = f"{self.repo}-update"
        git(folder, "commit", "-am", "left in")
        with self.assertRaisesRegex(self.tool.Stop, "conflict markers"):
            self.tool.merge(tag)
        write(f"{folder}/a.txt", "both\n")
        with self.assertRaisesRegex(self.tool.Stop, "not committed"):
            self.tool.merge(tag)
        git(folder, "commit", "-am", "resolved")
        write(f"{self.repo}/c.txt", "later\n")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-m", "later work")
        self.tool.merge(tag)
        self.assertEqual((read(f"{folder}/a.txt"), read(f"{folder}/c.txt")), ("both\n", "later\n"))

    def build(self, tag, during=lambda name: None, trial=lambda *args: None, copy=None, verify=lambda *args: None):
        folder, calls = self.tool.merge(tag), []
        os.makedirs(self.tool.BASE, exist_ok=True)

        def logged(name, args, cwd, env):
            calls.append((name, args, env))
            during(name)
            if name == "build":
                write(f"{args[args.index('--output-dir') + 1]}/T3.dmg", "dmg")

        self.set(logged=logged, copy_from_dmg=copy or (lambda dmg, target: os.mkdir(target)))
        self.set(verify=verify, try_app=trial)
        self.quiet(self.tool.build, folder, tag)
        return calls

    def update(self, during, checking=lambda folder: None):
        calls, place = [], f"{self.root}/base/releases/r"
        os.makedirs(place)

        def build(folder, tag):
            during()
            return place, {"tag": tag, "commit": git(folder, "rev-parse", "HEAD"), "built": 1}

        self.set(build=build, prepare=lambda folder: ({}, []))

        def check(folder, *args):
            calls.append(git(folder, "rev-parse", "HEAD"))
            checking(folder)

        self.set(check=check)
        with mock.patch("os.nice"):
            said = self.quiet(self.tool.update, False, False)
        return calls, self.tool.read_json(f"{place}/release.json")["commit"], said

    def commit_ours(self, name, text):
        write(f"{self.repo}/{name}", text)
        git(self.repo, "add", name)
        git(self.repo, "commit", "-m", "more")

    def test_a_build_carries_the_version_of_the_release(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.set(prepare=lambda folder: ({"T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR": "true"}, ["npx"]))
        name, command, _ = self.build(self.tool.newest_release())[-1]
        self.assertEqual((name, command[command.index("--build-version") + 1]), ("build", "0.1.19"))

    def test_a_build_is_told_where_new_releases_appear(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.set(prepare=lambda folder: ({"T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR": "true"}, ["npx"]))
        name, _, env = self.build(self.tool.newest_release())[-1]
        self.assertEqual((name, env["T3CODE_DESKTOP_UPDATE_REPOSITORY"]), ("build", "pingdotgg/t3code"))

    def test_checks_run_where_no_folder_is_hidden_and_log_everything(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.set(BASE=f"{self.root}/.base", prepare=lambda folder: ({"T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR": "true"}, ["npx"]))
        name, command, env = self.build(self.tool.newest_release())[0]
        self.assertEqual((name, "--compact" in command), ("checks", False))
        for path in (env["HOME"], env["TMPDIR"]):
            self.assertNotIn("/.", path)

    def check_with(self, failed, steps, passes_alone, count=None, extra=""):
        fake = f"{self.root}/tools.py"
        lines = [f"\x1b[41m FAIL \x1b[49m |t3| {name}" for name in failed]
        files = len({name.split(" ")[0] for name in failed})
        parts = ["> vp check  pass  1.0s", "fine", "", "> vp test (9 files)  FAIL  2.0s", *lines]
        parts += [f" Test Files  {files if count is None else count} failed | 1 passed (9)", extra, ""]
        parts += ["> vp react compiler (2 files)  pass  1.0s", "", "check:changed summary", *steps]
        write(f"{self.root}/said.txt", "\n".join(parts) + "\n")
        code = (
            "import sys\n"
            f"open({self.root + '/calls'!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
            f"if sys.argv[1] == 'node': print(open({self.root + '/said.txt'!r}).read())\n"
            f"sys.exit(sys.argv[1] == 'node' or sys.argv[-1] not in {passes_alone!r})\n"
        )
        write(fake, code)
        write(f"{self.root}/calls", "")
        out, stopped = io.StringIO(), None
        with contextlib.redirect_stdout(out):
            try:
                self.tool.check(self.repo, "v0.1.18", dict(os.environ), [sys.executable, fake])
            except self.tool.Stop as reason:
                stopped = str(reason)
        return out.getvalue(), stopped, read(f"{self.root}/calls").splitlines()[1:]

    def test_a_failed_test_gets_one_more_run_alone(self):
        for name in ("apps/server/src/a.test.ts", "apps/web/src/b.test.tsx"):
            self.commit_ours(name, "test\n")
        a, b = "apps/server/src/a.test.ts", "apps/web/src/b.test.tsx"
        failed = ["src/a.test.ts > group > one", "src/a.test.ts > two", "src/b.test.tsx [ src/b.test.tsx ]"]
        only = ["  pass  check  1.0s", "  FAIL  test (9 files)  2.0s"]
        said, stopped, calls = self.check_with(failed, only, [a, b])
        self.assertEqual((stopped, calls), (None, [f"vp test run {a}", f"vp test run {b}"]))
        wanted = [f"  {a}: group > one", f"  {a}: two", f"  {b}: the whole file"]
        self.assertEqual(said.splitlines()[-4:][1:], wanted)
        self.assertIn("passed only in a second run", said.splitlines()[-4])
        said, stopped, calls = self.check_with(failed, only, [a])
        self.assertIn("checks-again-2 failed, nothing was installed", stopped)
        self.assertEqual((len(calls), "checks: passed" in said), (2, False))

    def test_other_failures_get_no_second_run(self):
        a = "apps/server/src/a.test.ts"
        self.commit_ours(a, "test\n")
        failed, only = ["src/a.test.ts > one"], ["  FAIL  test (9 files)  2.0s"]
        for case in (
            {"steps": [*only, "  FAIL  check  1.0s"]},
            {"steps": [*only, "  TIMEOUT  knip  killed after 3600s"]},
            {"steps": ["  TIMEOUT  test (9 files)  killed after 3600s"]},
            {"steps": ["  FAIL  react compiler (2 files)  1.0s"]},
            {"steps": only, "count": 2},
            {"steps": only, "extra": "     Errors  1 error"},
            {"steps": only, "failed": ["src/gone.test.ts > one"]},
            {"steps": only, "failed": []},
            {"steps": []},
        ):
            with self.subTest(case=case):
                _, stopped, calls = self.check_with(**{"failed": failed, "passes_alone": [a], **case})
                self.assertIn("checks failed, nothing was installed", stopped or "")
                self.assertEqual(calls, [])

    def test_a_build_that_would_not_only_notify_is_refused(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.set(prepare=lambda folder: ({"T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR": "true"}, ["npx"]))
        self.set(requirement=lambda app: 'identifier "com.t3tools.t3code"')
        tag, verify, clone = self.tool.newest_release(), self.tool.verify, self.tool.clone
        feed, mark, marked = "lacks app-update.yml", "lacks the t3codeLocalBuild mark", {"t3codeLocalBuild": True}
        for number, (package, with_feed, wanted) in enumerate((
            (marked, False, [feed]),
            ({"name": "t3code"}, True, [mark]),
            ({"t3codeLocalBuild": False}, True, [mark]),
            (None, False, [feed, mark]),
            (marked, True, []),
        )):
            app, tried = f"{self.root}/built{number}.app", []
            self.make_app(app, "built", package, with_feed)
            built = {"copy": lambda dmg, target: clone(app, target), "verify": verify}
            with self.subTest(package=package, feed=with_feed):
                if not wanted:
                    self.build(tag, trial=lambda *args: tried.append(args), **built)
                    self.assertEqual(len(tried), 1)
                    continue
                with self.assertRaises(self.tool.Stop) as stopped:
                    self.build(tag, trial=lambda *args: tried.append(args), **built)
                said = str(stopped.exception)
                self.assertEqual(([part for part in (feed, mark) if part in said], tried), (wanted, []))

    def test_a_monitor_is_reused_only_with_its_own_source(self):
        monitor, package = "native/resource-monitor", '{"packageManager": "pnpm@1", "engines": {"node": "1"}}'
        files = {f"{monitor}/src/main.rs": "one", ".gitignore": "target/\n", "package.json": package}
        self.release(files, "v0.1.19")
        git(self.repo, "fetch", "--tags", "upstream")
        git(self.repo, "merge", "v0.1.19")
        kept, folder = f"{self.repo}/{monitor}/target", f"{self.repo}-update"
        write(f"{kept}/monitor", "built from one")

        def rust(name):
            if name == "build" and not os.path.exists(f"{folder}/{monitor}/target/monitor"):
                write(f"{folder}/{monitor}/target/monitor", "built from two")

        def reused(tag, cargo):
            with mock.patch.object(self.tool.shutil, "which", lambda name: cargo):
                env = self.build(tag, rust)[-1][2]
            return "T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR" in env, read(f"{folder}/{monitor}/target/monitor")

        self.assertEqual(reused("v0.1.19", None), (True, "built from one"))
        self.release({f"{monitor}/src/main.rs": "two"}, "v0.1.20")
        git(self.repo, "fetch", "--tags", "upstream")
        git(self.repo, "merge", "v0.1.20")
        with self.assertRaisesRegex(self.tool.Stop, "needs Rust, which is not installed. Install it with rustup"):
            reused("v0.1.20", None)
        self.assertEqual(reused("v0.1.20", "/bin/cargo"), (False, "built from two"))
        self.assertEqual(reused("v0.1.20", None), (True, "built from two"))

    def test_a_missing_or_damaged_monitor_record_is_assumed_aloud(self):
        monitor = "native/resource-monitor"
        self.release({f"{monitor}/src/main.rs": "one", ".gitignore": "target/\n"}, "v0.1.19")
        git(self.repo, "fetch", "--tags", "upstream")
        git(self.repo, "merge", "v0.1.19")
        record = f"{self.repo}/{monitor}/target/built-from.json"
        write(f"{self.repo}/{monitor}/target/monitor", "built from one")
        folder = self.tool.merge("v0.1.19")
        source = git(self.repo, "rev-parse", f"drew:{monitor}")
        for damage in (None, "", "{", "{}", "[]", "null"):
            if damage is not None:
                write(record, damage)
            with self.subTest(damage):
                said = self.quiet(self.tool.reuse_monitor, folder)
                self.assertIn("On this first use the record is assumed, not checked", said)
                self.assertEqual(self.tool.read_json(record), {"source": source})
        self.assertEqual(self.quiet(self.tool.reuse_monitor, folder), "")

    def test_edits_in_the_way_stop_before_the_build(self):
        self.release({"b.txt": "two\n", "new.txt": "two\n"}, "v0.1.19")
        write(f"{self.repo}/a.txt", "an edit the merge leaves alone\n")
        write(f"{self.repo}/b.txt", "an edit in the way\n")
        write(f"{self.repo}/new.txt", "an untracked file in the way\n")
        with self.assertRaisesRegex(self.tool.Stop, r"uncommitted edits in .*:\n  b\.txt\n  new\.txt\nCommit"):
            self.tool.merge(self.tool.newest_release())
        git(self.repo, "checkout", "b.txt")
        os.remove(f"{self.repo}/new.txt")
        self.assertEqual(self.update(lambda: None)[0], [])
        self.assertEqual(read(f"{self.repo}/a.txt"), "an edit the merge leaves alone\n")
        self.assertEqual(read(f"{self.repo}/b.txt"), "two\n")

    def test_an_unfinished_merge_stops_before_the_build(self):
        git(self.repo, "switch", "-c", "side")
        self.commit_ours("side.txt", "side\n")
        git(self.repo, "switch", "drew")
        self.release({"b.txt": "two\n"}, "v0.1.19")
        tag = self.tool.newest_release()
        for step in ("merge", "cherry-pick"):
            git(self.repo, step, "--no-commit", *(["--no-ff"] if step == "merge" else []), "side")
            if step == "cherry-pick":
                git(self.repo, "update-ref", "CHERRY_PICK_HEAD", "side")
            with self.subTest(step), self.assertRaisesRegex(self.tool.Stop, f"a {step} in .* is not finished"):
                self.tool.merge(tag)
            git(self.repo, "reset", "--merge")
        self.tool.merge(tag)

    def test_a_branch_open_elsewhere_stops_before_the_build(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        git(self.repo, "switch", "--detach")
        git(self.repo, "worktree", "add", f"{self.root}/elsewhere", "drew")
        tag = self.tool.newest_release()
        with self.assertRaisesRegex(self.tool.Stop, "could not move to the merge"):
            self.tool.merge(tag)
        git(self.repo, "worktree", "remove", f"{self.root}/elsewhere")
        self.update(lambda: None)
        self.assertEqual(git(self.repo, "show", "drew:b.txt"), "two")

    def test_commits_made_during_a_build_are_checked_too(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        checked, built, said = self.update(lambda: self.commit_ours("c.txt", "later\n"))
        now = git(self.repo, "rev-parse", "drew")
        self.assertEqual(checked, [now])
        self.assertNotEqual(built, now)
        git(self.repo, "merge-base", "--is-ancestor", built, "drew")
        self.assertEqual((read(f"{self.repo}/b.txt"), read(f"{self.repo}/c.txt")), ("two\n", "later\n"))
        self.assertIn("are not in this build; --rebuild", said)

    def test_a_branch_that_moves_twice_is_checked_twice(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        later = ["d.txt"]
        again = lambda folder: later and self.commit_ours(later.pop(), "later still\n")
        checked, _, _ = self.update(lambda: self.commit_ours("c.txt", "later\n"), again)
        self.assertEqual((len(checked), checked[-1]), (2, git(self.repo, "rev-parse", "drew")))
        self.assertEqual((read(f"{self.repo}/c.txt"), read(f"{self.repo}/d.txt")), ("later\n", "later still\n"))

    def test_a_commit_after_the_last_check_moves_nothing(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        real = self.tool.write_json

        def write_json(path, value):
            self.commit_ours("d.txt", "too late\n")
            real(path, value)

        self.set(write_json=write_json)
        with self.assertRaisesRegex(self.tool.Stop, "drew could not move to the build"):
            self.update(lambda: self.commit_ours("c.txt", "later\n"))
        self.assertEqual(git(self.repo, "show", "drew", "--name-only", "--format="), "d.txt")
        self.assertEqual(read(f"{self.repo}/b.txt"), "one\n")
        self.assertEqual(self.tool.newest("releases", "release.json"), [])

    def test_a_merge_changed_during_its_check_moves_nothing(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")

        def commit(folder):
            git(folder, "commit", "--allow-empty", "-m", "not checked")

        for change in (commit, lambda folder: write(f"{folder}/left.txt", "not committed")):
            with self.assertRaisesRegex(self.tool.Stop, "changed during the build"):
                self.update(lambda: self.commit_ours("c.txt", f"{change}\n"), change)
            self.assertEqual(git(self.repo, "log", "-1", "--format=%s", "drew"), "more")
            self.assertEqual(self.tool.newest("releases", "release.json"), [])
            os.rmdir(f"{self.root}/base/releases/r")

    def test_a_clash_made_during_a_build_moves_nothing(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        with self.assertRaisesRegex(self.tool.Stop, r"conflicts in:\n  b\.txt"):
            self.update(lambda: self.commit_ours("b.txt", "ours too\n"))
        self.assertEqual(git(self.repo, "log", "-1", "--format=%s", "drew"), "more")
        self.assertEqual(self.tool.newest("releases", "release.json"), [])

    def test_a_cut_short_trial_leaves_no_copy_of_the_chats(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        self.set(prepare=lambda folder: ({"T3CODE_DESKTOP_REUSE_RESOURCE_MONITOR": "true"}, ["npx"]))
        write(f"{self.tool.BASE}/check-killed/t3/userdata/statev2.sqlite", "left by a kill")
        copies = []

        def copy_database(source, target, **options):
            write(target, "chats")
            copies.append(target)
            raise KeyboardInterrupt

        self.set(copy_database=copy_database)
        with self.assertRaises(KeyboardInterrupt):
            self.build(self.tool.newest_release(), trial=self.tool.try_app)
        self.assertEqual(len(copies), 1)
        self.assertEqual([name for name in os.listdir(self.tool.BASE) if name.startswith("check-")], [])

    def test_failed_build_moves_nothing(self):
        self.release({"b.txt": "two\n"}, "v0.1.19")
        with mock.patch.object(self.tool, "build", side_effect=self.tool.Stop("no")), mock.patch("os.nice"):
            with self.assertRaises(self.tool.Stop):
                self.quiet(self.tool.update, False, False)
        self.assertEqual(git(self.repo, "rev-parse", "drew"), self.old)


class Reading(Case):
    def setUp(self):
        super().setUp()
        self.path = f"{self.root}/closed.sqlite"
        with contextlib.closing(sqlite3.connect(self.path)) as made:
            made.execute("pragma journal_mode=wal")
            made.execute("create table orchestration_v2_projection_threads (title)")
            made.execute("insert into orchestration_v2_projection_threads values ('before')")
            made.commit()
            made.execute("pragma wal_checkpoint(truncate)")
        for end in ("-wal", "-shm"):
            with contextlib.suppress(FileNotFoundError):
                os.remove(self.path + end)

    def test_a_cleanly_closed_database_is_read_and_copied(self):
        wanted = "select title from orchestration_v2_projection_threads"
        self.assertEqual(self.tool.read_database(self.path, wanted), [("before",)])
        self.assertEqual(self.tool.copy_database(self.path, f"{self.root}/copy.sqlite"), 1)
        self.assertEqual(self.tool.read_database(f"{self.root}/copy.sqlite", wanted), [("before",)])

    def test_a_missing_database_is_not_made(self):
        with self.assertRaises(sqlite3.OperationalError):
            self.tool.read_database(f"{self.root}/missing.sqlite", "select 1 from sqlite_master")
        self.assertFalse(os.path.exists(f"{self.root}/missing.sqlite"))

    def test_changes_left_in_the_log_are_never_skipped(self):
        real, opened = sqlite3.connect, []

        def refuse(name, **options):
            opened.append(name)
            return real(f"file:{self.root}/missing?mode=ro", **options)

        write(f"{self.path}-wal", "left")
        with mock.patch.object(sqlite3, "connect", refuse), self.assertRaises(sqlite3.OperationalError):
            self.tool.read_database(self.path, "select 1")
        self.assertEqual(opened, [f"file:{self.path}?mode=ro"])


class Swapping(Case):
    def setUp(self):
        super().setUp()
        self.app, self.data = f"{self.root}/Applications/T3.app", f"{self.root}/t3/userdata"
        self.support = f"{self.root}/support"
        make_harmless(self.tool, self.root)
        self.make_app(self.app, "old")
        self.make_app(f"{self.root}/new.app", "new", {"t3codeLocalBuild": True}, feed=True)
        write(f"{self.data}/settings.json", "old settings")
        write(f"{self.data}/secrets/key", "secret")
        write(f"{self.support}/Preferences", "old")
        self.chats = sqlite3.connect(f"{self.data}/statev2.sqlite")
        self.chats.execute("pragma journal_mode=wal")
        self.chats.execute(
            "create table orchestration_v2_projection_threads "
            "(title, thread_id integer primary key, updated_at default 1, deleted_at, payload_json default '{}')"
        )
        self.add_chat("before")
        write(f"{self.root}/base/releases/r/T3.dmg", "dmg")
        record = {"tag": "v0.1.19", "commit": "c" * 40, "built": 1, "sha256": self.tool.file_hash(f"{self.root}/base/releases/r/T3.dmg")}
        self.tool.write_json(f"{self.root}/base/releases/r/release.json", record)
        self.opened = []
        self.set(open_app=lambda: self.opened.append(self.which()))

    def which(self):
        return subprocess.run([f"{self.app}/Contents/MacOS/T3"], capture_output=True, text=True).stdout.strip()

    def add_chat(self, title):
        self.chats.execute("insert into orchestration_v2_projection_threads (title) values (?)", (title,))
        self.chats.commit()

    def titles(self, path=None):
        connection = sqlite3.connect(path or f"{self.data}/statev2.sqlite")
        found = [row[0] for row in connection.execute("select title from orchestration_v2_projection_threads")]
        connection.close()
        return found

    def saved(self):
        return self.tool.newest("saved", "saved.json")

    def test_install_and_undo_keep_every_chat(self):
        self.quiet(self.tool.install, False)
        self.assertEqual((self.which(), self.opened), ("new", ["new"]))
        place = self.saved()[0]
        self.assertFalse(os.path.exists(f"{place}/userdata/secrets"))
        self.add_chat("after")
        self.chats.close()
        write(f"{self.data}/settings.json", "new settings")
        with self.assertRaisesRegex(self.tool.Stop, "installed already"):
            self.tool.install(False)
        self.quiet(self.tool.undo, False)
        self.assertEqual((self.which(), self.titles()), ("old", ["before"]))
        self.assertEqual(read(f"{self.data}/settings.json"), "old settings")
        self.assertEqual(read(f"{self.data}/secrets/key"), "secret")
        aside = next(f"{place}/{name}" for name in os.listdir(place) if name.startswith("replaced-"))
        self.assertEqual(self.titles(f"{aside}/userdata/statev2.sqlite"), ["before", "after"])
        self.assertTrue(os.path.isdir(f"{aside}/new.app"))
        with self.assertRaisesRegex(self.tool.Stop, "nothing to undo"):
            self.tool.undo(False)

    def test_install_that_fails_anywhere_changes_nothing(self):
        for step in ("quit_app", "save_data", "clone", "must_be_closed", "exchange", "code_hash", "write_json"):
            with self.subTest(step):
                real = getattr(self.tool, step)
                broken = mock.Mock(side_effect=OSError(1, step))
                if step == "clone":
                    broken = lambda a, b: real(a, b) if a != self.app else (_ for _ in ()).throw(OSError(1, step))
                with mock.patch.object(self.tool, step, broken), self.assertRaises(OSError):
                    self.quiet(self.tool.install, False)
                self.assertEqual((self.which(), self.titles(), self.saved()), ("old", ["before"], []))
                self.assertEqual(self.opened.pop(), "old")

    def test_a_bad_app_after_the_swap_goes_back(self):
        real, seen = self.tool.verify, []

        def verify(app, signed_like=None):
            if app == self.app and self.which() == "new":
                seen.append(app)
                raise self.tool.Stop("damaged")
            real(app, signed_like)

        with mock.patch.object(self.tool, "verify", verify), self.assertRaises(self.tool.Stop):
            self.quiet(self.tool.install, False)
        self.assertEqual((len(seen), self.which(), self.saved()), (1, "old", []))

    def test_undo_that_fails_puts_all_back(self):
        self.quiet(self.tool.install, False)
        self.add_chat("after")
        self.chats.close()
        for step in ("quit_app", "must_be_closed", "write_json", "exchange", "must_not_run"):
            with self.subTest(step):
                broken = mock.Mock(side_effect=OSError(1, step))
                with mock.patch.object(self.tool, step, broken), self.assertRaises(OSError):
                    self.quiet(self.tool.undo, False)
                self.assertEqual((self.which(), self.titles()), ("new", ["before", "after"]))
                self.assertEqual(read(f"{self.support}/Preferences"), "old")
                self.assertEqual(len(self.saved()), 1)

    def test_a_kill_around_the_swap_is_settled(self):
        self.quiet(self.tool.install, False)
        place = self.saved()[0]
        record = {**self.tool.read_json(f"{place}/saved.json"), "code_hash": self.tool.code_hash(self.app)}
        os.remove(f"{place}/saved.json")
        self.tool.write_json(f"{place}/pending.json", record)
        self.tool.settle_interrupted()
        self.assertEqual(self.saved(), [place])
        os.remove(f"{place}/saved.json")
        self.tool.write_json(f"{place}/pending.json", {**record, "code_hash": "other"})
        self.tool.settle_interrupted()
        self.assertEqual(self.saved(), [])

    def killed(self, action, name, count):
        call = [sys.executable, os.path.abspath(__file__), "die_at", self.root, action, name, str(count)]
        done = subprocess.run(call, capture_output=True, text=True)
        self.assertEqual(done.returncode, 9, done.stderr)

    def test_the_copy_of_a_killed_install_goes_once_settled(self):
        self.chats.close()
        unfinished = f"{self.root}/base/unfinished"
        write(f"{unfinished}/replaced-x/userdata/statev2.sqlite", "chats put aside by an undo")
        for action, wanted in ((self.tool.undo, "nothing to undo"), (self.tool.install, None)):
            self.killed("install", "must_be_closed", 0)
            self.assertEqual((len(os.listdir(unfinished)), self.which()), (2, "old"))
            write(f"{self.root}/base/saved/x/pending.json", "damaged")
            with self.assertRaises(ValueError):
                action(False)
            shutil.rmtree(f"{self.root}/base/saved/x")
            with contextlib.suppress(self.tool.Stop):
                self.quiet(action, True)
            self.assertEqual(len(os.listdir(unfinished)), 2)
            with self.assertRaisesRegex(self.tool.Stop, wanted) if wanted else contextlib.nullcontext():
                self.quiet(action, False)
            self.assertEqual(os.listdir(unfinished), ["replaced-x"])
        self.assertEqual((self.which(), self.titles()), ("new", ["before"]))

    def replaced(self, place):
        return [f"{place}/{name}" for name in os.listdir(place) if name.startswith("replaced-")]

    def test_an_undo_killed_between_swaps_is_finished_by_the_next(self):
        self.quiet(self.tool.install, False)
        self.add_chat("after")
        self.chats.close()
        self.killed("undo", "exchange", 0)
        with self.assertRaisesRegex(self.tool.Stop, "installed already"):
            self.tool.install(False)
        self.assertEqual((self.which(), self.titles()), ("new", ["before", "after"]))
        for count in (1, 2):
            with self.subTest(count):
                self.killed("undo", "exchange", count)
                self.assertEqual((self.which(), self.titles()), ("new", ["before"]))
        with self.assertRaisesRegex(self.tool.Stop, "cut short"):
            self.tool.install(False)
        place = self.saved()[0]
        said = self.quiet(self.tool.undo, False)
        self.assertIn("the last undo was cut short after it had put the newer chats aside; 0 chats made since then", said)
        self.assertEqual((self.which(), self.titles()), ("old", ["before"]))
        self.assertEqual(read(f"{self.data}/secrets/key"), "secret")
        kept = [self.titles(f"{folder}/userdata/statev2.sqlite") for folder in self.replaced(place)]
        self.assertIn(["before", "after"], kept)
        self.assertFalse(os.path.exists(f"{place}/undoing.json"))

    def test_an_undo_killed_at_its_end_is_closed(self):
        self.chats.close()
        for step, count in (("must_not_run", 3), ("report", 0)):
            for action, said in ((self.tool.undo, "complete already"), (self.tool.install, "ready to install")):
                with self.subTest(f"{step} {said}"):
                    self.quiet(self.tool.install, False)
                    self.killed("undo", step, count)
                    self.assertEqual(self.which(), "old")
                    if step == "report" and action == self.tool.undo:
                        continue
                    self.assertIn(said, self.quiet(action, True))
                    self.assertEqual((self.saved(), self.titles()), ([], ["before"]))

    def test_a_branch_that_cannot_move_leaves_no_build(self):
        place = f"{self.root}/base/releases/r"
        record = self.tool.read_json(f"{place}/release.json")
        self.set(newest_release=lambda: "v0.1.19", is_ancestor=lambda *a: False, merge=lambda tag: "")
        self.set(catch_up=lambda folder, tag, commit: commit)
        self.set(build=lambda folder, tag: (place, record), take_into_branch=mock.Mock(side_effect=self.tool.Stop("no")))
        with mock.patch("os.nice"), self.assertRaises(self.tool.Stop):
            self.tool.update(False, False)
        self.assertEqual(self.tool.newest("releases", "release.json"), [])

    def test_undo_with_a_refused_way_back_loses_nothing(self):
        self.quiet(self.tool.install, False)
        self.add_chat("after")
        self.chats.close()
        real, calls = self.tool.exchange, []

        def exchange(first, second):
            calls.append(first)
            if len(calls) in (2, 3):
                raise OSError(1, "refused")
            real(first, second)

        with mock.patch.object(self.tool, "exchange", exchange), self.assertRaisesRegex(self.tool.Stop, "Not put back"):
            self.quiet(self.tool.undo, False)
        aside = self.replaced(self.saved()[0])[0]
        self.assertEqual(self.titles(f"{aside}/userdata/statev2.sqlite"), ["before", "after"])
        self.quiet(self.tool.undo, False)
        self.assertEqual((self.which(), self.titles()), ("old", ["before"]))

    def test_t3_opened_during_an_undo_keeps_both_sides(self):
        self.quiet(self.tool.install, False)
        self.add_chat("after")
        self.chats.close()
        real, calls = self.tool.exchange, []

        def exchange(first, second):
            real(first, second)
            calls.append(first)
            if len(calls) == 3:
                late = sqlite3.connect(f"{self.data}/statev2.sqlite")
                late.execute("insert into orchestration_v2_projection_threads (title) values ('late')")
                late.commit()
                late.close()
                self.set(app_processes=lambda: [1])

        self.set(exchange=exchange, quit_app=lambda: self.set(app_processes=lambda: []))
        with self.assertRaisesRegex(self.tool.Stop, "opened again"):
            self.quiet(self.tool.undo, False)
        self.assertEqual((self.which(), self.titles()), ("new", ["before", "after"]))
        kept = os.listdir(f"{self.root}/base/unfinished")
        self.assertEqual(self.titles(f"{self.root}/base/unfinished/{kept[0]}/userdata/statev2.sqlite"), ["before", "late"])

    def test_an_app_lost_right_after_the_swap_can_be_undone(self):
        def lose(app):
            os.rename(app, f"{self.root}/lost.app")

        def damage(app):
            write(f"{app}/Contents/MacOS/T3", "broken")

        for harm in (lose, damage):
            self.killed("install", "verify", 3)
            self.assertEqual(self.which(), "new")
            harm(self.app)
            with self.assertRaisesRegex(self.tool.Stop, "--undo"):
                self.tool.install(False)
            self.quiet(self.tool.undo, False)
            self.assertEqual((self.which(), self.titles()), ("old", ["before"]))

    def test_undo_without_an_app(self):
        self.quiet(self.tool.install, False)
        self.chats.close()
        shutil.rmtree(self.app)
        self.quiet(self.tool.undo, False)
        self.assertEqual(self.which(), "old")

    def test_undo_counts_the_newer_chats_and_asks(self):
        self.quiet(self.tool.install, False)
        place, asked = self.saved()[0], []
        self.add_chat("before too")
        for title in ("after", "removed", "helper"):
            self.add_chat(title)
        change = "update orchestration_v2_projection_threads set"
        self.chats.execute(f"{change} updated_at = 2 where title = 'before'")
        self.chats.execute(f"{change} deleted_at = 2 where title = 'removed'")
        helper = '{"lineage": {"relationshipToParent": "subagent"}}'
        self.chats.execute(f"{change} payload_json = ? where title = 'helper'", (helper,))
        self.chats.commit()
        told = "2 chats made since the install and what is new in 1 older chat would leave T3"
        kept = f"They are not deleted: the undo keeps them in {place}, in a folder named replaced-"
        for only_look, stops in ((True, contextlib.nullcontext()), (False, self.assertRaisesRegex(self.tool.Stop, "not confirmed"))):
            self.set(agreed=lambda question: asked.append(question))
            out = io.StringIO()
            with contextlib.redirect_stdout(out), stops:
                self.tool.undo(only_look)
            self.assertIn(told, out.getvalue())
            self.assertIn(kept, out.getvalue())
        self.assertEqual((len(asked), self.which(), len(self.titles())), (1, "new", 5))
        self.set(agreed=lambda question: True)
        self.chats.close()
        self.quiet(self.tool.undo, False)
        self.assertEqual((self.which(), self.titles()), ("old", ["before"]))

    def test_undo_with_unreadable_chats_still_asks_and_works(self):
        self.quiet(self.tool.install, False)
        self.chats.close()
        write(f"{self.data}/statev2.sqlite", "not a database")
        self.assertIn("could not be counted", self.quiet(self.tool.undo, False))
        self.assertEqual((self.which(), self.titles()), ("old", ["before"]))

    def test_a_save_without_its_chats_is_not_brought_back(self):
        self.quiet(self.tool.install, False)
        path = f"{self.saved()[0]}/userdata/statev2.sqlite"

        def empty():
            connection = sqlite3.connect(path)
            connection.execute("delete from orchestration_v2_projection_threads")
            connection.commit()
            connection.close()

        for name, harm in (("empty", empty), ("damaged", lambda: write(path, "x")), ("missing", lambda: os.remove(path))):
            harm()
            for only_look in (True, False):
                with self.subTest(f"{name} {only_look}"), self.assertRaisesRegex(self.tool.Stop, "missing or damaged"):
                    self.quiet(self.tool.undo, only_look)
        self.assertFalse(os.path.exists(path))
        with self.assertRaises(sqlite3.Error):
            self.tool.read_database(path, "select 1 from sqlite_master", unused=True)
        self.assertFalse(os.path.exists(path))
        self.assertEqual((self.which(), self.titles()), ("new", ["before"]))

    def test_only_a_typed_yes_agrees(self):
        agreed = load(self.root).agreed
        self.enterContext(mock.patch.object(sys, "stdin", mock.Mock(isatty=lambda: True)))
        for typed, wanted in (("yes", True), (" Y ", True), ("", False), ("no", False), (EOFError(), False)):
            with self.subTest(typed), mock.patch("builtins.input", side_effect=[typed]):
                self.assertEqual(agreed("Go?"), wanted)

    def test_only_a_terminal_can_confirm_an_undo(self):
        self.quiet(self.tool.install, False)
        self.chats.close()
        call = [sys.executable, os.path.abspath(__file__), "undo_asking", self.root]
        silent, held = os.pipe()
        full, filled = os.pipe()
        os.write(filled, b"yes\nyes\n")
        os.close(filled)
        for name, command, source in (
            ("a piped yes", call, full),
            ("a silent pipe", call, silent),
            ("no input", ["/bin/sh", "-c", 'exec "$@" <&-', "sh", *call], None),
        ):
            with self.subTest(name):
                done = subprocess.run(command, stdin=source, capture_output=True, text=True, timeout=60)
                self.assertEqual((done.returncode, self.which()), (1, "new"), done.stderr)
                self.assertIn("stop: the undo was not confirmed", done.stderr)
        terminal, typed = pty.openpty()
        os.write(terminal, b"yes\n")
        done = subprocess.run(call, stdin=typed, capture_output=True, text=True, timeout=60)
        self.assertEqual((done.returncode, self.which()), (0, "old"), done.stderr)
        for end in (silent, held, full, terminal, typed):
            os.close(end)

    def add_build(self, name, built):
        place = f"{self.root}/base/releases/{name}"
        write(f"{place}/T3.dmg", name)
        record = {"tag": name, "commit": "c" * 40, "built": built, "sha256": self.tool.file_hash(f"{place}/T3.dmg")}
        self.tool.write_json(f"{place}/release.json", record)

    def test_an_install_keeps_the_newest_two_saves_and_builds(self):
        self.chats.close()
        self.quiet(self.tool.install, False)
        self.quiet(self.tool.undo, False)
        undone = [f"{self.root}/base/saved/{name}" for name in os.listdir(f"{self.root}/base/saved")]
        write(f"{self.root}/base/releases/failed/T3.dmg", "never checked")
        for number in range(2, 5):
            self.add_build(f"r{number}", number)
            self.set(came_up=lambda since: number != 4)
            self.quiet(self.tool.install, False)
        first, *later = self.saved()
        self.assertEqual((len(later), len(os.listdir(f"{self.root}/base/releases"))), (2, 3))
        self.add_build("r5", 5)
        self.set(came_up=lambda since: True)
        said = self.quiet(self.tool.install, False)
        self.assertIn("older saves and builds removed: 4; the newest 2 of each stay", said)
        self.assertEqual((os.path.exists(first), len(self.saved()), self.saved()[0]), (False, 2, later[1]))
        self.assertEqual(sorted(os.listdir(f"{self.root}/base/releases")), ["r4", "r5"])
        self.assertEqual(len(self.replaced(undone[0])), 1)
        for _ in range(2):
            self.quiet(self.tool.undo, False)

    def test_a_save_with_chats_put_aside_is_never_removed(self):
        self.chats.close()
        for number in range(2, 6):
            self.add_build(f"r{number}", number)
            self.quiet(self.tool.install, False)
            if number == 2:
                aside = self.saved()[0]
                write(f"{aside}/replaced-x/userdata/statev2.sqlite", "chats")
        self.assertEqual((len(self.saved()), self.saved()[0]), (3, aside))

    def test_refusals(self):
        self.set(app_processes=lambda: [1])
        for answer in (["a chat"], sqlite3.OperationalError("no such table")):
            busy = mock.Mock(side_effect=answer) if isinstance(answer, Exception) else lambda: answer
            for action in (self.tool.install, self.tool.undo):
                self.set(busy_chats=busy)
                with self.subTest(f"{action.__name__} {answer}"), self.assertRaises(self.tool.Stop):
                    self.quiet(action, False)
        self.assertEqual((self.which(), self.opened), ("old", []))

    def test_changed_dmg_and_dry_runs(self):
        self.quiet(self.tool.install, True)
        self.assertEqual((self.which(), self.saved(), self.opened), ("old", [], []))
        write(f"{self.root}/base/releases/r/T3.dmg", "other")
        with self.assertRaisesRegex(self.tool.Stop, "not the file"):
            self.tool.install(False)


if __name__ == "__main__":
    if sys.argv[1:2] == ["die_at"]:
        die_at(*sys.argv[2:])
    elif sys.argv[1:2] == ["undo_asking"]:
        undo_asking(sys.argv[2])
    else:
        unittest.main()
