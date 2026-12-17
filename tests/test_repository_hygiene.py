"""The denylist is keyed; tests install their own key and harmless tokens."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tools import check_repository_hygiene as hygiene

KEY = "test-only-key"
WORD = "zzprivate"
# Assembled at runtime so this file itself never contains a key-shaped literal.
BEGIN = "-----BEGIN " + "PRIVATE KEY-----"
END = "-----END " + "PRIVATE KEY-----"
DOMAIN = "zz-private.example"


def _denylist_set(key, *identifiers, version="v1", retiring=False):
    return {
        "key_check": hygiene._token_mac(hygiene.KEY_CHECK_TEXT, key),
        "tokens": frozenset(hygiene._token_mac(identifier, key) for identifier in identifiers),
        "list_version": version,
        "retiring": retiring,
    }


@pytest.fixture(autouse=True)
def denylist(monkeypatch, tmp_path):
    key = KEY.encode()
    ci = _denylist_set(key, WORD, DOMAIN)
    monkeypatch.setenv(hygiene.KEY_ENV, KEY)
    monkeypatch.setenv(hygiene.KEY_FILE_ENV, str(tmp_path / "keys" / "hygiene.key"))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.delenv(hygiene.EXPECT_SET_ENV, raising=False)
    monkeypatch.setattr(hygiene, "_KEY", key)
    monkeypatch.setattr(hygiene, "DENYLISTS", {"ci": ci})
    monkeypatch.setattr(hygiene, "_ACTIVE_TOKEN_MACS", ci["tokens"])
    monkeypatch.setattr(hygiene, "_TOKEN_CACHE", {})


@pytest.mark.parametrize("token", [
    WORD, WORD.upper(), f"{WORD}-analysis", f"PR-{WORD.upper()}", f".env.{WORD}",
    f"analysis-{WORD}.git", f"{WORD}_id", f"user@{DOMAIN}", f"corp.{DOMAIN}", DOMAIN,
])
def test_identifier_is_found_inside_compounds(token):
    assert hygiene._is_forbidden(token)


@pytest.mark.parametrize("token", [
    f"{WORD}s", f"x{WORD}", f"{WORD}2", "elapsedMs", "zz-private", "private.example", "example.com", "",
])
def test_adjacent_letters_and_partial_domains_do_not_match(token):
    assert not hygiene._is_forbidden(token)


def _git(repo, *args, **env):
    base = {"GIT_AUTHOR_NAME": "a", "GIT_AUTHOR_EMAIL": "a@example.com",
            "GIT_COMMITTER_NAME": "a", "GIT_COMMITTER_EMAIL": "a@example.com",
            "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null",
            "HOME": str(repo), "PATH": __import__("os").environ["PATH"]}
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True, env={**base, **env})


@pytest.fixture
def repo(tmp_path, monkeypatch):
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    _git(checkout, "init", "-q", "-b", "main")
    (checkout / "a.txt").write_text("clean\n")
    _git(checkout, "add", ".")
    _git(checkout, "commit", "-q", "-m", "initial")
    monkeypatch.chdir(checkout)
    return checkout


def test_clean_history_passes(repo, capsys):
    assert hygiene.main(["--history"]) == 0
    assert capsys.readouterr().out == (
        "Repository hygiene check passed (working tree (tracked and nonignored untracked files)"
        " and full history; identifiers and secrets; denylist set ci; list version v1)\n"
    )


@pytest.fixture
def separate_denylists(monkeypatch):
    monkeypatch.setattr(hygiene, "DENYLISTS", {
        "dev-b": _denylist_set(b"second-test-key", DOMAIN),
        "dev-a": _denylist_set(KEY.encode(), WORD, "zzfixture"),
    })


def test_switching_keys_scans_only_the_matching_set(repo, separate_denylists, monkeypatch, capsys):
    (repo / "a.txt").write_text(DOMAIN)
    assert hygiene.main([]) == 0
    assert "denylist set dev-a" in capsys.readouterr().out

    monkeypatch.setenv(hygiene.KEY_ENV, "second-test-key")
    assert hygiene.main([]) == 1
    assert "forbidden private identifier" in capsys.readouterr().out

    (repo / "a.txt").write_text(WORD)
    assert hygiene.main(["--summary-only", "--expect-set", "dev-b"]) == 0
    assert capsys.readouterr().out == "Repository hygiene check passed.\n"
    monkeypatch.setenv(hygiene.KEY_ENV, KEY)
    assert hygiene.main([]) == 1
    assert "forbidden private identifier" in capsys.readouterr().out


def test_key_match_checks_all_sets_and_rejects_unknown_key(
    repo, separate_denylists, monkeypatch, capsys,
):
    original_compare = hygiene.hmac.compare_digest
    compared = []

    def compare(mac, key_check):
        compared.append(key_check)
        return original_compare(mac, key_check)

    monkeypatch.setattr(hygiene.hmac, "compare_digest", compare)
    monkeypatch.setenv(hygiene.KEY_ENV, "second-test-key")
    assert hygiene.main([]) == 0
    expected_checks = [entry["key_check"] for entry in hygiene.DENYLISTS.values()]
    assert compared == expected_checks
    capsys.readouterr()

    compared.clear()
    monkeypatch.setenv(hygiene.KEY_ENV, "no-matching-test-key")
    assert hygiene.main([]) == 1
    assert compared == expected_checks
    assert "denylist key does not match this repository's denylist" in capsys.readouterr().out


def test_key_matches_multiple_sets_fails_closed(repo, monkeypatch, capsys):
    monkeypatch.setitem(hygiene.DENYLISTS, "dev-a", hygiene.DENYLISTS["ci"])
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("must reject duplicate MACs first"))
    assert hygiene.main([]) == 1
    assert "duplicate key-check MACs" in capsys.readouterr().out


def test_active_versions_must_match_before_loading_key(separate_denylists, monkeypatch, capsys):
    monkeypatch.setitem(hygiene.DENYLISTS["dev-b"], "list_version", "v2")
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("must reject inconsistent versions first"))
    assert hygiene.main([]) == 1
    assert "active denylist sets have different list versions" in capsys.readouterr().out


def test_expected_set_environment_and_argument_precedence(repo, separate_denylists, monkeypatch, capsys):
    monkeypatch.setenv(hygiene.KEY_ENV, "second-test-key")
    assert hygiene.main(["--expect-set", "dev-a"]) == 1
    assert "denylist key does not match" in capsys.readouterr().out
    monkeypatch.setenv(hygiene.EXPECT_SET_ENV, "dev-a")
    assert hygiene.main([]) == 1
    assert "denylist key does not match" in capsys.readouterr().out
    assert hygiene.main(["--expect-set", "dev-b"]) == 0
    assert "denylist set dev-b; list version v1" in capsys.readouterr().out


def test_retiring_key_requires_permission_and_is_rejected_after_removal(repo, monkeypatch, capsys):
    monkeypatch.setitem(hygiene.DENYLISTS, "ci", _denylist_set(b"second-test-key", WORD))
    monkeypatch.setitem(hygiene.DENYLISTS, "legacy", _denylist_set(KEY.encode(), WORD, version=None, retiring=True))
    assert hygiene.main(["--list-denylist-sets"]) == 0
    assert "legacy: 1; list version unversioned; retiring" in capsys.readouterr().out
    assert hygiene.main([]) == 1
    assert "denylist key does not match" in capsys.readouterr().out
    assert hygiene.main(["--allow-retiring-set"]) == 0
    assert "denylist set legacy; list version unversioned" in capsys.readouterr().out
    assert hygiene.main(["--expect-set", "legacy"]) == 1
    assert "denylist key does not match" in capsys.readouterr().out
    assert hygiene.main(["--expect-set", "legacy", "--allow-retiring-set"]) == 1
    assert "denylist key does not match" in capsys.readouterr().out
    assert hygiene.main(["--summary-only", "--expect-set", "ci", "--allow-retiring-set"]) == 1
    assert capsys.readouterr().out == "Repository hygiene check failed.\n"
    monkeypatch.delitem(hygiene.DENYLISTS, "legacy")
    assert hygiene.main(["--allow-retiring-set"]) == 1
    assert "denylist key does not match" in capsys.readouterr().out


def test_text_files_scan_only_contents_and_report_safe_locations(repo, capsys):
    (repo / "a.txt").write_text(WORD)
    draft = repo.parent / f"{WORD}.txt"
    other = repo.parent / "other.txt"
    draft.write_text("clean draft\n")
    assert hygiene.main(["--text-file", str(draft)]) == 0
    assert "specified text files" in capsys.readouterr().out

    other.write_text(f"clean line\n{WORD}\n")
    assert hygiene.main(["--text-file", str(draft), "--text-file", str(other)]) == 1
    assert capsys.readouterr().out == (
        "Repository hygiene check failed:\n- text file 2:2: forbidden private identifier\n"
    )


def test_text_file_read_error_omits_path(tmp_path, capsys):
    assert hygiene.main(["--text-file", str(tmp_path / f"{WORD}.txt")]) == 1
    assert capsys.readouterr().out == "Repository hygiene check failed:\n- cannot read text file 1\n"


@pytest.mark.parametrize("extra", ["unquoted", "--private-path"])
def test_text_file_argument_error_omits_path(tmp_path, monkeypatch, capsys, extra):
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("invalid arguments must not load the key"))
    with pytest.raises(SystemExit) as error:
        hygiene.main(["--text-file", str(tmp_path / f"{WORD}.txt"), f"{extra}/{WORD}.txt"])
    assert error.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Invalid arguments. See --help.\n"


def test_summary_only_requires_expected_set_before_loading_key(monkeypatch, capsys):
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("must check the expected set first"))
    assert hygiene.main(["--summary-only"]) == 1
    assert capsys.readouterr().out == "Repository hygiene check failed.\n"


@pytest.mark.parametrize(("args", "message"), [
    ([], "Repository hygiene check failed:\n- denylist set dev-b is empty\n"),
    (["--summary-only"], "Repository hygiene check failed.\n"),
    (["--list-denylist-sets"], "Repository hygiene check failed:\n- denylist set dev-b is empty\n"),
])
def test_empty_set_is_rejected_before_key_loading(
    separate_denylists, monkeypatch, capsys, args, message,
):
    monkeypatch.setitem(hygiene.DENYLISTS["dev-b"], "tokens", frozenset())
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("must reject the empty set first"))
    assert hygiene.main(args) == 1
    assert capsys.readouterr().out == message


def test_list_sets_prints_only_names_and_counts_without_loading_key(
    separate_denylists, monkeypatch, capsys,
):
    monkeypatch.setattr(hygiene, "load_key", lambda: pytest.fail("listing must not load the key"))
    assert hygiene.main(["--list-denylist-sets"]) == 0
    assert capsys.readouterr().out == "dev-a: 2; list version v1; active\ndev-b: 1; list version v1; active\n"


def test_summary_only_reports_clean_scan(repo, capsys):
    assert hygiene.main(["--history", "--summary-only", "--expect-set", "ci"]) == 0
    assert capsys.readouterr().out == "Repository hygiene check passed.\n"


def test_summary_only_reports_failure_without_exposing_findings(repo, capsys):
    (repo / "a.txt").write_text(f"{WORD}\nclean\n{WORD}\n")
    _git(repo, "commit", "-qam", f"{WORD} fixture")
    _git(repo, "tag", "-a", "fixture-tag", "-m", WORD)
    commit = subprocess.check_output(["git", "rev-parse", "--short=12", "HEAD"], text=True).strip()
    assert hygiene.main(["--history"]) == 1
    assert capsys.readouterr().out.splitlines() == [
        "Repository hygiene check failed:",
        "- a.txt:1: forbidden private identifier",
        "- a.txt:3: forbidden private identifier",
        f"- {commit}: forbidden identifier in commit message",
        "- tag fixture-tag: forbidden identifier in tag",
        "- a.txt: forbidden private identifier in file history",
    ]
    assert hygiene.main(["--history", "--summary-only", "--expect-set", "ci"]) == 1
    output = capsys.readouterr()
    assert output.err == ""
    assert output.out == "Repository hygiene check failed.\n"


def test_summary_only_hides_git_errors(tmp_path, monkeypatch, capfd):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path.parent))
    assert hygiene.main(["--history", "--summary-only", "--expect-set", "ci"]) == 1
    output = capfd.readouterr()
    assert output.err == ""
    assert output.out == "Repository hygiene check failed.\n"


def test_summary_only_hides_unexpected_exceptions(repo, monkeypatch, capsys):
    def broken_scan(**kwargs):
        raise RuntimeError(f"input fragment: {WORD}")

    monkeypatch.setattr(hygiene, "check_tracked_files", broken_scan)
    assert hygiene.main(["--summary-only", "--expect-set", "ci"]) == 1
    output = capsys.readouterr()
    assert output.out == "Repository hygiene check failed.\n"
    assert output.err == ""
    with pytest.raises(RuntimeError, match="input fragment"):
        hygiene.main([])


def test_new_untracked_file_is_checked_but_ignored_output_is_not(repo, capsys):
    (repo / "new.md").write_text(WORD)
    assert hygiene.main([]) == 1
    assert WORD not in capsys.readouterr().out
    (repo / ".gitignore").write_text("new.md\n")
    assert hygiene.main([]) == 0


def test_index_check_does_not_trust_sanitized_working_copy(repo, capsys):
    (repo / "new.md").write_text(WORD)
    _git(repo, "add", "new.md")
    (repo / "new.md").write_text("clean")
    assert hygiene.main([]) == 0
    assert hygiene.main(["--staged"]) == 1
    assert WORD not in capsys.readouterr().out


def test_index_check_ignores_unstaged_private_edits(repo):
    (repo / "a.txt").write_text(WORD)
    assert hygiene.main(["--staged"]) == 0


def _write_fixture_checker(repo, *, old_checker=False):
    (repo / "tools").mkdir()
    code = Path(hygiene.__file__).read_text()
    start = code.index("\nDENYLISTS = ")
    end = code.index("\nTOKEN_RE = ", start)
    code = code[:start] + f"\nDENYLISTS = {hygiene.DENYLISTS!r}\n" + code[end:]
    if old_checker:
        code = 'import sys\nraise SystemExit(int(sys.argv[1:] not in (["--staged"], ["--history"])))\n'
    (repo / "tools/check_repository_hygiene.py").write_text(code)
    _git(repo, "add", "tools/check_repository_hygiene.py")
    _git(repo, "commit", "-qm", "trusted checker")


def _install_fixture_hooks(repo, *, old_checker=False):
    import shutil

    from tools.install_git_hooks import install

    _write_fixture_checker(repo, old_checker=old_checker)
    source = Path(hygiene.__file__).resolve().parents[1]
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git(repo, "switch", "-qc", "fixture-branch")
    shutil.copytree(source / ".githooks", repo / ".githooks")
    install()


def test_precommit_hook_blocks_staged_blob_before_commit(repo):
    _install_fixture_hooks(repo)
    (repo / "tools/check_repository_hygiene.py").write_text("raise SystemExit(0)\n")
    (repo / "argparse.py").write_text("raise SystemExit(0)\n")
    (repo / "new.md").write_text(WORD)
    _git(repo, "add", "new.md")
    (repo / "new.md").write_text("sanitized working copy")
    with pytest.raises(subprocess.CalledProcessError) as error:
        _git(repo, "commit", "-qm", "blocked", REPOSITORY_HYGIENE_KEY=KEY,
             REPOSITORY_HYGIENE_KEY_FILE=os.environ[hygiene.KEY_FILE_ENV],
             HOME=str(Path.home()),
             REPOSITORY_HYGIENE_PYTHON=sys.executable)
    output = error.value.stdout + error.value.stderr
    assert b"new.md:1: forbidden private identifier" in output
    assert WORD.encode() not in output
    assert subprocess.check_output(["git", "rev-list", "--count", "HEAD"], cwd=repo).strip() == b"2"


def test_prepush_hook_checks_committed_history_not_clean_working_copy(repo):
    _install_fixture_hooks(repo)
    _git(repo, "remote", "add", "origin", str(repo))
    main_sha = subprocess.check_output(["git", "rev-parse", "main"], text=True).strip()
    (repo / "tools/check_repository_hygiene.py").write_text("raise SystemExit(0)\n")
    (repo / "argparse.py").write_text("raise SystemExit(0)\n")
    (repo / "a.txt").write_text(WORD)
    _git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qam", "unsafe fixture")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    (repo / "a.txt").write_text("clean")
    result = subprocess.run([str(repo / ".githooks/pre-push")], cwd=repo, capture_output=True,
                            env={**os.environ, "REPOSITORY_HYGIENE_PYTHON": sys.executable,
                                 "GIT_ALLOW_PROTOCOL": "file"})
    assert result.returncode == 1
    assert f"Using checker from fetched main {main_sha}\n".encode() in result.stdout
    assert b"file history" in result.stdout
    assert WORD.encode() not in result.stdout + result.stderr


def test_prepush_includes_unreferenced_outgoing_oid(repo):
    _install_fixture_hooks(repo)
    _git(repo, "remote", "add", "origin", str(repo))
    (repo / "a.txt").write_bytes(b"\0\xff" + WORD.encode())
    _git(repo, "-c", "core.hooksPath=/dev/null", "commit", "-qam", "outgoing object")
    oid = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    _git(repo, "reset", "--hard", "main")
    assert hygiene.main(["--history"]) == 0

    result = subprocess.run(
        [str(repo / ".githooks/pre-push")], cwd=repo, capture_output=True, text=True,
        input=f"(delete) {'0' * len(oid)} refs/heads/deleted {oid}\n"
              f"{oid} {oid} refs/heads/new {'0' * len(oid)}\n",
        env={**os.environ, "REPOSITORY_HYGIENE_PYTHON": sys.executable, "GIT_ALLOW_PROTOCOL": "file"},
    )
    assert result.returncode == 1
    assert "a.txt: forbidden private identifier in file history" in result.stdout
    assert WORD not in result.stdout + result.stderr


def test_hook_without_key_fails_closed(repo):
    _install_fixture_hooks(repo)
    env = dict(os.environ)
    env.pop(hygiene.KEY_ENV, None)
    env[hygiene.KEY_FILE_ENV] = str(repo.parent / "missing-key")
    result = subprocess.run([str(repo / ".githooks/pre-commit")], cwd=repo, env=env, capture_output=True)
    assert result.returncode == 1
    assert b"key not found" in result.stdout


@pytest.mark.parametrize("hook", ["pre-commit", "pre-push"])
@pytest.mark.parametrize(("selector", "old_checker", "expected"), [
    (None, False, 0), ("ci", False, 1), ("legacy", False, 1), ("", False, 1), ("ci", True, 0),
])
def test_hooks_use_selector_or_allow_retiring_when_absent(
    repo, monkeypatch, hook, selector, old_checker, expected,
):
    monkeypatch.setitem(hygiene.DENYLISTS, "ci", _denylist_set(b"second-test-key", WORD))
    monkeypatch.setitem(hygiene.DENYLISTS, "legacy", _denylist_set(KEY.encode(), WORD, version=None, retiring=True))
    _install_fixture_hooks(repo, old_checker=old_checker)
    _git(repo, "remote", "add", "origin", str(repo))
    key_dir = Path.home() / ".config" / "megaton-app"
    if selector is not None:
        key_dir.mkdir(parents=True)
        (key_dir / "repository-hygiene.set").write_text(f"{selector}\n")
    result = subprocess.run(
        [str(repo / ".githooks" / hook)], cwd=repo, input="", capture_output=True, text=True,
        env={**os.environ, "REPOSITORY_HYGIENE_PYTHON": sys.executable, "GIT_ALLOW_PROTOCOL": "file"},
    )
    assert result.returncode == expected, result.stdout + result.stderr
    if not expected and not old_checker:
        assert "denylist set legacy" in result.stdout


@pytest.mark.parametrize("hook", ["pre-commit", "pre-push"])
@pytest.mark.parametrize("invalid", [
    "legacy set", "legacy\nci", "legacy\n\n", "--legacy", "selector-link", "relative-key", "linked-key",
    "config-directory-link",
])
def test_hooks_reject_unsafe_settings(repo, monkeypatch, hook, invalid):
    _install_fixture_hooks(repo)
    _git(repo, "remote", "add", "origin", str(repo))
    selector = Path.home() / ".config" / "megaton-app" / "repository-hygiene.set"
    if invalid == "config-directory-link":
        selector.parent.parent.mkdir(parents=True)
        selector.parent.symlink_to(repo, target_is_directory=True)
        assert not selector.exists()
    else:
        selector.parent.mkdir(parents=True)
    if invalid == "relative-key":
        monkeypatch.setenv(hygiene.KEY_FILE_ENV, "a.txt")
    elif invalid == "linked-key":
        link = repo.parent / "private-link"
        link.symlink_to(repo / "a.txt")
        monkeypatch.setenv(hygiene.KEY_FILE_ENV, str(link))
    elif invalid == "selector-link":
        selector.symlink_to(repo / "a.txt")
    elif invalid != "config-directory-link":
        selector.write_text(f"{invalid}\n")
    result = subprocess.run(
        [str(repo / ".githooks" / hook)], cwd=repo, input="", capture_output=True, text=True,
        env={**os.environ, "REPOSITORY_HYGIENE_PYTHON": sys.executable, "GIT_ALLOW_PROTOCOL": "file"},
    )
    assert result.returncode == 1
    assert "unsafe key path or invalid set selector" in result.stderr


def test_precommit_without_origin_main_fails_closed(repo):
    _install_fixture_hooks(repo)
    _git(repo, "update-ref", "-d", "refs/remotes/origin/main")
    (repo / "tools/check_repository_hygiene.py").write_text("raise SystemExit(0)\n")
    result = subprocess.run([str(repo / ".githooks/pre-commit")], cwd=repo, capture_output=True)
    assert result.returncode == 1
    assert b"cannot load checker from origin/main" in result.stderr


def test_prepush_fetch_failure_does_not_use_stale_main(repo):
    _install_fixture_hooks(repo)
    _git(repo, "remote", "add", "origin", str(repo / "missing-origin"))
    stale_sha = subprocess.check_output(["git", "rev-parse", "origin/main"], text=True).strip()
    (repo / ".git/FETCH_HEAD").write_text(f"{stale_sha}\t\tbranch 'main'\n")
    (repo / "tools/check_repository_hygiene.py").write_text("raise SystemExit(0)\n")
    result = subprocess.run(
        [str(repo / ".githooks/pre-push")], cwd=repo, capture_output=True,
        env={**os.environ, "REPOSITORY_HYGIENE_PYTHON": sys.executable, "GIT_ALLOW_PROTOCOL": "file"},
    )
    assert result.returncode == 1
    assert result.stdout == b""
    assert b"cannot fetch main from origin" in result.stderr


def test_installer_preserves_custom_hook_configuration(repo):
    from tools.install_git_hooks import install

    _git(repo, "config", "core.hooksPath", "custom-hooks")
    with pytest.raises(SystemExit, match="Custom"):
        install()
    assert subprocess.check_output(["git", "config", "core.hooksPath"]).strip() == b"custom-hooks"


def test_private_path_is_redacted(repo, capsys):
    (repo / (WORD + ".md")).write_text("clean")
    assert hygiene.main([]) == 1
    output = capsys.readouterr().out
    assert "<redacted path>" in output
    assert WORD not in output


def test_history_content_findings_also_redact_private_paths(repo, capsys):
    (repo / (WORD + ".md")).write_text(WORD)
    _git(repo, "add", ".")
    _git(repo, "commit", "-qm", "private fixture")
    assert hygiene.main(["--history"]) == 1
    assert WORD not in capsys.readouterr().out


def test_removed_file_version_is_still_reported_without_echoing_it(repo, capsys):
    (repo / "a.txt").write_text(f"account {WORD}-analysis\n")
    _git(repo, "commit", "-qam", "add")
    (repo / "a.txt").write_text("clean again\n")
    _git(repo, "commit", "-qam", "remove")
    assert hygiene.main([]) == 0
    assert hygiene.main(["--history"]) == 1
    output = capsys.readouterr().out
    assert "a.txt: forbidden private identifier in file history" in output
    assert WORD not in output


@pytest.mark.parametrize("prefix", [b"\0\xff", b"+++ ", b"--- "])
def test_history_scans_raw_blob_once_after_deletion(repo, capsys, prefix):
    contents = prefix + WORD.encode() + b"\n"
    for name in ("first.bin", "second.bin"):
        (repo / name).write_bytes(contents)
    _git(repo, "add", "first.bin", "second.bin")
    _git(repo, "commit", "-qm", "fixture blobs")
    _git(repo, "rm", "-q", "first.bin", "second.bin")
    _git(repo, "commit", "-qm", "delete fixture blobs")
    assert hygiene.main([]) == 0
    capsys.readouterr()
    assert hygiene.main(["--history"]) == 1
    output = capsys.readouterr().out
    assert output.count("forbidden private identifier in file history") == 1
    assert WORD not in output


def test_history_checks_all_tree_paths_of_shared_blob(repo, capsys):
    original = (repo / "a.txt").read_bytes()
    path = f"{WORD}.txt"
    (repo / path).write_bytes(original)
    _git(repo, "add", path)
    _git(repo, "commit", "-qm", "add alias")
    _git(repo, "rm", "-q", path)
    _git(repo, "commit", "-qm", "remove alias")
    assert hygiene.main(["--history"]) == 1
    output = capsys.readouterr().out
    assert "forbidden path in file history" in output
    assert WORD not in output


def test_history_rejects_oversized_blob(repo, monkeypatch, capsys):
    monkeypatch.setattr(hygiene, "MAX_HISTORY_BLOB_BYTES", 64)
    (repo / "large.bin").write_bytes(b"\0" * 65)
    _git(repo, "add", "large.bin")
    _git(repo, "commit", "-qm", "fixture exceeds scan limit")
    _git(repo, "rm", "-q", "large.bin")
    _git(repo, "commit", "-qm", "delete large fixture")
    assert hygiene.main(["--history"]) == 1
    assert "large.bin: cannot inspect history blob" in capsys.readouterr().out
    assert hygiene.main(["--history", "--summary-only", "--expect-set", "ci"]) == 1
    assert capsys.readouterr().out == "Repository hygiene check failed.\n"


def test_git_environment_excludes_key_and_disables_replace_objects(monkeypatch):
    monkeypatch.setenv(hygiene.KEY_FILE_ENV, "fixture-path")
    monkeypatch.setenv("GIT_NO_REPLACE_OBJECTS", "0")
    env = hygiene._git_env()
    assert hygiene.KEY_ENV not in env
    assert hygiene.KEY_FILE_ENV not in env
    assert env["GIT_NO_REPLACE_OBJECTS"] == "1"


@pytest.mark.parametrize("where", ["message", "author", "committer", "tag", "path"])
def test_history_metadata_is_checked(repo, capsys, where):
    if where == "message":
        _git(repo, "commit", "-q", "--allow-empty", "-m", f"tested with {WORD}-analysis")
    elif where == "author":
        _git(repo, "commit", "-q", "--allow-empty", "-m", "x", GIT_AUTHOR_EMAIL=f"me@{DOMAIN}")
    elif where == "committer":
        _git(repo, "commit", "-q", "--allow-empty", "-m", "x", GIT_COMMITTER_EMAIL=f"me@{DOMAIN}")
    elif where == "tag":
        _git(repo, "tag", "-a", "v1", "-m", f"release for {WORD}")
    else:
        (repo / f"{WORD}.txt").write_text("x\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-q", "-m", "add")
        _git(repo, "rm", "-q", f"{WORD}.txt")
        _git(repo, "commit", "-q", "-m", "remove")
    assert hygiene.main(["--history"]) == 1
    assert WORD not in capsys.readouterr().out


def test_multiline_secret_is_reported_per_file_version_only(repo, capsys):
    body = "\n".join(["A" * 40] * 4)
    (repo / "k.txt").write_text(f"{BEGIN}\n{body}\n{END}\n")
    _git(repo, "add", ".")
    _git(repo, "commit", "-q", "-m", "key")
    _git(repo, "rm", "-q", "k.txt")
    _git(repo, "commit", "-q", "-m", "drop")
    assert hygiene.main(["--history"]) == 1
    assert "possible private key in a past file version" in capsys.readouterr().out


def test_short_fixture_markers_in_separate_commits_do_not_combine(repo):
    for name in ("one.txt", "two.txt"):
        (repo / name).write_text(f'"{BEGIN}\\nabc\\n{END}"\n' + "x" * 200 + "\n")
        _git(repo, "add", ".")
        _git(repo, "commit", "-q", "-m", name)
    assert hygiene.main(["--history"]) == 0


def test_missing_key_fails_closed_unless_explicitly_allowed(repo, tmp_path, monkeypatch, capsys):
    (repo / "a.txt").write_text(f"{WORD}\n")
    monkeypatch.delenv(hygiene.KEY_ENV)
    monkeypatch.setenv(hygiene.KEY_FILE_ENV, str(tmp_path / "absent.key"))
    assert hygiene.main([]) == 1
    assert "key not found" in capsys.readouterr().out
    assert hygiene.main(["--allow-missing-key"]) == 0
    assert "SKIPPED" in capsys.readouterr().out


def test_key_file_is_used_and_wrong_key_is_rejected(repo, tmp_path, monkeypatch, capsys):
    (repo / "a.txt").write_text(f"{WORD}\n")
    key_file = tmp_path / "hygiene.key"
    key_file.write_text(KEY + "\n")
    monkeypatch.delenv(hygiene.KEY_ENV)
    monkeypatch.setenv(hygiene.KEY_FILE_ENV, str(key_file))
    assert hygiene.main([]) == 1
    assert "forbidden private identifier" in capsys.readouterr().out
    key_file.write_text("another-key\n")
    assert hygiene.main([]) == 1
    assert "does not match" in capsys.readouterr().out


def test_secret_patterns_still_run_without_key(repo, tmp_path, monkeypatch, capsys):
    (repo / "k.txt").write_text(f"{BEGIN}\n" + "\n".join(["A" * 40] * 4) + f"\n{END}\n")
    _git(repo, "add", ".")
    monkeypatch.delenv(hygiene.KEY_ENV)
    monkeypatch.setenv(hygiene.KEY_FILE_ENV, str(tmp_path / "absent.key"))
    assert hygiene.main(["--allow-missing-key"]) == 1
    assert "possible private key" in capsys.readouterr().out


def test_denylist_is_not_recoverable_as_plain_hashes():
    import hashlib

    plain = hashlib.sha256(WORD.encode()).hexdigest()
    tokens = hygiene.DENYLISTS["ci"]["tokens"]
    assert plain not in tokens
    assert hygiene._token_mac(WORD, b"other-key") not in tokens


def test_history_requires_full_clone(repo, tmp_path_factory, monkeypatch, capsys):
    _git(repo, "commit", "-q", "--allow-empty", "-m", "second")
    shallow = tmp_path_factory.mktemp("shallow")
    subprocess.run(["git", "clone", "-q", "--depth", "1", f"file://{repo}", str(shallow)], check=True, capture_output=True)
    monkeypatch.chdir(shallow)
    assert hygiene.main(["--history"]) == 1
    assert "full clone" in capsys.readouterr().out


def _workflow(name):
    import yaml

    source = (Path(__file__).resolve().parents[1] / ".github/workflows" / name).read_text()
    return source, yaml.safe_load(source)


def test_tests_workflow_always_scans_without_key():
    source, workflow = _workflow("tests.yml")
    triggers = workflow.get("on", workflow.get(True))
    assert set(triggers) == {"push", "pull_request"}
    assert workflow["permissions"] == {"contents": "read"}
    assert "secrets.REPOSITORY_HYGIENE_KEY" not in source
    assert "HYGIENE_TRUSTED" not in source
    job = workflow["jobs"]["repository-hygiene"]
    assert "if" not in job
    checks = [step for step in job["steps"] if "check_repository_hygiene.py" in step.get("run", "")]
    assert len(checks) == 1
    assert "if" not in checks[0]
    assert checks[0]["run"].endswith("--history --allow-missing-key")


def test_keyed_workflow_only_loads_trusted_code():
    source, workflow = _workflow("hygiene-keyed.yml")
    assert workflow.get("on", workflow.get(True)) == {
        "push": {"branches": ["main"]}, "pull_request_target": {"branches": ["main"]},
    }
    assert workflow["permissions"] == {"contents": "read"}
    assert workflow["env"] == {"GIT_NO_REPLACE_OBJECTS": "1"}
    assert set(workflow["jobs"]) == {"repository-hygiene-keyed", "repository-hygiene-result"}
    job = workflow["jobs"]["repository-hygiene-keyed"]
    assert "permissions" not in job
    assert job["environment"] == "repository-hygiene"
    condition = job["if"]
    assert "vars.HYGIENE_TRUSTED_ACTORS != ''" in condition
    assert "github.event.pull_request.head.repo.id == github.event.pull_request.base.repo.id" in condition

    validate, checkout, setup, fetch, scan = job["steps"]
    steps = [step for entry in workflow["jobs"].values() for step in entry["steps"]]
    assert [step["uses"].split("@")[0] for step in steps if "uses" in step] == [
        "actions/checkout", "actions/setup-python",
    ]
    assert validate["env"] == {
        "TRUSTED_ACTORS": "${{ vars.HYGIENE_TRUSTED_ACTORS }}",
        "EVENT_ACTOR": "${{ github.actor }}",
        "TRIGGERING_ACTOR": "${{ github.triggering_actor }}",
        "PR_AUTHOR": "${{ github.event.pull_request.user.login }}",
    }
    assert checkout["with"] == {
        "ref": "${{ github.sha }}",
        "fetch-depth": 0,
        "fetch-tags": True,
        "persist-credentials": False,
    }
    assert setup["with"] == {"python-version-file": ".python-version"}
    assert fetch["if"] == "github.event_name == 'pull_request_target'"
    assert fetch["env"] == {
        "PR_NUMBER": "${{ github.event.pull_request.number }}",
        "PR_HEAD_SHA": "${{ github.event.pull_request.head.sha }}",
    }
    assert 'git fetch --no-tags --no-recurse-submodules origin "+refs/pull/${PR_NUMBER}/head:refs/remotes/pr/head"' in fetch["run"]
    assert '!= "$PR_HEAD_SHA"' in fetch["run"] and "exit 1" in fetch["run"]
    assert all("${{" not in step.get("run", "") for step in job["steps"])
    assert "git checkout" not in source and "git switch" not in source
    assert source.count("secrets.REPOSITORY_HYGIENE_KEY") == 1
    assert [step for step in steps if "secrets.REPOSITORY_HYGIENE_KEY" in str(step)] == [scan]
    assert scan["env"]["REPOSITORY_HYGIENE_KEY"] == "${{ secrets.REPOSITORY_HYGIENE_KEY }}"
    assert scan["run"].endswith("--history --summary-only --expect-set ci\n")
    assert "$GITHUB_OUTPUT" in scan["run"] and "$GITHUB_STEP_SUMMARY" in scan["run"]
    assert job["outputs"] == {
        "trusted_sha": "${{ steps.scan.outputs.trusted_sha }}",
        "scanned_sha": "${{ steps.scan.outputs.scanned_sha }}",
    }


@pytest.mark.parametrize(("allowlist", "event", "rerun", "expected"), [
    ('["agent","author"]', "pull_request_target", "agent", 0),
    ('["agent","author"]', "pull_request_target", "other", 1),
    ('["agent","author","reviewer"]', "pull_request_target", "reviewer", 0),
    ('["other-agent","other-author"]', "pull_request_target", "agent", 1),
    ('["AGENT","author"]', "pull_request_target", "agent", 1),
    ('"agent author"', "pull_request_target", "agent", 1),
    ('{"agent": "author"}', "pull_request_target", "agent", 1),
    ('["agent","author",1]', "pull_request_target", "agent", 1),
    ("invalid", "push", "agent", 1),
    ("[]", "push", "agent", 1),
    ('["author"]', "push", "agent", 0),
])
def test_keyed_actor_validator_uses_exact_membership(allowlist, event, rerun, expected):
    _, workflow = _workflow("hygiene-keyed.yml")
    validate = workflow["jobs"]["repository-hygiene-keyed"]["steps"][0]
    env = {
        **os.environ, "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
        "TRUSTED_ACTORS": allowlist, "GITHUB_EVENT_NAME": event, "EVENT_ACTOR": "agent",
        "TRIGGERING_ACTOR": rerun, "PR_AUTHOR": "author",
    }
    env.pop(hygiene.KEY_ENV, None)
    result = subprocess.run(["bash", "-e", "-c", validate["run"]], env=env, capture_output=True)
    assert result.returncode == expected
    assert result.stderr == (b"Repository hygiene check failed.\n" if expected else b"")
    assert result.stdout == b""


@pytest.mark.parametrize(("result", "exit_code"), [
    ("success", 0), ("skipped", 1), ("failure", 1), ("cancelled", 1), ("", 1),
])
def test_keyed_result_requires_success(result, exit_code):
    _, workflow = _workflow("hygiene-keyed.yml")
    job = workflow["jobs"]["repository-hygiene-result"]
    assert job["name"] == "Keyed repository hygiene result"
    assert job["needs"] == "repository-hygiene-keyed"
    assert job["if"] == "always()"
    assert job["permissions"] == {}
    assert "environment" not in job
    step, = job["steps"]
    assert "uses" not in step
    assert step["env"] == {"KEYED_RESULT": "${{ needs.repository-hygiene-keyed.result }}"}
    outcome = subprocess.run(["sh", "-c", step["run"]], env={**os.environ, "KEYED_RESULT": result})
    assert outcome.returncode == exit_code


def test_tag_push_requires_commit_in_main_history(repo):
    _, workflow = _workflow("tests.yml")
    job = workflow["jobs"]["tag-main-ancestry"]
    assert job["if"] == "github.event_name == 'push' && github.ref_type == 'tag'"
    assert "environment" not in job and "secrets." not in str(job)
    checkout, ancestry = job["steps"]
    assert checkout["with"] == {
        "ref": "refs/heads/main", "fetch-depth": 0, "fetch-tags": True, "persist-credentials": False,
    }
    _git(repo, "tag", "-a", "on-main", "-m", "fixture tag")
    _git(repo, "commit", "-qm", "main advances", "--allow-empty")
    _git(repo, "update-ref", "refs/remotes/origin/main", "HEAD")
    _git(repo, "switch", "-qc", "fixture-unmerged")
    _git(repo, "commit", "-qm", "unmerged commit", "--allow-empty")
    _git(repo, "tag", "off-main")
    for tag, expected in [("on-main", 0), ("off-main", 1)]:
        sha = subprocess.check_output(["git", "rev-parse", tag], text=True).strip()
        result = subprocess.run(["bash", "-e", "-c", ancestry["run"]], cwd=repo,
                                env={**os.environ, "GITHUB_SHA": sha})
        assert result.returncode == expected


def test_keyed_pr_fetch_scans_head_without_checkout(repo):
    _, workflow = _workflow("hygiene-keyed.yml")
    _, _, _, fetch, scan = workflow["jobs"]["repository-hygiene-keyed"]["steps"]
    _write_fixture_checker(repo)
    main_sha = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    _git(repo, "switch", "-qc", "fixture-pr")
    (repo / "a.txt").write_text(f"{BEGIN}\n{'A' * 120}\n{END}\n")
    _git(repo, "commit", "-qam", "synthetic PR change")
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    _git(repo, "update-ref", "refs/pull/1/head", head)
    _git(repo, "switch", "-q", "main")
    _git(repo, "branch", "-D", "fixture-pr")
    _git(repo, "remote", "add", "origin", str(repo))

    def fetch_head(expected):
        return subprocess.run(
            ["bash", "-e", "-c", fetch["run"]], cwd=repo, capture_output=True,
            env={**os.environ, "GIT_ALLOW_PROTOCOL": "file", "PR_NUMBER": "1", "PR_HEAD_SHA": expected},
        )

    old_run = fetch_head(main_sha)
    assert old_run.returncode == 1
    assert old_run.stdout == b"Repository hygiene check failed.\n"
    assert old_run.stderr == b""
    assert fetch_head(head).returncode == 0
    _git(repo, "update-ref", "-d", "refs/pull/1/head")
    assert (repo / "a.txt").read_text() == "clean\n"
    output = repo / ".git/scan-output"
    summary = repo / ".git/scan-summary"
    run = subprocess.run(
        ["bash", "-e", "-c", scan["run"]], cwd=repo, capture_output=True,
        env={**os.environ, "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}",
             "GITHUB_SHA": main_sha, "PR_HEAD_SHA": head,
             "GITHUB_OUTPUT": str(output), "GITHUB_STEP_SUMMARY": str(summary)},
    )
    assert run.returncode == 1
    assert run.stdout == b"Repository hygiene check failed.\n"
    assert run.stderr == b""
    assert output.read_text() == f"trusted_sha={main_sha}\nscanned_sha={head}\n"
    assert summary.read_text() == f"Trusted main SHA `{main_sha}`\n\nScanned SHA `{head}`\n"
