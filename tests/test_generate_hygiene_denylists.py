"""Use only synthetic inputs outside the checker's disposable worktree."""

import argparse
import json
import subprocess
import sys
from pathlib import Path

import pytest

from tools import check_repository_hygiene as hygiene
from tools import generate_hygiene_denylists as generate


KEY_A = "fixture-alpha-" * 3
KEY_B = "fixture-bravo-" * 3
IDENTIFIER = "zzfixture"
VERSION = "2027-01-01.1"


@pytest.fixture
def inputs(tmp_path, monkeypatch):
    worktree = tmp_path / "checkout"
    worktree.mkdir()
    monkeypatch.setattr(generate, "WORKTREE", worktree)
    identifiers = tmp_path / "identifiers"
    identifiers.write_text(f"  {IDENTIFIER.upper()} \n\n{IDENTIFIER}\nzzworkshop\n")
    key_a = tmp_path / "key-a"
    key_a.write_text(f"{KEY_A}\n")
    key_b = tmp_path / "key-b"
    key_b.write_text(f"{KEY_B}\n")
    return worktree, identifiers, key_a, key_b


def _arguments(inputs):
    _, identifiers, key_a, key_b = inputs
    return [
        "--identifiers", str(identifiers), "--key", f"ci={key_a}",
        "--key", f"dev-a={key_b}", "--list-version", VERSION,
    ]


def _generate_args(inputs):
    return [*_arguments(inputs), "--output", str(inputs[0].parent / "sets.json")]


def _sets(inputs):
    _, identifiers, key_a, key_b = inputs
    return generate._generate(argparse.Namespace(
        identifiers=str(identifiers), key=[f"ci={key_a}", f"dev-a={key_b}"], list_version=VERSION,
    ))


def test_generate_and_verify_same_source_for_both_keys(inputs, monkeypatch, capsys):
    inputs[1].write_text(inputs[1].read_text() + "zz-fixture\nzz.fixture\nStraße\n")
    args = _arguments(inputs)
    assert generate.main(_generate_args(inputs)) == 0
    output = capsys.readouterr()
    assert output.err.splitlines() == [
        f"ci: 5; list version {VERSION}", f"dev-a: 5; list version {VERSION}",
    ]
    for private in (KEY_A, KEY_B, IDENTIFIER, IDENTIFIER.upper(), "zzworkshop"):
        assert private not in output.out + output.err

    sets = _sets(inputs)
    public_data = (inputs[0].parent / "sets.json").read_text()
    assert json.loads(public_data) == sets
    assert output.out == ""
    assert all(private not in public_data for private in (KEY_A, KEY_B, IDENTIFIER))
    monkeypatch.setattr(hygiene, "DENYLISTS", sets)
    draft = inputs[0].parent / "draft.txt"
    draft.write_text(f"{IDENTIFIER.upper()}\nbefore zz-fixture after\nzz.fixture\nSTRASSE\n")
    for name, key in (("ci", KEY_A), ("dev-a", KEY_B)):
        assert len(sets[name]["tokens"]) == 5
        monkeypatch.setenv(hygiene.KEY_ENV, key)
        assert hygiene.main(["--expect-set", name, "--text-file", str(draft)]) == 1
        assert capsys.readouterr().out.splitlines()[1:] == [
            f"- text file 1:{line}: forbidden private identifier" for line in (1, 2, 3, 4)
        ]

    candidate = inputs[0] / "candidate.py"
    _write_candidate(candidate, sets)
    assert generate.main([*args, "--verify", "--candidate", str(candidate)]) == 0
    output = capsys.readouterr()
    assert output.out == "ci: PASS\ndev-a: PASS\n"
    assert output.err == ""


def _write_candidate(path, sets, *, before=b"", after=b""):
    path.write_bytes(before + generate.BEGIN + b"\nDENYLISTS = " + repr(sets).encode()
                     + b"\n" + generate.END + b"\n" + after)


@pytest.mark.parametrize("registered_names", [
    ("legacy",),
    ("legacy", "ci"),
    ("legacy", "ci", "dev-a", "dev-b"),
    ("ci", "dev-a", "dev-b"),
], ids=["legacy-only", "trial-ci", "production-with-legacy", "production"])
def test_isolated_cli_generates_applies_and_verifies_data(inputs, registered_names):
    tools_dir = inputs[0] / "tools"
    tools_dir.mkdir()
    generator = tools_dir / "generate_hygiene_denylists.py"
    generator.write_text(Path(generate.__file__).read_text())
    checker = tools_dir / "check_repository_hygiene.py"
    initial = {}
    for name in registered_names:
        key = f"fixture-previous-{name}".encode()
        initial[name] = {
            "key_check": hygiene._token_mac(hygiene.KEY_CHECK_TEXT, key),
            "tokens": [hygiene._token_mac("zzprevious", key)],
            "list_version": None if name == "legacy" else "previous-version",
            "retiring": name == "legacy",
        }
    source = Path(hygiene.__file__).read_bytes()
    before, begin, block = source.partition(generate.BEGIN + b"\n")
    _, end, after = block.partition(generate.END + b"\n")
    assert begin and end
    _write_candidate(checker, initial, before=before, after=after)

    command = [sys.executable, "-I", str(generator)]
    cwd = inputs[0]
    data = cwd.parent / "sets.json"
    third_key = cwd.parent / "key-c"
    third_key.write_text("fixture-charlie-" * 3)
    generation_args = [*_arguments(inputs), "--key", f"dev-b={third_key}"]
    subprocess.run(
        [*command, *generation_args, "--output", str(data)], cwd=cwd, check=True, capture_output=True,
    )
    candidate = cwd / "candidate.py"
    source = checker.read_bytes()
    prefix, _, suffix = generate._checker_data(checker)
    assert source.startswith(prefix) and source.endswith(suffix)
    retained = {"legacy": initial["legacy"]} if "legacy" in initial else {}
    keep_args = ["--keep-set", "legacy"] if retained else []
    side_effect = cwd / "candidate-executed"
    code = f"\nfrom pathlib import Path\nPath({str(side_effect)!r}).touch()\nraise RuntimeError()\n".encode()
    candidate.write_bytes(source + code)
    subprocess.run(
        [*command, "--apply", str(data), "--checker", str(candidate), *keep_args],
        cwd=cwd, check=True, capture_output=True,
    )
    applied_prefix, applied, applied_suffix = generate._checker_data(candidate)
    assert applied_prefix == prefix
    assert applied_suffix == suffix + code
    assert applied == {**retained, **json.loads(data.read_text())}
    result = subprocess.run(
        [*command, *generation_args, "--verify", "--candidate", str(candidate), *keep_args],
        cwd=cwd, check=True, capture_output=True, text=True,
    )
    assert result.stdout == "ci: PASS\ndev-a: PASS\ndev-b: PASS\n" + ("legacy: PASS\n" if retained else "")
    assert result.stderr == ""
    assert not side_effect.exists()


def test_retiring_exemption_checks_candidate_against_trusted_data(inputs, monkeypatch, capsys):
    trusted = inputs[0] / "trusted.py"
    legacy = {**_sets(inputs)["ci"], "list_version": None, "retiring": True}
    _write_candidate(trusted, {"legacy": legacy})
    candidate = inputs[0] / "candidate.py"
    _write_candidate(candidate, {**_sets(inputs), "legacy": {**legacy, "tokens": legacy["tokens"][:1]}})
    monkeypatch.setattr(generate, "CHECKER", trusted)
    # Test checker supplies the real MAC helpers while the trusted data above
    # represents the registry in a reviewed export.
    original_run_path = generate.runpy.run_path
    monkeypatch.setattr(generate.runpy, "run_path", lambda _: original_run_path(hygiene.__file__))
    assert generate.main([
        *_arguments(inputs), "--verify", "--candidate", str(candidate), "--keep-set", "legacy",
    ]) == 1
    assert capsys.readouterr().out == "ci: PASS\ndev-a: PASS\nlegacy: FAIL\n"


@pytest.mark.parametrize("change", ["missing", "extra", "version", "retiring", "extra-set"])
def test_verify_reports_inexact_sets(inputs, capsys, change):
    sets = _sets(inputs)
    expected = "ci: FAIL\ndev-a: PASS\n"
    if change == "missing":
        sets["ci"]["tokens"].pop()
    elif change == "extra":
        sets["ci"]["tokens"].append(hygiene._token_mac("zzadditional", KEY_A.encode()))
    elif change == "version":
        sets["ci"]["list_version"] = "wrong-version"
    elif change == "retiring":
        sets["ci"]["retiring"] = True
    else:
        sets["unexpected"] = {**sets["ci"]}
        expected = "ci: PASS\ndev-a: PASS\nunexpected: FAIL\n"
    candidate = inputs[0] / "candidate.py"
    _write_candidate(candidate, sets)
    assert generate.main([*_arguments(inputs), "--verify", "--candidate", str(candidate)]) == 1
    assert capsys.readouterr().out == expected
    if change == "extra-set":
        assert generate.main([
            *_arguments(inputs), "--verify", "--candidate", str(candidate), "--keep-set", "unexpected",
        ]) == 1
        assert "must name existing retiring sets" in capsys.readouterr().err


def test_apply_requires_explicit_policy_for_sets_absent_from_json(inputs, monkeypatch, capsys):
    candidate = inputs[0] / "candidate.py"
    initial = _sets(inputs)
    _write_candidate(candidate, initial)
    original = candidate.read_bytes()
    data = inputs[0].parent / "sets.json"
    data.write_text(json.dumps({"ci": initial["ci"]}))
    monkeypatch.setattr(generate.runpy, "run_path", lambda *_: pytest.fail("apply must not load the checker"))
    command = ["--apply", str(data), "--checker", str(candidate)]
    assert generate.main(command) == 1
    assert candidate.read_bytes() == original
    assert "Explicitly keep or drop" in capsys.readouterr().err
    assert generate.main([*command, "--drop-set", "dev-a"]) == 0
    assert generate._checker_data(candidate)[1] == {"ci": initial["ci"]}


@pytest.mark.parametrize("invalid", [
    "@sample", "_sample", "sample-", "sample.", "separate sample", "İdemo", "ıdemo",
])
def test_invalid_identifier_reports_only_line(inputs, capsys, invalid):
    inputs[1].write_text(f"{IDENTIFIER}\n{invalid}\n")
    assert generate.main(_generate_args(inputs)) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Invalid identifier on line 2.\n"
    assert not (inputs[0].parent / "sets.json").exists()


def test_apply_rejects_symlink_target(inputs, capsys):
    target = inputs[0] / "checker.py"
    _write_candidate(target, _sets(inputs))
    original = target.read_bytes()
    link = target.with_name("linked.py")
    link.symlink_to(target)
    assert generate.main(_generate_args(inputs)) == 0
    capsys.readouterr()
    data = inputs[0].parent / "sets.json"
    assert generate.main(["--apply", str(data), "--checker", str(link)]) == 1
    assert capsys.readouterr().err == "The checker update target must not be a symbolic link.\n"
    assert link.is_symlink()
    assert target.read_bytes() == original


def test_apply_rejects_symlink_parent(inputs, capsys):
    target = inputs[0] / "checker.py"
    _write_candidate(target, _sets(inputs))
    original = target.read_bytes()
    link = target.parent.with_name("linked-checkout")
    link.symlink_to(target.parent, target_is_directory=True)
    assert generate.main(_generate_args(inputs)) == 0
    capsys.readouterr()
    data = inputs[0].parent / "sets.json"
    assert generate.main(["--apply", str(data), "--checker", str(link / target.name)]) == 1
    assert capsys.readouterr().err == "The checker update target must not resolve to a different path.\n"
    assert target.read_bytes() == original


def test_rejects_json_output_in_worktree(inputs, capsys):
    path = inputs[0] / "sets.json"
    assert generate.main([*_arguments(inputs), "--output", str(path)]) == 1
    assert not path.exists()
    assert "outside the repository worktree" in capsys.readouterr().err


def test_rejects_case_insensitive_worktree_alias(inputs, capsys):
    worktree, _, key_a, key_b = inputs
    inside = worktree / "private"
    inside.write_text(IDENTIFIER)
    alias = worktree.with_name(worktree.name.upper()) / inside.name
    if not alias.exists():
        pytest.skip("case-sensitive filesystem")
    assert generate.main(_generate_args((worktree, alias, key_a, key_b))) == 1
    assert "outside the repository worktree" in capsys.readouterr().err


@pytest.mark.parametrize(("key_value", "message"), [
    (KEY_A, "Each set needs a distinct key."),
    ("short-fixture", "Each key must be at least 32 bytes."),
])
def test_rejects_duplicate_or_short_keys_without_emitting_data(inputs, capsys, key_value, message):
    inputs[3].write_text(key_value)
    assert generate.main(_generate_args(inputs)) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == f"{message}\n"


@pytest.mark.parametrize("kind", ["identifiers", "key", "symlink"])
def test_rejects_inputs_in_worktree(inputs, capsys, kind):
    worktree, identifiers, key_a, key_b = inputs
    inside = worktree / "private"
    inside.write_text(f"{KEY_A}\n{IDENTIFIER}\n")
    if kind == "identifiers":
        identifiers = inside
    elif kind == "key":
        key_a = inside
    else:
        key_a.unlink()
        key_a.symlink_to(inside)
    assert generate.main(_generate_args((worktree, identifiers, key_a, key_b))) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Private inputs and JSON output must be outside the repository worktree.\n"


def test_parse_and_read_errors_hide_private_paths_and_contents(inputs, capsys):
    worktree, _, key_a, key_b = inputs
    private = worktree.parent / IDENTIFIER
    private.write_bytes(KEY_A.encode() + b"\xff")
    assert generate.main(_generate_args((worktree, private, key_a, key_b))) == 1
    assert capsys.readouterr().err == "Could not read or write the requested data.\n"
    with pytest.raises(SystemExit) as exc:
        generate.main([*_arguments(inputs), KEY_B])
    assert exc.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Invalid arguments. See --help.\n"
