"""Use only synthetic inputs outside the checker's disposable worktree."""

import argparse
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


def _sets(inputs):
    _, identifiers, key_a, key_b = inputs
    return generate._generate(argparse.Namespace(
        identifiers=str(identifiers), key=[f"ci={key_a}", f"dev-a={key_b}"], list_version=VERSION,
    ))


def test_generate_and_verify_same_source_for_both_keys(inputs, monkeypatch, capsys):
    args = _arguments(inputs)
    assert generate.main(args) == 0
    output = capsys.readouterr()
    assert output.err.splitlines() == [
        f"ci: 2; list version {VERSION}", f"dev-a: 2; list version {VERSION}",
    ]
    for private in (KEY_A, KEY_B, IDENTIFIER, IDENTIFIER.upper(), "zzworkshop"):
        assert private not in output.out + output.err

    sets = _sets(inputs)
    monkeypatch.setattr(hygiene, "DENYLISTS", sets)
    monkeypatch.setattr(hygiene, "check_tracked_files",
                        lambda **_: hygiene._check_text("fixture.txt", IDENTIFIER.upper()))
    for name, key in (("ci", KEY_A), ("dev-a", KEY_B)):
        assert repr(sets[name]["key_check"]) in output.out
        assert len(sets[name]["tokens"]) == 2
        monkeypatch.setenv(hygiene.KEY_ENV, key)
        assert hygiene.main(["--expect-set", name]) == 1
        assert "forbidden private identifier" in capsys.readouterr().out

    assert generate.main([*args, "--verify"]) == 0
    output = capsys.readouterr()
    assert output.out == "ci: PASS\ndev-a: PASS\n"
    assert output.err == ""


def test_cli_output_can_be_installed_and_verified(inputs):
    tools_dir = inputs[0] / "tools"
    tools_dir.mkdir()
    generator = tools_dir / "generate_hygiene_denylists.py"
    generator.write_text(Path(generate.__file__).read_text())
    checker = tools_dir / "check_repository_hygiene.py"
    source = Path(hygiene.__file__).read_text()
    checker.write_text(source)
    command = [sys.executable, str(generator), *_arguments(inputs)]
    generated = subprocess.run(command, cwd=inputs[0], check=True, capture_output=True, text=True)
    start = source.index("\nDENYLISTS = ")
    end = source.index("\nTOKEN_RE = ", start)
    checker.write_text(source[:start] + "\nDENYLISTS = " + generated.stdout + source[end:])
    result = subprocess.run([*command, "--verify"], cwd=inputs[0], check=True, capture_output=True, text=True)
    assert result.stdout == "ci: PASS\ndev-a: PASS\n"
    assert result.stderr == ""


@pytest.mark.parametrize("change", ["missing", "extra", "version"])
def test_verify_reports_inexact_sets(inputs, monkeypatch, capsys, change):
    sets = _sets(inputs)
    if change == "missing":
        sets["ci"]["tokens"] = frozenset(sorted(sets["ci"]["tokens"])[1:])
    elif change == "extra":
        sets["ci"]["tokens"] |= {hygiene._token_mac("zzadditional", KEY_A.encode())}
    else:
        sets["ci"]["list_version"] = "wrong-version"
    monkeypatch.setattr(hygiene, "DENYLISTS", sets)
    assert generate.main([*_arguments(inputs), "--verify"]) == 1
    assert capsys.readouterr().out == "ci: FAIL\ndev-a: PASS\n"


@pytest.mark.parametrize(("key_value", "message"), [
    (KEY_A, "Each set needs a distinct key."),
    ("short-fixture", "Each key must be at least 32 bytes."),
])
def test_rejects_duplicate_or_short_keys_without_emitting_data(inputs, capsys, key_value, message):
    inputs[3].write_text(key_value)
    assert generate.main(_arguments(inputs)) == 1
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
    assert generate.main(_arguments((worktree, identifiers, key_a, key_b))) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Input files must be outside the repository worktree.\n"


def test_parse_and_read_errors_hide_private_paths_and_contents(inputs, capsys):
    worktree, _, key_a, key_b = inputs
    private = worktree.parent / IDENTIFIER
    private.write_bytes(KEY_A.encode() + b"\xff")
    assert generate.main(_arguments((worktree, private, key_a, key_b))) == 1
    assert capsys.readouterr().err == "Could not read the private inputs.\n"
    with pytest.raises(SystemExit) as exc:
        generate.main([*_arguments(inputs), KEY_B])
    assert exc.value.code == 2
    output = capsys.readouterr()
    assert output.out == ""
    assert output.err == "Invalid arguments. See --help.\n"
