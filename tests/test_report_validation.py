from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from megaton_lib.report_validation import ExecutionTracker, finish_report_tracker, init_report_tracker


def test_report_tracker_persists_summary(monkeypatch, tmp_path, capsys):
    summary_path = tmp_path / "run-summary.json"
    monkeypatch.setenv("MEGATON_RUN_SUMMARY_PATH", str(summary_path))

    tracker = init_report_tracker(
        "demo-report",
        report_start="2026-04-01",
        report_end="2026-04-30",
    )
    finish_report_tracker(tracker, status="passed", notes=["ok"], errors=[])

    payload = json.loads(Path(summary_path).read_text(encoding="utf-8"))
    assert payload["report"] == "demo-report"
    assert payload["window"] == {
        "report_start": "2026-04-01",
        "report_end": "2026-04-30",
    }
    assert payload["validation"]["status"] == "passed"
    assert payload["validation"]["notes"] == ["ok"]
    assert payload["status"] == "success"

    stdout = capsys.readouterr().out
    assert "Execution summary:" in stdout
    assert "Validation status: passed" in stdout


@pytest.fixture
def append_mg():
    return SimpleNamespace(
        open=SimpleNamespace(sheet=Mock(return_value=True)),
        append=SimpleNamespace(to=SimpleNamespace(sheet=Mock())),
        report=SimpleNamespace(data=pd.DataFrame({"value": [99]})),
    )


def test_append_sheet_writes_and_records_supplied_frame(append_mg):
    tracker = ExecutionTracker()
    df = pd.DataFrame({"value": [1, 2]})

    assert tracker.append_sheet(append_mg, gs_url="book", sheet_name="tab", df=df) is True

    append_mg.open.sheet.assert_called_once_with("book")
    append_mg.append.to.sheet.assert_called_once_with(sheet_name="tab", df=df)
    pd.testing.assert_frame_equal(tracker.frame_cache[("book", "tab")], df)
    (entry,) = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"]) == ("append", 2)


@pytest.mark.parametrize("df", [pd.DataFrame(columns=["value"]), None])
def test_append_sheet_skips_missing_rows(append_mg, df):
    tracker = ExecutionTracker()

    assert tracker.append_sheet(append_mg, gs_url="book", sheet_name="tab", df=df) is False

    append_mg.open.sheet.assert_not_called()
    append_mg.append.to.sheet.assert_not_called()
    assert tracker.run_summary["entries"] == []


def test_append_sheet_skips_disabled_write(append_mg):
    tracker = ExecutionTracker(write_enabled=False)

    assert tracker.append_sheet(
        append_mg, gs_url="book", sheet_name="tab", df=append_mg.report.data
    ) is False

    append_mg.open.sheet.assert_not_called()
    append_mg.append.to.sheet.assert_not_called()
    (entry,) = tracker.run_summary["entries"]
    assert entry["mode"] == "skipped_write"
