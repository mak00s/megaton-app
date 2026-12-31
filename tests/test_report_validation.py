from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from megaton_lib.report_validation import (
    ExecutionTracker,
    finish_report_tracker,
    init_report_tracker,
)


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


def test_read_sheet_df_raises_by_default_when_workbook_cannot_open():
    mg = Mock()
    mg.open.sheet.return_value = False

    with pytest.raises(RuntimeError, match="Could not open sheet URL"):
        ExecutionTracker().read_sheet_df(mg, "https://example.com", "summary")


@pytest.mark.parametrize("kwargs", [{}, {"strict": True}], ids=["default", "explicit"])
def test_read_sheet_df_propagates_api_error(kwargs):
    mg = Mock()
    error = RuntimeError("API temporarily unavailable")
    mg.gs.sheet.select.side_effect = error

    with pytest.raises(RuntimeError) as raised:
        ExecutionTracker().read_sheet_df(mg, "https://example.com", "summary", **kwargs)

    assert raised.value is error


def test_read_sheet_df_propagates_normalization_error_by_default(monkeypatch):
    mg = Mock()
    mg.gs.sheet.data = [{"count": 1}]
    tracker = ExecutionTracker()
    error = ValueError("invalid sheet values")
    monkeypatch.setattr(tracker, "normalize_sheet_df", Mock(side_effect=error))

    with pytest.raises(ValueError) as raised:
        tracker.read_sheet_df(mg, "https://example.com", "summary")

    assert raised.value is error


def test_read_sheet_df_non_strict_warns_and_returns_empty_dataframe(caplog):
    mg = Mock()
    mg.gs.sheet.select.side_effect = RuntimeError("API temporarily unavailable")

    result = ExecutionTracker().read_sheet_df(
        mg, "https://example.com", "summary", strict=False,
    )

    pd.testing.assert_frame_equal(result, pd.DataFrame())
    assert caplog.record_tuples == [(
        "megaton_lib.report_validation",
        logging.WARNING,
        "read_sheet_df(summary) failed, returning empty DataFrame: API temporarily unavailable",
    )]


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ([], pd.DataFrame()),
        ([{" count ": " "}, {" count ": "1"}], pd.DataFrame({"count": ["1"]})),
    ],
    ids=["empty", "with-rows"],
)
def test_read_sheet_df_returns_normalized_rows(rows, expected):
    mg = Mock()
    mg.gs.sheet.data = rows

    result = ExecutionTracker().read_sheet_df(mg, "https://example.com", "summary")

    pd.testing.assert_frame_equal(result, expected)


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
