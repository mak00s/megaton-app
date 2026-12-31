from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pandas as pd
import pytest
from megaton.errors import SheetNotFound

from megaton_lib.report_gmail_draft import build_report_draft_content
from megaton_lib.report_run import ReportRun
from megaton_lib.report_run_summary import normalize_report_summary
from megaton_lib.report_validation import (
    ExecutionTracker,
    finish_report_tracker,
    init_report_tracker,
)


SHEET_URL = "https://example.invalid"


@pytest.mark.parametrize(
    ("start_row", "save_options"),
    [
        (None, {
            "sort_by": None, "sort_desc": True, "create_if_missing": True,
            "auto_width": True, "freeze_header": True,
        }),
        (4, {"start_row": 4, "freeze_header": True, "auto_width": True}),
    ],
)
def test_empty_save_keeps_core_call_and_return_value(start_row, save_options):
    mg = Mock()
    mg.open.sheet.return_value = True
    mg.save.to.sheet.return_value = None
    tracker = ExecutionTracker()
    run = ReportRun("report", tracker, mg=mg)
    df = pd.DataFrame(columns=["date"])

    assert run.save_sheet(gs_url=SHEET_URL, sheet_name="data", df=df, start_row=start_row) is True

    assert mg.mock_calls == [call.open.sheet(SHEET_URL), call.save.to.sheet("data", df, **save_options)]

    summary = normalize_report_summary(tracker.run_summary, env={})
    assert summary["schema_version"] == "report-run-summary/v1"
    assert summary["entries"] == [{
        "target_url": SHEET_URL,
        "spreadsheet_id": "",
        "sheet_name": "data",
        "mode": "skipped_write",
        "rows": None,
        "date_column": "",
        "min_value": "",
        "max_value": "",
        "cell_updates": {},
        "note": "empty_dataframe",
    }]
    assert tracker.frame_cache == {}


def test_empty_offset_save_propagates_missing_sheet():
    mg = Mock()
    mg.open.sheet.return_value = True
    missing = SheetNotFound("Cannot save worksheet: data")
    mg.save.to.sheet.side_effect = missing
    tracker = ExecutionTracker()
    df = pd.DataFrame()

    with pytest.raises(SheetNotFound) as exc_info:
        tracker.save_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=df, start_row=4)

    assert exc_info.value is missing
    assert mg.mock_calls == [
        call.open.sheet(SHEET_URL),
        call.save.to.sheet("data", df, start_row=4, freeze_header=True, auto_width=True),
    ]
    assert tracker.run_summary["entries"] == []


def test_disabled_save_keeps_skip_and_avoids_core_calls():
    mg = Mock()
    tracker = ExecutionTracker(write_enabled=False)

    assert tracker.save_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=pd.DataFrame()) is False

    assert mg.mock_calls == []
    entry, = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"], entry["note"]) == ("skipped_write", None, "write_disabled")
    assert tracker.frame_cache == {}


def test_report_tracker_records_nonempty_overwrite():
    mg = Mock()
    mg.open.sheet.return_value = True
    mg.save.to.sheet.return_value = None
    tracker = ExecutionTracker()
    df = pd.DataFrame({"date": ["2026-04-01"]})

    assert tracker.save_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=df, start_row=4) is True

    assert mg.mock_calls == [
        call.open.sheet(SHEET_URL),
        call.save.to.sheet("data", df, start_row=4, freeze_header=True, auto_width=True),
    ]
    assert tracker.run_summary["entries"] == [{
        "target_url": SHEET_URL,
        "spreadsheet_id": "",
        "sheet_name": "data",
        "mode": "overwrite",
        "rows": 1,
        "date_column": "date",
        "min_value": "2026-04-01",
        "max_value": "2026-04-01",
        "cell_updates": {},
        "note": "",
    }]
    pd.testing.assert_frame_equal(tracker.frame_cache[(SHEET_URL, "data")], df)


@pytest.mark.parametrize("skip_if_empty", [True, False])
def test_empty_template_save_keeps_core_calls_and_entry(skip_if_empty):
    mg = Mock()
    mg.open.sheet.return_value = True
    mg.gs.sheets = ["data"]
    tracker = ExecutionTracker()
    df = pd.DataFrame()

    saved = tracker.save_sheet_from_template(
        mg, gs_url=SHEET_URL, sheet_name="data", df=df, skip_if_empty=skip_if_empty,
    )

    if skip_if_empty:
        assert saved is False
        assert mg.mock_calls == [call.open.sheet(SHEET_URL)]
        assert tracker.run_summary["entries"] == []
    else:
        assert saved is True
        assert mg.mock_calls == [call.open.sheet(SHEET_URL), call.save.to.sheet("data", df, start_row=3)]
        entry, = tracker.run_summary["entries"]
        assert (entry["mode"], entry["rows"], entry["note"]) == ("template_save", 0, "start_row=3")


def test_empty_group_replacement_keeps_core_calls_and_entry():
    mg = Mock()
    mg.open.sheet.return_value = True
    mg.gs.sheets = ["data"]
    mg.gs.sheet.data = []
    tracker = ExecutionTracker()
    df = pd.DataFrame(columns=["key"])

    result = tracker.replace_sheet_groups(
        mg, gs_url=SHEET_URL, sheet_name="data", df_new=df,
        remove_group_keys=["key"], sort_by=["key"], columns=["key"],
    )

    pd.testing.assert_frame_equal(result, df)
    assert mg.mock_calls == [
        call.open.sheet(SHEET_URL),
        call.gs.sheet.select("data"),
        call.save.to.sheet(df=result, sheet_name="data"),
    ]
    entry, = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"], entry["note"]) == (
        "replace_groups", 0, "group_keys=key",
    )


def test_draft_keeps_first_workbook_link_when_first_save_has_no_rows():
    mg = Mock()
    mg.open.sheet.return_value = True
    tracker = ExecutionTracker()
    tracker.save_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=pd.DataFrame())
    tracker.save_sheet(
        mg, gs_url="https://second.example.invalid", sheet_name="data", df=pd.DataFrame({"value": [1]}),
    )
    summary = normalize_report_summary(tracker.run_summary, env={})
    first, second = summary["entries"]
    assert (first["mode"], second["mode"]) == ("skipped_write", "overwrite")
    previous_summary = {
        **summary,
        "entries": [{**first, "mode": "overwrite", "rows": 0, "note": ""}, second],
    }

    before = build_report_draft_content(previous_summary, report_label="Report", body_template="{sheet_url}")
    after = build_report_draft_content(summary, report_label="Report", body_template="{sheet_url}")

    assert before.body == after.body == SHEET_URL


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
