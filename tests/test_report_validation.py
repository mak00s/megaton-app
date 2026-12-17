from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from megaton_lib.report_run import ReportRun
from megaton_lib.report_run_summary import normalize_report_summary
from megaton_lib.report_validation import ExecutionTracker, finish_report_tracker, init_report_tracker


SHEET_URL = "https://example.invalid"


@pytest.mark.parametrize(
    ("start_row", "write_enabled", "expected_note"),
    [(None, True, "empty_dataframe"), (4, True, "empty_dataframe"), (None, False, "write_disabled")],
)
def test_report_run_skips_empty_save(monkeypatch, start_row, write_enabled, expected_note):
    save = Mock()
    monkeypatch.setattr("megaton_lib.report_validation.save_sheet_table", save)
    tracker = ExecutionTracker(write_enabled=write_enabled)
    run = ReportRun("report", tracker)

    assert run.save_sheet(
        gs_url=SHEET_URL, sheet_name="data", df=pd.DataFrame(columns=["date"]), start_row=start_row,
    ) is False

    save.assert_not_called()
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
        "note": expected_note,
    }]
    assert tracker.frame_cache == {}


def test_report_tracker_records_nonempty_overwrite():
    save = Mock(return_value=None)
    mg = SimpleNamespace(
        open=SimpleNamespace(sheet=Mock(return_value=True)),
        save=SimpleNamespace(to=SimpleNamespace(sheet=save)),
    )
    tracker = ExecutionTracker()
    df = pd.DataFrame({"date": ["2026-04-01"]})

    assert tracker.save_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=df, start_row=4) is True

    save.assert_called_once_with("data", df, start_row=4, freeze_header=True, auto_width=True)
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


def test_report_tracker_skips_empty_append():
    tracker = ExecutionTracker()
    mg = Mock()

    assert tracker.append_sheet(mg, gs_url=SHEET_URL, sheet_name="data", df=pd.DataFrame()) is False

    assert mg.mock_calls == []
    entry, = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"], entry["note"]) == ("skipped_write", None, "empty_dataframe")


@pytest.mark.parametrize(
    ("method", "kwargs", "expected_result"),
    [
        ("save_sheet_from_template", {"df": pd.DataFrame(), "skip_if_empty": False}, False),
        ("replace_sheet_groups", {
            "df_new": pd.DataFrame(columns=["key"]),
            "remove_group_keys": ["key"],
            "sort_by": ["key"],
            "columns": ["key"],
        }, None),
    ],
)
def test_report_tracker_records_empty_sheet_result(method, kwargs, expected_result):
    mg = SimpleNamespace(
        open=SimpleNamespace(sheet=Mock(return_value=True)),
        gs=SimpleNamespace(sheets=["data"], workbook=Mock(), sheet=SimpleNamespace(data=[], select=Mock())),
        save=SimpleNamespace(to=SimpleNamespace(sheet=Mock())),
    )
    tracker = ExecutionTracker()

    result = getattr(tracker, method)(mg, gs_url=SHEET_URL, sheet_name="data", **kwargs)

    if expected_result is False:
        assert result is False
    else:
        assert result.empty
    mg.save.to.sheet.assert_not_called()
    entry, = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"], entry["note"]) == ("skipped_write", None, "empty_dataframe")


def test_empty_template_save_records_worksheet_creation():
    worksheet = SimpleNamespace(batch_clear=Mock(), row_count=10)
    mg = SimpleNamespace(
        open=SimpleNamespace(sheet=Mock(return_value=True)),
        gs=SimpleNamespace(
            sheets=["template"],
            workbook=SimpleNamespace(duplicate_sheet=Mock()),
            sheet=SimpleNamespace(id=1, select=Mock(return_value=True), worksheet=worksheet),
        ),
        save=SimpleNamespace(to=SimpleNamespace(sheet=Mock())),
    )
    tracker = ExecutionTracker()

    assert tracker.save_sheet_from_template(
        mg, gs_url=SHEET_URL, sheet_name="data", df=pd.DataFrame(),
        template_sheet="template", skip_if_empty=False,
    ) is True

    mg.gs.workbook.duplicate_sheet.assert_called_once_with(1, new_sheet_name="data")
    worksheet.batch_clear.assert_called_once_with(["3:10"])
    entry, = tracker.run_summary["entries"]
    assert (entry["mode"], entry["rows"], entry["note"]) == (
        "template_save", None, "worksheet_created empty_dataframe",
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
