"""Tests for megaton_lib.ga4_helpers."""

import types
from unittest.mock import MagicMock

import pandas as pd
import pytest

from megaton_lib.ga4_helpers import (
    SiteCollectionError,
    SiteCollectionOutcome,
    SiteFailure,
    build_filter,
    collect_site_frames,
    collect_site_frames_with_outcome,
    fetch_named_clinic_report_data_or_empty,
    merge_dataframes,
    report_data_or_empty,
    run_report_merge,
    run_report_data_or_empty,
    run_report_df,
    to_datetime_col,
    to_numeric_cols,
)


def _make_mg(df: pd.DataFrame | None = None):
    mg = MagicMock()
    if df is not None:
        mg.report.run.return_value = types.SimpleNamespace(df=df)
    else:
        mg.report.run.return_value = None
    return mg


class TestRunReportDf:
    def test_returns_df_from_result(self):
        expected = pd.DataFrame({"sessions": [42]})
        mg = _make_mg(expected)
        df = run_report_df(mg, ["date"], ["sessions"], filter_d="x==1", sort="date")
        assert len(df) == 1
        assert df["sessions"].iloc[0] == 42
        mg.report.run.assert_called_once_with(
            d=["date"],
            m=["sessions"],
            filter_d="x==1",
            sort="date",
            show=False,
        )

    def test_returns_empty_on_none(self):
        mg = _make_mg(None)
        df = run_report_df(mg, ["date"], ["sessions"])
        assert df.empty

    def test_limit_passed_to_run(self):
        mg = _make_mg(pd.DataFrame({"sessions": [1]}))
        run_report_df(mg, ["date"], ["sessions"], limit=50)
        mg.report.run.assert_called_once_with(
            d=["date"],
            m=["sessions"],
            filter_d=None,
            sort=None,
            show=False,
            limit=50,
        )

    def test_limit_none_not_passed(self):
        mg = _make_mg(pd.DataFrame({"sessions": [1]}))
        run_report_df(mg, ["date"], ["sessions"])
        call_kwargs = mg.report.run.call_args.kwargs
        assert "limit" not in call_kwargs


class TestMergeDataframes:
    def test_merges_in_order_and_coerces_int_columns(self):
        base = pd.DataFrame({"page": ["/a", "/b"], "pv": [10, 20]})
        footer = pd.DataFrame({"page": ["/a"], "footer_views": [3]})
        video = pd.DataFrame({"page": ["/a", "/b"], "video_views": [1, 2]})
        out = merge_dataframes(
            [base, footer, video],
            on="page",
            how="left",
            int_cols=["footer_views", "video_views"],
        )
        assert out.columns.tolist() == ["page", "pv", "footer_views", "video_views"]
        assert out["footer_views"].tolist() == [3, 0]
        assert out["video_views"].tolist() == [1, 2]

    def test_skips_empty_or_none_frames(self):
        base = pd.DataFrame({"k": [1], "v": [10]})
        out = merge_dataframes([base, None, pd.DataFrame()], on="k")
        assert out.equals(base)


class TestReportDataOrEmpty:
    def test_returns_empty_with_expected_cols_when_no_data(self):
        mg = MagicMock()
        mg.report.data = None
        df = report_data_or_empty(mg, ["month", "users"])
        assert df.columns.tolist() == ["month", "users"]
        assert df.empty

    def test_fills_missing_cols_and_reorders(self):
        mg = MagicMock()
        mg.report.data = pd.DataFrame({"month": ["202601"], "users": [10]})
        df = report_data_or_empty(mg, ["month", "clinic", "users"])
        assert df.columns.tolist() == ["month", "clinic", "users"]
        assert df.loc[0, "month"] == "202601"
        assert pd.isna(df.loc[0, "clinic"])
        assert df.loc[0, "users"] == 10


class TestCollectSiteFrames:
    def test_collects_non_empty_frames(self):
        mg = MagicMock()
        sites = pd.DataFrame(
            [
                {"clinic": "A", "ga4_property_id": "111"},
                {"clinic": "B", "ga4_property_id": "222"},
            ]
        )

        def fetch_fn(_mg, _site, clinic, _ga4):
            return pd.DataFrame({"clinic": [clinic], "x": [1]})

        frames = collect_site_frames(mg, sites, fetch_fn=fetch_fn, warn_label="_x")
        assert len(frames) == 2
        mg.use_property.assert_any_call("111", refresh_metadata=False)
        mg.use_property.assert_any_call("222", refresh_metadata=False)

    def test_skips_missing_property_and_skip_clinic(self):
        mg = MagicMock()
        sites = pd.DataFrame(
            [
                {"clinic": "A", "ga4_property_id": ""},
                {"clinic": "B", "ga4_property_id": "222"},
            ]
        )

        frames = collect_site_frames(
            mg,
            sites,
            fetch_fn=lambda *_: pd.DataFrame({"ok": [1]}),
            skip_clinics={"B"},
            warn_on_missing_property=True,
        )
        assert frames == []

    def test_continues_when_fetch_fn_raises(self):
        mg = MagicMock()
        sites = pd.DataFrame(
            [
                {"clinic": "A", "ga4_property_id": "111"},
                {"clinic": "B", "ga4_property_id": "222"},
            ]
        )

        def fetch_fn(_mg, _site, clinic, _ga4):
            if clinic == "A":
                raise RuntimeError("boom")
            return pd.DataFrame({"clinic": [clinic]})

        frames = collect_site_frames(mg, sites, fetch_fn=fetch_fn, warn_label="_test")
        assert len(frames) == 1
        assert frames[0]["clinic"].iloc[0] == "B"


class TestSiteCollectionOutcome:
    @pytest.fixture
    def sites(self):
        return pd.DataFrame({"clinic": ["A", "B"], "ga4_property_id": ["111", "222"]})

    def test_all_failed_by_default(self, sites):
        fetch = MagicMock(side_effect=[RuntimeError("boom"), ValueError("bad response")])

        with pytest.raises(
            SiteCollectionError, match=r"2 of 2.*A \(RuntimeError\).*B \(ValueError\)",
        ) as exc:
            collect_site_frames(MagicMock(), sites, fetch_fn=fetch)

        outcome = exc.value.outcome
        assert outcome.status == "all_failed"
        assert outcome == SiteCollectionOutcome(
            attempted=2,
            with_rows=0,
            empty=0,
            failed=(
                SiteFailure("A", "111", "RuntimeError", "boom"),
                SiteFailure("B", "222", "ValueError", "bad response"),
            ),
            skipped=0,
        )

    def test_single_site_failure(self, sites):
        fetch = MagicMock(side_effect=RuntimeError("boom"))

        with pytest.raises(SiteCollectionError) as exc:
            collect_site_frames_with_outcome(MagicMock(), sites.iloc[:1], fetch_fn=fetch)

        assert exc.value.outcome.status == "all_failed"
        assert exc.value.outcome.attempted == 1

    def test_property_selection_failure_is_counted(self, sites):
        mg = MagicMock()
        mg.use_property.side_effect = PermissionError("denied")
        fetch = MagicMock()

        with pytest.raises(SiteCollectionError) as exc:
            collect_site_frames_with_outcome(mg, sites, fetch_fn=fetch)

        fetch.assert_not_called()
        assert exc.value.outcome.status == "all_failed"
        assert exc.value.outcome.failed == (
            SiteFailure("A", "111", "PermissionError", "denied"),
            SiteFailure("B", "222", "PermissionError", "denied"),
        )

    def test_partial_failure_returns_frames_and_details(self, sites, capsys):
        frame = pd.DataFrame({"rows": [1]})
        fetch = MagicMock(side_effect=[RuntimeError("boom"), frame])

        frames, outcome = collect_site_frames_with_outcome(
            MagicMock(), sites, fetch_fn=fetch, warn_label="_test",
        )

        assert len(frames) == 1
        assert frames[0] is frame
        assert outcome.status == "partial"
        assert outcome == SiteCollectionOutcome(
            2, 1, 0, (SiteFailure("A", "111", "RuntimeError", "boom"),), 0,
        )
        assert capsys.readouterr().out == "[warn] _test clinic failed: A (111) boom\n"

    def test_raise_on_partial_failure_even_when_success_is_empty(self, sites):
        fetch = MagicMock(side_effect=[RuntimeError("boom"), None])

        with pytest.raises(SiteCollectionError) as exc:
            collect_site_frames(MagicMock(), sites, fetch_fn=fetch, on_partial_failure="raise")

        assert exc.value.outcome.status == "partial"
        assert exc.value.outcome.empty == 1
        assert fetch.call_count == 2

    def test_warn_on_all_failed_returns_empty_list(self, sites, capsys):
        fetch = MagicMock(side_effect=ValueError("bad response"))

        assert collect_site_frames(MagicMock(), sites, fetch_fn=fetch, on_all_failed="warn") == []
        assert capsys.readouterr().out.splitlines() == [
            "[warn] ga4 clinic failed: A (111) bad response",
            "[warn] ga4 clinic failed: B (222) bad response",
        ]

    def test_failure_details_truncate_long_message(self, sites, capsys):
        message = "x" * 300
        fetch = MagicMock(side_effect=ValueError(message))

        frames, outcome = collect_site_frames_with_outcome(
            MagicMock(), sites.iloc[:1], fetch_fn=fetch, on_all_failed="warn",
        )

        assert frames == []
        assert outcome.status == "all_failed"
        assert outcome.failed[0].message == message[:197] + "..."
        assert capsys.readouterr().out == f"[warn] ga4 clinic failed: A (111) {message}\n"

    def test_success_with_zero_rows(self, sites):
        fetch = MagicMock(side_effect=[pd.DataFrame(), None])

        frames, outcome = collect_site_frames_with_outcome(MagicMock(), sites, fetch_fn=fetch)

        assert frames == []
        assert outcome.status == "ok"
        assert outcome == SiteCollectionOutcome(2, 0, 2, (), 0)

    @pytest.mark.parametrize(("case", "skipped"), [("empty", 0), ("excluded", 2), ("missing", 2)])
    def test_no_sites_attempted(self, sites, case, skipped):
        if case == "empty":
            sites = sites.iloc[:0]
        elif case == "missing":
            sites["ga4_property_id"] = ["", None]
        mg = MagicMock()
        fetch = MagicMock()

        frames, outcome = collect_site_frames_with_outcome(
            mg, sites, fetch_fn=fetch, skip_clinics={"A", "B"} if case == "excluded" else None,
        )

        assert frames == []
        assert outcome.status == "no_sites"
        assert outcome == SiteCollectionOutcome(0, 0, 0, (), skipped)
        mg.use_property.assert_not_called()
        fetch.assert_not_called()

    @pytest.mark.parametrize("policy", ["on_all_failed", "on_partial_failure"])
    def test_invalid_policy_fails_before_collection(self, sites, policy):
        mg = MagicMock()
        fetch = MagicMock()

        with pytest.raises(ValueError, match=policy):
            collect_site_frames(mg, sites, fetch_fn=fetch, **{policy: "ignore"})

        mg.use_property.assert_not_called()
        fetch.assert_not_called()

    def test_keyboard_interrupt_propagates(self, sites, capsys):
        fetch = MagicMock(side_effect=KeyboardInterrupt)

        with pytest.raises(KeyboardInterrupt):
            collect_site_frames(MagicMock(), sites, fetch_fn=fetch)

        assert capsys.readouterr().out == ""


class TestRunReportDataOrEmpty:
    def test_runs_report_and_returns_expected_columns(self):
        mg = MagicMock()
        mg.report.data = pd.DataFrame({"month": ["202601"], "users": [10]})

        out = run_report_data_or_empty(
            mg,
            dimensions=["month"],
            metrics=[("activeUsers", "users")],
            expected_cols=["month", "users", "cv"],
            filter_d="x==1",
        )

        mg.report.run.assert_called_once_with(
            d=["month"],
            m=[("activeUsers", "users")],
            filter_d="x==1",
            show=False,
        )
        assert out.columns.tolist() == ["month", "users", "cv"]
        assert out.loc[0, "month"] == "202601"
        assert out.loc[0, "users"] == 10


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
class TestFetchNamedClinicReportDataOrEmpty:
    def test_warns_that_it_is_deprecated(self):
        with pytest.warns(DeprecationWarning, match="project-specific"):
            fetch_named_clinic_report_data_or_empty(
                MagicMock(), pd.DataFrame(), clinic_name="x", dimensions=[], metrics=[], expected_cols=["a"]
            )

    def test_returns_empty_when_clinic_missing(self):
        mg = MagicMock()
        sites = pd.DataFrame([{"clinic": "A", "ga4_property_id": "111"}])
        out = fetch_named_clinic_report_data_or_empty(
            mg,
            sites,
            clinic_name="example-source",
            dimensions=["month"],
            metrics=[("activeUsers", "users")],
            expected_cols=["month", "users"],
        )
        assert out.empty
        assert out.columns.tolist() == ["month", "users"]
        mg.report.run.assert_not_called()

    def test_returns_empty_when_property_missing(self):
        mg = MagicMock()
        sites = pd.DataFrame([{"clinic": "example-source", "ga4_property_id": ""}])
        out = fetch_named_clinic_report_data_or_empty(
            mg,
            sites,
            clinic_name="example-source",
            dimensions=["month"],
            metrics=[("activeUsers", "users")],
            expected_cols=["month", "users"],
        )
        assert out.empty
        assert out.columns.tolist() == ["month", "users"]
        mg.report.run.assert_not_called()

    def test_runs_report_and_sets_dates(self):
        mg = MagicMock()
        mg.report.data = pd.DataFrame({"month": ["202601"], "users": [10]})
        sites = pd.DataFrame([{"clinic": "example-source", "ga4_property_id": "999"}])
        out = fetch_named_clinic_report_data_or_empty(
            mg,
            sites,
            clinic_name="example-source",
            dimensions=["month"],
            metrics=[("activeUsers", "users")],
            expected_cols=["month", "users"],
            filter_d="x==1",
            set_dates=("2026-01-01", "2026-01-31"),
            warn_label="_test",
        )
        assert out.loc[0, "month"] == "202601"
        assert out.loc[0, "users"] == 10
        mg.use_property.assert_called_once_with("999", refresh_metadata=False)
        mg.report.set.dates.assert_called_once_with("2026-01-01", "2026-01-31")
        mg.report.run.assert_called_once_with(
            d=["month"],
            m=[("activeUsers", "users")],
            filter_d="x==1",
            show=False,
        )

    def test_returns_empty_when_run_fails(self):
        mg = MagicMock()
        mg.report.run.side_effect = RuntimeError("boom")
        sites = pd.DataFrame([{"clinic": "example-source", "ga4_property_id": "999"}])
        out = fetch_named_clinic_report_data_or_empty(
            mg,
            sites,
            clinic_name="example-source",
            dimensions=["month"],
            metrics=[("activeUsers", "users")],
            expected_cols=["month", "users"],
            warn_label="_test",
        )
        assert out.empty
        assert out.columns.tolist() == ["month", "users"]


class TestRunReportMerge:
    def test_merges_multiple_reports(self):
        mg = MagicMock()
        mg.report.run.side_effect = [None, None]
        mg.report.data = pd.DataFrame({"month": ["202601"], "channel": ["Organic"], "users": [10]})

        reports = [
            {
                "dimensions": ["month", "channel"],
                "metrics": [("activeUsers", "users")],
                "expected_cols": ["month", "channel", "users"],
            },
            {
                "dimensions": ["month", "channel"],
                "metrics": [("totalPurchasers", "cv")],
                "expected_cols": ["month", "channel", "cv"],
            },
        ]

        # emulate changing mg.report.data after each run
        def _set_data(*_args, **_kwargs):
            if mg.report.run.call_count == 1:
                mg.report.data = pd.DataFrame({"month": ["202601"], "channel": ["Organic"], "users": [10]})
            else:
                mg.report.data = pd.DataFrame({"month": ["202601"], "channel": ["Organic"], "cv": [2]})

        mg.report.run.side_effect = _set_data

        out = run_report_merge(mg, reports=reports, on=["month", "channel"], how="left")
        assert out.columns.tolist() == ["month", "channel", "users", "cv"]
        assert out.loc[0, "users"] == 10
        assert out.loc[0, "cv"] == 2
        assert mg.report.run.call_count == 2

    def test_fillna_value(self):
        mg = MagicMock()
        mg.report.data = pd.DataFrame({"month": ["202601"], "channel": ["Organic"], "users": [10]})

        def _set_data(*_args, **_kwargs):
            if mg.report.run.call_count == 1:
                mg.report.data = pd.DataFrame({"month": ["202601"], "channel": ["Organic"], "users": [10]})
            else:
                mg.report.data = pd.DataFrame(columns=["month", "channel", "cv"])

        mg.report.run.side_effect = _set_data

        out = run_report_merge(
            mg,
            reports=[
                {
                    "dimensions": ["month", "channel"],
                    "metrics": [("activeUsers", "users")],
                    "expected_cols": ["month", "channel", "users"],
                },
                {
                    "dimensions": ["month", "channel"],
                    "metrics": [("totalPurchasers", "cv")],
                    "expected_cols": ["month", "channel", "cv"],
                },
            ],
            on=["month", "channel"],
            how="left",
            fillna_value=0,
        )
        assert out.loc[0, "cv"] == 0


class TestBuildFilter:
    def test_joins_non_empty_parts(self):
        out = build_filter("hostName=~corp", "", None, "eventName==page_view")
        assert out == "hostName=~corp;eventName==page_view"

    def test_returns_none_when_empty(self):
        assert build_filter("", None, "   ") is None


class TestToDatetimeCol:
    def test_converts_date_column(self):
        df = pd.DataFrame({"date": ["2026-02-04", "2026-02-05"], "uu": [10, 20]})
        result = to_datetime_col(df)
        assert pd.api.types.is_datetime64_any_dtype(result["date"])
        assert not pd.api.types.is_datetime64_any_dtype(df["date"])

    def test_no_date_column(self):
        df = pd.DataFrame({"page": ["/a"], "uu": [10]})
        result = to_datetime_col(df)
        assert "page" in result.columns


class TestToNumericCols:
    def test_fillna_and_int(self):
        df = pd.DataFrame({"a": [1.0, None, 3.0], "b": ["x", "y", "z"]})
        result = to_numeric_cols(df, ["a"], fillna=0, as_int=True)
        assert result["a"].tolist() == [1, 0, 3]
        assert result["a"].dtype == int

    def test_float_conversion(self):
        df = pd.DataFrame({"x": ["1.2", "3.4"]})
        result = to_numeric_cols(df, ["x"])
        assert pd.api.types.is_float_dtype(result["x"])
