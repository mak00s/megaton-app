from types import SimpleNamespace
from unittest.mock import Mock

import gspread
from gspread.utils import a1_to_rowcol
import pandas as pd
import pytest

from megaton_lib import page_ledger as pl
from megaton_lib.report_validation import ExecutionTracker


def ledger(*rows):
    defaults = dict.fromkeys(pl.LEDGER_COLUMNS, "")
    return pd.DataFrame([defaults | row for row in rows], columns=pl.LEDGER_COLUMNS)


class FakeSheet:
    def __init__(self, data):
        self.data = data
        self.writes = []
        self.row_count = 100
        self.col_count = 20

    def get_all_values(self):
        width = max(map(len, self.data), default=0)
        return [row + [""] * (width - len(row)) for row in self.data]

    def batch_update(self, data, *, value_input_option):
        for block in data:
            row, col = a1_to_rowcol(block["range"])
            for r, values in enumerate(block["values"], row):
                while len(self.data) < r:
                    self.data.append([])
                target = self.data[r - 1]
                for c, value in enumerate(values, col):
                    self.writes.append((r, c, value, value_input_option))
                    target.extend([""] * (c - len(target)))
                    target[c - 1] = value


def fake_mg(data):
    sheet = FakeSheet(data)
    book = SimpleNamespace(
        worksheet=Mock(return_value=sheet), add_worksheet=Mock(return_value=sheet)
    )
    return SimpleNamespace(
        open=SimpleNamespace(sheet=Mock(return_value=True)),
        gs=SimpleNamespace(workbook=book),
        sheet=sheet,
    )


def matrix(rows):
    return [list(rows), *rows.values.tolist()]


def test_normalize():
    raw = ledger({"page": " z ", "order": 2}, {}, {"page": "a", "status": " OLD "})
    raw = raw.rename(columns={"page": " page "})
    raw["other"] = [None, "", " value "]
    raw["tag"] = ["1", None, "3"]
    result = pl.normalize_page_ledger(raw, extra_columns=["tag"])
    assert list(result) == [*pl.LEDGER_COLUMNS, "other", "tag"]
    assert result.page.tolist() == [" z ", "a"]
    assert result.other.tolist() == ["", " value "]
    assert result.order.tolist() == ["2", ""]
    assert result.tag.tolist() == ["1", "3"]
    assert result.status.tolist() == ["", " OLD "]


def test_required_columns():
    with pytest.raises(pl.PageLedgerError, match="title.*notes.*tag"):
        pl.normalize_page_ledger(
            ledger().drop(columns=["title", "notes"]), extra_columns=["tag"]
        )


def test_duplicate_keys_counted_once_each():
    rows = ledger(*[{"page": page} for page in ("a", " a", "a", "b", "b")])
    with pytest.raises(pl.PageLedgerError, match="keys: 2"):
        pl.normalize_page_ledger(rows)


@pytest.mark.parametrize(
    "column,value", [("status", "show"), ("order", "late"), ("order", "inf")]
)
def test_invalid_sheet_value(column, value):
    with pytest.raises(pl.PageLedgerError, match=f"{column}.*row 3.*{value}"):
        pl.normalize_page_ledger(ledger({}, {"page": "a", column: value}))


def test_read_and_propagate_failure():
    mg = fake_mg(matrix(ledger({"page": " x "})))
    assert pl.read_page_ledger(mg, sheet_url="url").page.tolist() == [" x "]
    mg.sheet.get_all_values = Mock(side_effect=RuntimeError("read failed"))
    with pytest.raises(RuntimeError, match="read failed"):
        pl.read_page_ledger(mg, sheet_url="url")


def test_read_header_only_and_blank():
    mg = fake_mg([[*pl.LEDGER_COLUMNS, "tag"]])
    result = pl.read_page_ledger(mg, sheet_url="url", extra_columns=["tag"])
    assert result.empty and list(result) == [*pl.LEDGER_COLUMNS, "tag"]
    mg.sheet.data = []
    with pytest.raises(pl.PageLedgerError, match="Missing columns"):
        pl.read_page_ledger(mg, sheet_url="url")


def test_append_only_new_keys():
    current = ledger({"page": "z", "title": "human", "order": "4"}, {"page": "a"})
    current["tag"] = ""
    found = pd.DataFrame(
        [
            {"page": "z", "title": "overwrite"},
            {
                "page": "z",
                "lang": "EN",
                "title": "first",
                "tag": "ok",
                **dict.fromkeys(pl.HUMAN_COLUMNS, "ignored"),
            },
            {"page": "z", "lang": "EN", "title": "second"},
            {"page": "b"},
            {"page": " "},
        ]
    )
    result, added = pl.add_new_pages(current, found)
    pd.testing.assert_frame_equal(result.iloc[:2], current)
    assert result.page.tolist() == ["z", "a", "z", "b"]
    assert added.title.tolist() == ["first", ""]
    assert added.tag.tolist() == ["ok", ""]
    assert (added[list(pl.HUMAN_COLUMNS)] == "").all().all()
    assert pl.add_new_pages(result, found)[1].empty
    assert pl.add_new_pages(ledger(), pd.DataFrame({"page": ["a"]}))[
        1
    ].lang.tolist() == [""]


def test_fill_only_blank_metadata():
    current = ledger({"page": "a", "title": "manual"}, {"page": "a", "lang": "EN"})
    values = pd.DataFrame(
        [
            {"page": "a", "title": "other", "published": " 2025-01-01 ", "notes": "no"},
            {"page": "a", "lang": "EN", "title": "English", "description": " "},
            {"page": "b", "title": "unknown"},
        ]
    )
    result, changes = pl.fill_blank_cells(current, values)
    assert result.title.tolist() == ["manual", "English"]
    assert current.title.tolist() == ["manual", ""]
    assert result.notes.tolist() == ["", ""]
    assert list(changes) == ["page", "lang", "column", "value"]
    assert changes.values.tolist() == [
        ["a", "", "published", "2025-01-01"],
        ["a", "EN", "title", "English"],
    ]
    assert pl.fill_blank_cells(result, values)[1].empty
    assert pl.fill_blank_cells(current, values, columns=["title"])[
        1
    ].column.tolist() == ["title"]
    with pytest.raises(pl.PageLedgerError):
        pl.fill_blank_cells(current, values, columns=["notes"])


def test_report_order_collisions_and_unlisted():
    rows = ledger(
        {"page": "a"},
        {"page": "b", "order": "10"},
        {"page": "c", "order": "2", "title": "C"},
        {"page": "d", "order": "2"},
        {"page": "e", "status": " HiDe "},
        {"page": "f", "status": "OLD"},
    )
    data = pd.DataFrame(
        {"page": list("xaedcbfc"), "title": range(8), "unlisted": "source"}
    )
    result = pl.apply_page_ledger(data, rows)
    assert result.page.tolist() == list("ccdbax")
    assert result.title.tolist() == [4, 7, 3, 5, 1, 0]
    assert result.ledger_title.tolist() == ["C", "C", "", "", "", ""]
    assert result.ledger_unlisted.tolist() == [False] * 5 + [True]
    assert pl.apply_page_ledger(data, rows, unlisted="drop").page.tolist() == list(
        "ccdba"
    )
    with pytest.raises(pl.PageLedgerError, match="x"):
        pl.apply_page_ledger(data, rows, unlisted="error")
    assert pl.apply_page_ledger(data, ledger()).unlisted.all()


def test_language_join():
    rows = ledger(
        {"page": "p", "lang": "JP"}, {"page": "p", "lang": "EN", "group": "g"}
    )
    data = pd.DataFrame({"path": ["p"], "locale": ["EN"]})
    with pytest.raises(pl.PageLedgerError, match="lang_col"):
        pl.apply_page_ledger(data, rows, page_col="path")
    result = pl.apply_page_ledger(data, rows, page_col="path", lang_col="locale")
    assert result.group.tolist() == ["g"]


def test_view_projection_and_sort():
    rows = ledger(
        {"page": "a", "lang": "EN"},
        {"page": "b", "lang": "JP"},
        {"page": "c", "lang": "JP", "order": "2"},
        {"page": "d", "status": "old"},
        {"page": "e", "lang": "FR", "order": "1"},
    )
    view = pl.page_ledger_view(
        rows,
        columns=[("URL", "page"), ("", None), ("L", "lang")],
        lang_order=["JP", "EN"],
    )
    assert list(view) == ["URL", "", "L"]
    assert view.URL.tolist() == list("cbae")
    assert view[""].tolist() == [""] * 4
    assert pl.page_ledger_view(
        rows, columns={"P": "page"}, drop_status=()
    ).P.tolist() == list("ecabd")


def test_append_does_not_resend_human_values():
    rows = ledger(
        {
            "page": "a",
            "group": "001",
            "notes": "1,2",
            "title": "NaN",
            "description": "=1+1",
            "order": "10",
            "published": "2025/01/02",
        },
        {"page": " b ", "notes": "  memo  ", "order": "10.0"},
    )
    mg = fake_mg(matrix(rows))
    original = pl.read_page_ledger(mg, sheet_url="url")
    pd.testing.assert_frame_equal(rows, original)
    result, added = pl.add_new_pages(
        original, pd.DataFrame([{"page": "c", "title": "=1+1"}])
    )
    assert pl.save_page_ledger(mg, sheet_url="url", ledger=result, original=original)
    assert mg.sheet.writes == [
        (4, j, value, "RAW") for j, value in enumerate(added.iloc[0], 1)
    ]
    assert mg.sheet.data[:3] == matrix(rows)
    assert mg.sheet.data[3][2] == "=1+1"


def test_fill_extra_preserves_order_and_gaps():
    rows = ledger({"page": "a"}, {}, {"page": " b "}).assign(first="", second="")
    mg = fake_mg(matrix(rows))
    original = pl.read_page_ledger(mg, sheet_url="url", extra_columns=["second"])
    assert list(original) == list(rows)
    assert original.attrs["sheet_rows"] == (2, 4)
    result, _ = pl.fill_blank_cells(
        original, pd.DataFrame([{"page": "b", "second": "=text"}]), columns=["second"]
    )
    assert list(result) == list(rows)
    assert pl.save_page_ledger(mg, sheet_url="url", ledger=result, original=original)
    assert mg.sheet.writes == [(4, 11, "=text", "RAW")]
    original = pl.read_page_ledger(mg, sheet_url="url")
    result, _ = pl.fill_blank_cells(
        original, pd.DataFrame([{"page": "b", "second": "other"}]), columns=["second"]
    )
    mg.sheet.writes.clear()
    assert not pl.save_page_ledger(
        mg, sheet_url="url", ledger=result, original=original
    )
    assert not mg.sheet.writes


@pytest.mark.parametrize(
    "change,reason",
    [
        (lambda d: d.assign(notes="x"), "notes"),
        (lambda d: d.iloc[:1], "deleted"),
        (lambda d: d.iloc[::-1], "page"),
        (lambda d: d.assign(title="new"), "title"),
        (lambda d: d.assign(extra=""), "Columns"),
        (lambda d: d.drop(columns="tag"), "Columns"),
        (lambda d: d.iloc[:, ::-1], "Columns"),
        (
            lambda d: pd.concat(
                [d, ledger({"page": "c", "status": "old"}).assign(tag="")]
            ),
            "status",
        ),
    ],
)
def test_reject_changes_before_writing(change, reason):
    original = ledger({"page": "a"}, {"page": "b", "title": "old"}).assign(tag="")
    mg = fake_mg(matrix(original))
    with pytest.raises(pl.PageLedgerError, match=reason):
        pl.save_page_ledger(
            mg, sheet_url="url", ledger=change(original), original=original
        )
    mg.open.sheet.assert_not_called()
    assert not mg.sheet.writes


@pytest.mark.parametrize("edit", ["cell", "append", "move"])
def test_preflight_blocks_concurrent_change(edit):
    mg = fake_mg(matrix(ledger({"page": "a"}, {}, {"page": "b"})))
    original = pl.read_page_ledger(mg, sheet_url="url")
    result, _ = pl.add_new_pages(original, pd.DataFrame({"page": ["c"]}))
    result.loc[1, "title"] = "fill"
    data = mg.sheet.data
    if edit == "cell":
        data[3][2] = "manual"
    elif edit == "append":
        data.append(["other"])
    else:
        data[2], data[3] = data[3], data[2]
    with pytest.raises(pl.PageLedgerError, match="changed"):
        pl.save_page_ledger(mg, sheet_url="url", ledger=result, original=original)
    assert not mg.sheet.writes


def test_create_empty_then_refuse_existing():
    mg = fake_mg([[""]])
    assert pl.create_page_ledger(mg, sheet_url="url", ledger=ledger())
    assert mg.sheet.data == [list(pl.LEDGER_COLUMNS)]
    mg.sheet.writes.clear()
    with pytest.raises(pl.PageLedgerError, match="nonempty"):
        pl.create_page_ledger(mg, sheet_url="url", ledger=ledger({"page": "a"}))
    assert not mg.sheet.writes


def test_append_to_header_only_and_expand_grid():
    mg = fake_mg(matrix(ledger()))
    mg.sheet.row_count = 1
    mg.sheet.add_rows = Mock()
    original = pl.read_page_ledger(mg, sheet_url="url")
    result, _ = pl.add_new_pages(original, pd.DataFrame({"page": ["a"]}))
    assert pl.save_page_ledger(mg, sheet_url="url", ledger=result, original=original)
    mg.sheet.add_rows.assert_called_once_with(1)
    assert mg.sheet.writes[0] == (2, 1, "a", "RAW")


def test_preserve_spaces_and_match_trimmed_keys():
    rows = ledger({"page": " a ", "lang": " EN ", "title": " ", "order": " 10 "})
    values = pd.DataFrame(
        [{"page": "a", "lang": "EN", "title": "new", "description": "fill"}]
    )
    result, added = pl.add_new_pages(rows, values)
    assert added.empty
    result, _ = pl.fill_blank_cells(result, values)
    assert result.title.tolist() == [" "]
    assert result.description.tolist() == ["fill"]
    assert result.order.tolist() == [" 10 "]
    assert not pl.apply_page_ledger(values, result, lang_col="lang").unlisted.any()


def test_create_missing():
    mg = fake_mg([])
    mg.gs.workbook.worksheet.side_effect = [
        gspread.WorksheetNotFound("pages"),
        mg.sheet,
    ]
    rows = ledger({"page": "a", "title": "=1+1", "group": "001"})
    assert pl.create_page_ledger(mg, sheet_url="url", ledger=rows)
    mg.gs.workbook.add_worksheet.assert_called_once()
    assert mg.sheet.data == matrix(rows)
    assert {w[3] for w in mg.sheet.writes} == {"RAW"}


def test_tracker():
    mg = fake_mg(matrix(ledger({"page": "a"}, {}, {"page": "b"})))
    original = pl.read_page_ledger(mg, sheet_url="url")
    rows, _ = pl.add_new_pages(original, pd.DataFrame({"page": ["c"]}))
    rows.loc[1, "title"] = "=1+1"
    tracker = ExecutionTracker(write_enabled=False)
    assert not tracker.save_page_ledger(
        mg, gs_url="url", ledger=rows, original=original
    )
    assert not mg.sheet.writes
    tracker.write_enabled = True
    assert tracker.save_page_ledger(mg, gs_url="url", ledger=rows, original=original)
    assert mg.sheet.writes[0] == (4, 3, "=1+1", "RAW")
    assert mg.sheet.writes[1] == (5, 1, "c", "RAW")
    assert not tracker.save_page_ledger(mg, gs_url="url", ledger=rows, original=rows)
    entries = tracker.run_summary["entries"]
    assert [e["mode"] for e in entries] == ["skipped_write", "page_ledger"]
    assert entries[-1]["note"] == "appended_rows=1 filled_cells=1"
    assert tracker.frame_cache["url", "pages"].page.tolist() == ["a", "b", "c"]


def test_row_with_values_but_no_page_is_rejected():
    rows = ledger({"page": "a"}, {"page": "", "notes": "typed by a person"})
    with pytest.raises(pl.PageLedgerError, match="no page: 3"):
        pl.normalize_page_ledger(rows)
    blank = ledger({"page": "a"}, {"page": ""})
    assert pl.normalize_page_ledger(blank).page.tolist() == ["a"]


def test_fill_extra_column_but_never_keys_or_human_columns():
    current = ledger({"page": "a"}).assign(link_url="")
    values = pd.DataFrame([{"page": "a", "link_url": "https://example.com/x"}])
    result, changes = pl.fill_blank_cells(current, values, columns=["link_url"])
    assert result.link_url.tolist() == ["https://example.com/x"]
    assert changes.column.tolist() == ["link_url"]
    for column in ("page", "order", "status", "group"):
        with pytest.raises(pl.PageLedgerError):
            pl.fill_blank_cells(current, values, columns=[column])
    with pytest.raises(pl.PageLedgerError, match="Missing columns"):
        pl.fill_blank_cells(ledger({"page": "a"}), values, columns=["link_url"])


def test_order_accepts_thousands_separator_as_displayed():
    rows = ledger(
        {"page": "b", "order": "1,000"}, {"page": "a", "order": "20"}, {"page": "c"}
    )
    assert pl.normalize_page_ledger(rows).order.tolist() == ["1,000", "20", ""]
    view = pl.page_ledger_view(rows, columns={"Page": "page"})
    assert view.Page.tolist() == ["a", "b", "c"]
    with pytest.raises(pl.PageLedgerError, match="Invalid order"):
        pl.normalize_page_ledger(ledger({"page": "a", "order": "first"}))
