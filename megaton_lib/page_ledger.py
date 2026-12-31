"""Page metadata and human-maintained report ordering for value-only sheets."""

from collections.abc import Mapping
from math import isfinite

import pandas as pd

from .sheets import fetch_worksheet_values, get_or_create_worksheet

_KEYS = ["page", "lang"]
HUMAN_COLUMNS = ("group", "order", "status", "notes")
FILL_COLUMNS = ("title", "description", "published")
LEDGER_COLUMNS = (*_KEYS, *FILL_COLUMNS, *HUMAN_COLUMNS)
STATUS_VALUES = ("", "hide", "old")
_REPORT_COLUMNS = ("group", "order", "status", "title", "published")


class PageLedgerError(ValueError):
    """Invalid page ledger or ambiguous report match."""


def _text(value):
    return "" if pd.isna(value) else str(value).strip()


def _order_number(value):
    """Parse a displayed order. Blank sorts last. Thousands separators are allowed."""
    text = _text(value).replace(",", "")
    return float(text) if text else float("inf")


def _trimmed(df):
    return df.apply(lambda series: series.map(_text))


def _clean(df, required, *, reject_keyless=False):
    df = df.rename(columns=lambda name: str(name).strip())
    if df.columns.has_duplicates:
        raise PageLedgerError("Duplicate column names after trimming")
    missing = [name for name in required if name not in df]
    if missing:
        raise PageLedgerError(f"Missing columns: {', '.join(missing)}")
    df = df.apply(lambda series: series.map(lambda v: "" if pd.isna(v) else str(v)))
    keyless = df["page"].str.strip() == ""
    if reject_keyless:
        filled = _trimmed(df.loc[keyless]).ne("").any(axis=1)
        if filled.any():
            rows = ", ".join(str(i + 2) for i in filled[filled].index)
            raise PageLedgerError(f"Rows with values but no page: {rows}")
    return df.loc[~keyless].copy()


def normalize_page_ledger(df, *, extra_columns=()) -> pd.DataFrame:
    """Validate sheet rows before resetting their index for report ordering."""
    required = list(dict.fromkeys((*LEDGER_COLUMNS, *extra_columns)))
    rows = _clean(df, required, reject_keyless=True)
    keys = _trimmed(rows[_KEYS])
    duplicates = keys[keys.duplicated()].drop_duplicates()
    if len(duplicates):
        raise PageLedgerError(f"Duplicate (page, lang) keys: {len(duplicates)}")
    for index, row in rows.iterrows():
        if row.status.strip().lower() not in STATUS_VALUES:
            raise PageLedgerError(f"Invalid status at row {index + 2}: {row.status!r}")
        try:
            valid = not row.order.strip() or isfinite(_order_number(row.order))
        except ValueError:
            valid = False
        if not valid:
            raise PageLedgerError(f"Invalid order at row {index + 2}: {row.order!r}")
    return rows.reset_index(drop=True)


def _workbook(mg, sheet_url):
    if not mg.open.sheet(sheet_url):
        raise RuntimeError(f"Could not open sheet URL: {sheet_url}")
    return mg.gs.workbook


def _read_rows(book, sheet_name, extra_columns=()):
    # get_all_values defaults to FORMATTED_VALUE and does no numeric conversion.
    values = fetch_worksheet_values(book, sheet_name)
    if not values or not any(values[0]):
        raise PageLedgerError("Missing columns: empty page ledger header")
    raw = pd.DataFrame(values[1:], columns=values[0])
    rows = normalize_page_ledger(raw, extra_columns=extra_columns)
    # Keep physical positions on the snapshot only. Never infer them from the edited frame.
    positions = tuple(
        i for i, row in enumerate(values[1:], 2) if any(_text(v) for v in row)
    )
    rows.attrs["sheet_rows"] = positions
    rows.attrs["last_row"] = len(values)
    return rows


def read_page_ledger(
    mg, *, sheet_url, sheet_name="pages", extra_columns=()
) -> pd.DataFrame:
    """Read displayed strings and remember physical rows across blank gaps."""
    return _read_rows(_workbook(mg, sheet_url), sheet_name, extra_columns)


def _candidates(df):
    rows = _trimmed(_clean(df, ["page"]))
    if "lang" not in rows:
        rows["lang"] = ""
    return rows.drop_duplicates(_KEYS)


def add_new_pages(ledger, discovered) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Append first discoveries using the ledger's existing column schema."""
    current = normalize_page_ledger(ledger)
    candidates = _candidates(discovered).set_index(_KEYS)
    existing = pd.MultiIndex.from_frame(_trimmed(current[_KEYS]))
    new = candidates.loc[~candidates.index.isin(existing)]
    added = new.reset_index().reindex(columns=current.columns, fill_value="")
    added[list(HUMAN_COLUMNS)] = ""
    return pd.concat([current, added], ignore_index=True), added


def fill_blank_cells(
    ledger, values, *, columns=FILL_COLUMNS
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Fill missing metadata, returning one audit row per changed cell."""
    columns = tuple(columns)
    protected = sorted(set(columns) & {*_KEYS, *HUMAN_COLUMNS})
    if protected:
        raise PageLedgerError(f"Columns reports must not fill: {', '.join(protected)}")
    result = normalize_page_ledger(ledger, extra_columns=columns)
    lookup = _candidates(values).set_index(_KEYS).to_dict("index")
    changes = []
    for i, key in enumerate(_trimmed(result[_KEYS]).itertuples(index=False, name=None)):
        source = lookup.get(key, {})
        for column in columns:
            value = source.get(column, "")
            if value and not result.at[i, column]:
                result.at[i, column] = value
                changes.append((*key, column, value))
    return result, pd.DataFrame(changes, columns=[*_KEYS, "column", "value"])


def _ordered(ledger, lang_order=None):
    rank = {lang: i for i, lang in enumerate(lang_order or ())}

    def sort_key(i):
        lang = ledger.at[i, "lang"]
        order = ledger.at[i, "order"]
        return rank.get(lang, len(rank)), _order_number(order)

    return ledger.loc[sorted(ledger.index, key=sort_key)].reset_index(drop=True)


def _visible(rows, drop_status):
    excluded = {_text(status).lower() for status in drop_status}
    return rows.loc[~rows["status"].map(str.lower).isin(excluded)]


def apply_page_ledger(
    df,
    ledger,
    *,
    page_col="page",
    lang_col=None,
    drop_status=("hide", "old"),
    unlisted="last",
) -> pd.DataFrame:
    """Join report rows without multiplying observations or losing original fields."""
    if unlisted not in ("last", "drop", "error"):
        raise PageLedgerError(f"Invalid unlisted policy: {unlisted!r}")
    rows = _ordered(_trimmed(normalize_page_ledger(ledger)))
    keys = ["page"] if lang_col is None else _KEYS
    if rows.duplicated(keys).any():
        raise PageLedgerError("Multiple languages for a page; specify lang_col")
    report_keys = [page_col] if lang_col is None else [page_col, lang_col]
    lookup = {
        key: i for i, key in enumerate(rows[keys].itertuples(index=False, name=None))
    }
    visible = set(_visible(rows, drop_status).index)
    matches = []
    for pos, raw in enumerate(df[report_keys].itertuples(index=False, name=None)):
        key = tuple(map(_text, raw))
        rank = lookup.get(key, len(rows))
        if rank == len(rows):
            if unlisted == "error":
                raise PageLedgerError(f"Unlisted page: {key!r}")
            if unlisted == "drop":
                continue
        elif rank not in visible:
            continue
        matches.append((rank, pos))
    matches.sort()
    result = df.iloc[[pos for _, pos in matches]].reset_index(drop=True)
    metadata = rows.reindex([rank for rank, _ in matches], fill_value="")
    for name in (*_REPORT_COLUMNS, "unlisted"):
        target = name
        while target in result:
            target = "ledger_" + target
        if name == "unlisted":
            result[target] = metadata.index == len(rows)
        else:
            result[target] = metadata[name].to_numpy()
    return result


def page_ledger_view(
    ledger, *, columns, drop_status=("hide", "old"), lang_order=None
) -> pd.DataFrame:
    """Project a sorted ledger into positional report columns, including spacers."""
    rows = _ordered(
        _visible(_trimmed(normalize_page_ledger(ledger)), drop_status), lang_order
    )
    pairs = columns.items() if isinstance(columns, Mapping) else columns
    view = pd.DataFrame(index=rows.index)
    for name, source in pairs:
        if source is not None and source not in rows:
            raise PageLedgerError(f"Unknown ledger column: {source}")
        view.insert(
            len(view.columns),
            name,
            "" if source is None else rows[source],
            allow_duplicates=True,
        )
    return view


def _write_raw(ws, data, *, last_row, width):
    """Use absolute ranges so a gap cannot redirect a table-based append."""
    if last_row > ws.row_count:
        ws.add_rows(last_row - ws.row_count)
    if width > ws.col_count:
        ws.add_cols(width - ws.col_count)
    ws.batch_update(data, value_input_option="RAW")


def _layout(rows):
    return (
        rows.attrs.get("sheet_rows", tuple(range(2, len(rows) + 2))),
        rows.attrs.get("last_row", len(rows) + 1),
    )


def _save_changes(mg, *, sheet_url, sheet_name, ledger, original):
    from gspread.utils import rowcol_to_a1

    if original is None:
        raise PageLedgerError("A read snapshot is required as original")
    before = normalize_page_ledger(original)
    after = normalize_page_ledger(ledger)
    if not before.columns.equals(after.columns):
        raise PageLedgerError(
            f"Columns or order changed: {list(before)} -> {list(after)}"
        )
    if len(after) < len(before):
        raise PageLedgerError(f"Rows deleted: {len(before)} -> {len(after)}")

    positions, last = _layout(original)
    if len(positions) != len(before):
        raise PageLedgerError("Original row positions no longer match the snapshot")
    updates = []
    for i, row_number in enumerate(positions):
        for j, column in enumerate(before, 1):
            old, new = before.at[i, column], after.at[i, column]
            if old == new:
                continue
            if column in _KEYS or column in HUMAN_COLUMNS or old:
                raise PageLedgerError(
                    f"Forbidden change at row {row_number}, column {column}"
                )
            updates.append({"range": rowcol_to_a1(row_number, j), "values": [[new]]})

    filled = len(updates)
    added = after.iloc[len(before) :]
    if not added.empty:
        for column in HUMAN_COLUMNS:
            if added[column].ne("").any():
                raise PageLedgerError(f"New rows must leave {column} blank")
        updates.append({"range": f"A{last + 1}", "values": added.values.tolist()})
    if not updates:
        return 0, 0

    book = _workbook(mg, sheet_url)
    current = _read_rows(book, sheet_name)
    if _layout(current) != (positions, last) or not current.equals(before):
        raise PageLedgerError("Sheet changed since read; reload before saving")
    _write_raw(
        book.worksheet(sheet_name),
        updates,
        last_row=last + len(added),
        width=len(after.columns),
    )
    return len(added), filled


def save_page_ledger(mg, *, sheet_url, sheet_name="pages", ledger, original) -> bool:
    """Append new rows and fill empty cells after checking the read snapshot."""
    return any(
        _save_changes(
            mg,
            sheet_url=sheet_url,
            sheet_name=sheet_name,
            ledger=ledger,
            original=original,
        )
    )


def create_page_ledger(mg, *, sheet_url, sheet_name="pages", ledger) -> bool:
    """Initialize a missing or completely empty worksheet, including headers."""
    rows = normalize_page_ledger(ledger)
    book = _workbook(mg, sheet_url)
    ws = get_or_create_worksheet(
        book, sheet_name, rows=max(100, len(rows) + 1), cols=max(20, len(rows.columns))
    )
    if any(any(row) for row in fetch_worksheet_values(book, sheet_name)):
        raise PageLedgerError("Cannot create a ledger on a nonempty sheet")
    data = [{"range": "A1", "values": [list(rows.columns), *rows.values.tolist()]}]
    _write_raw(ws, data, last_row=len(rows) + 1, width=len(rows.columns))
    return True
