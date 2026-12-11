"""Validation for input/params.json."""
from __future__ import annotations

from typing import Any

from megaton_lib.date_template import resolve_date, resolve_dates_in_params

SCHEMA_VERSION = "1.0"
MAX_LIMIT = 100000
DEFAULT_LIMIT = 1000
ALLOWED_SOURCES = {"ga4", "gsc", "aa", "bigquery"}
ALLOWED_SAVE_TARGETS = {"csv", "sheets", "bigquery"}
ALLOWED_SAVE_MODES = {"overwrite", "append", "upsert"}
ALLOWED_COLUMN_TYPES = {"date", "int", "float", "currency", "percent", "text"}


def _err(code: str, message: str, path: str, hint: str) -> dict[str, str]:
    return {
        "error_code": code,
        "message": message,
        "path": path,
        "hint": hint,
    }


def _is_valid_date(value: Any) -> bool:
    """Accept YYYY-MM-DD absolute dates and supported template expressions."""
    if not isinstance(value, str):
        return False
    try:
        resolve_date(value)  # validate resolvability including templates
        return True
    except ValueError:
        return False


def validate_params(data: Any) -> tuple[dict[str, Any] | None, list[dict[str, str]]]:
    """Validate query params and return normalized output."""
    errors: list[dict[str, str]] = []
    if not isinstance(data, dict):
        return None, [_err("INVALID_TYPE", "Root must be a JSON object", "$", "Use an object like {\"schema_version\": \"1.0\", ...}")]

    normalized = dict(data)

    source = normalized.get("source")
    if isinstance(source, str):
        normalized["source"] = source.lower()

    schema_version = normalized.get("schema_version")
    if schema_version != SCHEMA_VERSION:
        errors.append(
            _err(
                "INVALID_SCHEMA_VERSION",
                f"schema_version must be '{SCHEMA_VERSION}'",
                "$.schema_version",
                f"Set schema_version to '{SCHEMA_VERSION}'.",
            )
        )

    source = normalized.get("source")
    if source not in ALLOWED_SOURCES:
        errors.append(
            _err(
                "INVALID_SOURCE",
                "source must be one of: ga4, gsc, aa, bigquery",
                "$.source",
                "Set source to one valid value.",
            )
        )
        return None, errors

    common_required = {"schema_version", "source"}
    source_required = {
        "ga4": {"property_id", "date_range", "dimensions", "metrics"},
        "gsc": {"site_url", "date_range", "dimensions"},
        "aa": {"company_id", "rsid", "date_range", "dimension", "metrics"},
        "bigquery": {"project_id", "sql"},
    }
    source_optional = {
        "ga4": {"filter_d", "limit", "allow_incomplete", "pipeline", "save", "column_types"},
        "gsc": {"scope", "type", "data_state", "aggregation_type", "filter", "limit", "allow_incomplete", "page_to_path", "pipeline", "save", "column_types"},
        "aa": {
            "site",
            "segment",
            "segment_definition",
            "breakdown",
            "limit",
            "org_id",
            "pipeline",
            "save",
            "column_types",
        },
        "bigquery": {"pipeline", "save", "column_types"},
    }

    required_keys = common_required | source_required[source]
    allowed_keys = required_keys | source_optional[source]

    for key in sorted(required_keys):
        if key not in normalized:
            errors.append(
                _err(
                    "MISSING_REQUIRED",
                    f"Missing required field: {key}",
                    "$",
                    f"Add '{key}' to params.json.",
                )
            )

    extra_keys = sorted(set(normalized.keys()) - allowed_keys)
    for key in extra_keys:
        errors.append(
            _err(
                "UNKNOWN_FIELD",
                f"Unknown field: {key}",
                f"$.{key}",
                "Remove unsupported fields for the selected source.",
            )
        )

    if "date_range" in normalized:
        date_range = normalized["date_range"]
        if not isinstance(date_range, dict):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "date_range must be an object",
                    "$.date_range",
                    "Use {\"start\":\"YYYY-MM-DD\",\"end\":\"YYYY-MM-DD\"}.",
                )
            )
        else:
            date_extra = sorted(set(date_range.keys()) - {"start", "end"})
            for key in date_extra:
                errors.append(
                    _err(
                        "UNKNOWN_FIELD",
                        f"Unknown date_range field: {key}",
                        f"$.date_range.{key}",
                        "Only start/end are allowed.",
                    )
                )
            if not _is_valid_date(date_range.get("start")):
                errors.append(
                    _err(
                        "INVALID_DATE",
                        "start must be YYYY-MM-DD or a date template",
                        "$.date_range.start",
                        "Use YYYY-MM-DD, today, today-7d, prev-month-start, etc.",
                    )
                )
            if not _is_valid_date(date_range.get("end")):
                errors.append(
                    _err(
                        "INVALID_DATE",
                        "end must be YYYY-MM-DD or a date template",
                        "$.date_range.end",
                        "Use YYYY-MM-DD, today, today-3d, prev-month-end, etc.",
                    )
                )

    if "dimensions" in normalized:
        dims = normalized["dimensions"]
        if not isinstance(dims, list) or not all(isinstance(v, str) and v for v in dims):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "dimensions must be a string array",
                    "$.dimensions",
                    "Example: [\"date\"]",
                )
            )

    if source == "gsc" and any(k in normalized for k in ("scope", "type", "data_state", "aggregation_type")):
        try:
            from megaton.gsc_contract import validate_gsc_options
            from megaton_lib.query_normalization import parse_gsc_filter
            start = resolve_date(normalized["date_range"]["start"])
            validate_gsc_options(scope=normalized.get("scope", "overall"), type=normalized.get("type", "web"),
                dimensions=normalized.get("dimensions", []), filters=parse_gsc_filter(normalized.get("filter", "")),
                start_date=start, data_state=normalized.get("data_state", "final"),
                aggregation_type=normalized.get("aggregation_type", "auto"))
        except (ValueError, TypeError, KeyError, ImportError) as exc:
            errors.append(_err("INVALID_GSC_OPTIONS", str(exc), "$.scope", "Use supported GSC scope/type/dimensions"))

    if source in {"ga4", "aa"} and "metrics" in normalized:
        metrics = normalized["metrics"]
        if not isinstance(metrics, list) or not all(isinstance(v, str) and v for v in metrics):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "metrics must be a string array",
                    "$.metrics",
                    "Example: [\"sessions\"]",
                )
            )

    for key in (
        "property_id",
        "site_url",
        "company_id",
        "rsid",
        "dimension",
        "project_id",
        "sql",
        "filter_d",
        "filter",
        "org_id",
    ):
        if key in normalized and not isinstance(normalized[key], str):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    f"{key} must be a string",
                    f"$.{key}",
                    f"Set {key} to a string value.",
                )
            )

    if "segment" in normalized:
        seg = normalized["segment"]
        seg_ok = isinstance(seg, str) or (
            isinstance(seg, list) and all(isinstance(v, str) and v.strip() for v in seg)
        )
        if not seg_ok:
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "segment must be a string or string array",
                    "$.segment",
                    "Use \"segment_id\" or [\"segment_id1\", \"segment_id2\"].",
                )
            )

    if "allow_incomplete" in normalized and type(normalized["allow_incomplete"]) is not bool:
        errors.append(_err("INVALID_TYPE", "allow_incomplete must be a boolean", "$.allow_incomplete", "Use true or false."))
    if "page_to_path" in normalized and not isinstance(normalized["page_to_path"], bool):
        errors.append(
            _err(
                "INVALID_TYPE",
                "page_to_path must be a boolean",
                "$.page_to_path",
                "Use true or false.",
            )
        )

    for key in ("segment_definition", "breakdown"):
        if key in normalized:
            value = normalized[key]
            value_ok = isinstance(value, dict) or (
                isinstance(value, list) and all(isinstance(v, dict) for v in value)
            )
            if not value_ok:
                errors.append(
                    _err(
                        "INVALID_TYPE",
                        f"{key} must be an object or object array",
                        f"$.{key}",
                        f"Use an Adobe API JSON object or [{'{'}...{'}'}].",
                    )
                )

    if "column_types" in normalized:
        ct = normalized["column_types"]
        if not isinstance(ct, dict):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "column_types must be an object",
                    "$.column_types",
                    "Use {\"column_name\": \"date|int|float|currency|percent|text\"}.",
                )
            )
        else:
            normalized_ct: dict[str, str] = {}
            for key, value in ct.items():
                if not isinstance(key, str) or not key.strip():
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            "column_types keys must be non-empty strings",
                            "$.column_types",
                            "Set column names as object keys.",
                        )
                    )
                    continue
                if not isinstance(value, str):
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            "column_types values must be strings",
                            f"$.column_types.{key}",
                            "Use one of: date, int, float, currency, percent, text.",
                        )
                    )
                    continue
                normalized_type = value.strip().lower()
                if normalized_type not in ALLOWED_COLUMN_TYPES:
                    errors.append(
                        _err(
                            "INVALID_VALUE",
                            f"Unsupported column type: {value}",
                            f"$.column_types.{key}",
                            "Use one of: date, int, float, currency, percent, text.",
                        )
                    )
                    continue
                normalized_ct[key.strip()] = normalized_type
            normalized["column_types"] = normalized_ct

    if source in {"ga4", "gsc", "aa"}:
        if "limit" not in normalized:
            normalized["limit"] = DEFAULT_LIMIT
        limit = normalized.get("limit")
        if not isinstance(limit, int):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "limit must be an integer",
                    "$.limit",
                    f"Use 1-{MAX_LIMIT}.",
                )
            )
        elif limit < 1 or limit > MAX_LIMIT:
            errors.append(
                _err(
                    "OUT_OF_RANGE",
                    f"limit must be between 1 and {MAX_LIMIT}",
                    "$.limit",
                    f"Use 1-{MAX_LIMIT}.",
                )
            )

    if "pipeline" in normalized:
        pl = normalized["pipeline"]
        if not isinstance(pl, dict):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "pipeline must be an object",
                    "$.pipeline",
                    'Use {"transform": "...", "where": "...", ...}.',
                )
            )
        else:
            allowed_pl_keys = {"transform", "where", "sort", "columns", "group_by", "aggregate", "head"}
            for key in sorted(set(pl.keys()) - allowed_pl_keys):
                errors.append(
                    _err(
                        "UNKNOWN_FIELD",
                        f"Unknown pipeline field: {key}",
                        f"$.pipeline.{key}",
                        f"Allowed: {', '.join(sorted(allowed_pl_keys))}.",
                    )
                )
            if ("group_by" in pl) != ("aggregate" in pl):
                errors.append(
                    _err(
                        "INVALID_PIPELINE",
                        "group_by and aggregate must be specified together",
                        "$.pipeline",
                        "Specify both group_by and aggregate, or neither.",
                    )
                )
            for str_key in ("transform", "where", "sort", "columns", "group_by", "aggregate"):
                if str_key in pl and not isinstance(pl[str_key], str):
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            f"pipeline.{str_key} must be a string",
                            f"$.pipeline.{str_key}",
                            f"Set pipeline.{str_key} to a string value.",
                        )
                    )
            if "head" in pl:
                head = pl["head"]
                if isinstance(head, bool) or not isinstance(head, int):
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            "pipeline.head must be an integer",
                            "$.pipeline.head",
                            "Set pipeline.head to a positive integer.",
                        )
                    )
                elif head < 1:
                    errors.append(
                        _err(
                            "OUT_OF_RANGE",
                            "pipeline.head must be 1 or greater",
                            "$.pipeline.head",
                            "Set pipeline.head to a positive integer.",
                        )
                    )

    if "save" in normalized:
        sv = normalized["save"]
        if not isinstance(sv, dict):
            errors.append(
                _err(
                    "INVALID_TYPE",
                    "save must be an object",
                    "$.save",
                    'Use {"to": "csv", "path": "output/report.csv"}.',
                )
            )
        else:
            allowed_sv_keys = {"to", "mode", "path", "sheet_url", "sheet_name", "project_id", "dataset", "table", "keys"}
            for key in sorted(set(sv.keys()) - allowed_sv_keys):
                errors.append(
                    _err(
                        "UNKNOWN_FIELD",
                        f"Unknown save field: {key}",
                        f"$.save.{key}",
                        f"Allowed: {', '.join(sorted(allowed_sv_keys))}.",
                    )
                )
            save_to = sv.get("to")
            if save_to not in ALLOWED_SAVE_TARGETS:
                errors.append(
                    _err(
                        "INVALID_SAVE_TARGET",
                        f"save.to must be one of: {', '.join(sorted(ALLOWED_SAVE_TARGETS))}",
                        "$.save.to",
                        "Use csv, sheets, or bigquery.",
                    )
                )
            mode = sv.get("mode", "overwrite")
            if mode not in ALLOWED_SAVE_MODES:
                errors.append(
                    _err(
                        "INVALID_SAVE_MODE",
                        f"save.mode must be one of: {', '.join(sorted(ALLOWED_SAVE_MODES))}",
                        "$.save.mode",
                        "Use overwrite, append, or upsert.",
                    )
                )
            if save_to == "csv":
                if "path" not in sv:
                    errors.append(
                        _err(
                            "MISSING_REQUIRED",
                            "save.path is required for CSV",
                            "$.save.path",
                            "Example: output/report.csv",
                        )
                    )
                if mode == "upsert":
                    errors.append(
                        _err(
                            "INVALID_SAVE_MODE",
                            "CSV does not support upsert",
                            "$.save.mode",
                            "Use overwrite or append.",
                        )
                    )
            elif save_to == "sheets":
                if "sheet_url" not in sv:
                    errors.append(
                        _err(
                            "MISSING_REQUIRED",
                            "save.sheet_url is required for Sheets",
                            "$.save.sheet_url",
                            "Set the Google Sheets URL.",
                        )
                    )
                if mode == "upsert" and not sv.get("keys"):
                    errors.append(
                        _err(
                            "MISSING_REQUIRED",
                            "save.keys is required for upsert",
                            "$.save.keys",
                            'Example: ["date", "page"]',
                        )
                    )
            elif save_to == "bigquery":
                for req_key in ("project_id", "dataset", "table"):
                    if req_key not in sv:
                        errors.append(
                            _err(
                                "MISSING_REQUIRED",
                                f"save.{req_key} is required for BigQuery",
                                f"$.save.{req_key}",
                                f"Set save.{req_key}.",
                            )
                        )
                if mode == "upsert":
                    errors.append(
                        _err(
                            "INVALID_SAVE_MODE",
                            "BigQuery upsert is not yet supported",
                            "$.save.mode",
                            "Use overwrite or append.",
                        )
                    )
            for str_key in ("to", "mode", "path", "sheet_url", "sheet_name", "project_id", "dataset", "table"):
                if str_key in sv and not isinstance(sv[str_key], str):
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            f"save.{str_key} must be a string",
                            f"$.save.{str_key}",
                            f"Set save.{str_key} to a string value.",
                        )
                    )
            if "keys" in sv:
                keys = sv["keys"]
                if not isinstance(keys, list) or not all(isinstance(k, str) and k for k in keys):
                    errors.append(
                        _err(
                            "INVALID_TYPE",
                            "save.keys must be a non-empty string array",
                            "$.save.keys",
                            'Example: ["date", "page"]',
                        )
                    )

    if errors:
        return None, errors

    # Resolve template dates to concrete dates.
    normalized = resolve_dates_in_params(normalized)

    return normalized, []
