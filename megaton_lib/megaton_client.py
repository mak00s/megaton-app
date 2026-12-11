"""Shared megaton client used by both Streamlit and CLI.

Automatically discovers multiple service-account JSON files and routes to the
correct credential based on property_id / site_url.
"""
import logging
import os
import re
import importlib
from collections.abc import Mapping, Sequence
from pathlib import Path
from megaton import start
from megaton.query import run_query
import warnings
import pandas as pd
from typing import Optional, TypedDict, TypeAlias
from megaton_lib.audit.config import AdobeAnalyticsConfig
from megaton_lib.audit.providers.analytics.aa import AdobeAnalyticsClient
from megaton_lib.credentials import (
    list_adobe_oauth_paths,
    list_service_account_paths,
    load_adobe_oauth_credentials,
)

logger = logging.getLogger(__name__)

# GA4/GSC limit capability, independent of editable-install metadata.
QUERY_LIMIT_CONTRACT = "total_rows"


MAX_QUERY_LIMIT = 100000  # GA4/GSC row cap accepted by the core query contract.


def _incomplete_suggestion(completeness: dict) -> str:
    """Concrete next step for a rejected result, derived only from count evidence."""
    fetched, limit = completeness.get("fetched_rows"), completeness.get("row_limit")
    total = completeness.get("total_rows")
    if fetched is None:
        return ("No pagination evidence was returned; upgrade the core to a version with the "
                "raw_rows/v1 completeness contract (megaton>=2.5.0).")
    if isinstance(total, int) and total > fetched:
        if total > MAX_QUERY_LIMIT:
            return (f"Fetched {fetched} of {total} rows. The total exceeds the {MAX_QUERY_LIMIT} row "
                    "maximum; split the date range or narrow the filters.")
        return f"Fetched {fetched} of {total} rows; set limit to at least {total}."
    if isinstance(limit, int) and fetched >= limit:
        if limit >= MAX_QUERY_LIMIT:
            return (f"Fetched {fetched} rows, the {MAX_QUERY_LIMIT} row maximum; the source may have more. "
                    "Split the date range or narrow the filters.")
        return (f"Fetched {fetched} rows, exactly the limit {limit}; the source may have more. "
                f"Raise limit (for example to {min(limit * 10, MAX_QUERY_LIMIT)}) or split the request.")
    if completeness.get("discarded_rows"):
        return (f"{completeness['discarded_rows']} malformed source rows were discarded; inspect the "
                "request before relying on the result.")
    return "The source could not confirm a complete fetch; retry later or split the request."


class QueryIncompleteError(RuntimeError):
    """A capped or unverifiable API result must not be used as a full extract."""

    def __init__(self, completeness: dict):
        self.completeness = completeness
        self.suggestion = _incomplete_suggestion(completeness)
        super().__init__(
            "Query completeness is " + completeness["status"] + ". " + self.suggestion
            + " To accept a partial result deliberately, set allow_incomplete=True."
        )


def _validate_allow_incomplete(value: bool) -> None:
    if type(value) is not bool:
        raise TypeError("allow_incomplete must be a boolean")


def _require_complete(df: pd.DataFrame, metadata, *, allow_incomplete: bool) -> pd.DataFrame:
    _validate_allow_incomplete(allow_incomplete)
    if not isinstance(metadata, dict) or metadata.get("status") not in {"complete", "truncated", "unknown"}:
        metadata = {"status": "unknown", "fetched_rows": None, "row_limit": None,
                    "total_rows": None, "discarded_rows": 0, "limit_reached": None}
    df.attrs["megaton_query_completeness"] = metadata
    if metadata["status"] != "complete":
        if not allow_incomplete:
            raise QueryIncompleteError(metadata)
        warnings.warn("Returning an explicitly allowed incomplete/unverifiable query result.",
                      RuntimeWarning, stacklevel=3)
    return df


def _checked_query_frame(result, *, allow_incomplete: bool) -> pd.DataFrame:
    evidence = getattr(result, "completeness", None)
    metadata = evidence.to_dict() if evidence is not None and callable(getattr(evidence, "to_dict", None)) else None
    return _require_complete(result.df, metadata, allow_incomplete=allow_incomplete)

# === Public type hints (API boundary) ===

FieldSpec: TypeAlias = str | tuple[str, str]


class GscDimensionFilter(TypedDict):
    dimension: str
    operator: str
    expression: str


class AuthContext(TypedDict):
    megaton_env_var: str
    megaton_env_value: str | None
    megaton_candidate_paths: list[str]
    google_application_credentials: str | None
    bq_creds_hint: str
    resolved_bq_creds_path: str | None
    resolved_bq_source: str | None

# === Registry (multi-credential management) ===

_instances: dict[str, object] = {}     # creds_path → Megaton instance
_property_map: dict[str, str] = {}     # property_id → creds_path
_site_map: dict[str, str] = {}         # site_url → creds_path
_aa_company_map: dict[str, AdobeAnalyticsConfig] = {}
_registry_built = False


def _normalize_key(value: object) -> str:
    """Normalize a key for map lookups."""
    return str(value).strip()


def _site_url_candidates(site_url: object) -> list[str]:
    """Return site_url candidates that absorb trailing slash differences."""
    raw = _normalize_key(site_url)
    if not raw:
        return []
    if raw.startswith("sc-domain:"):
        return [raw]

    variants = [raw]
    if raw.startswith("http://") or raw.startswith("https://"):
        base = raw.rstrip("/")
        if base:
            variants.extend([base, f"{base}/"])

    candidates: list[str] = []
    for value in variants:
        if value and value not in candidates:
            candidates.append(value)
    return candidates


def _normalize_fields(
    fields: Sequence[FieldSpec],
    *,
    name: str,
) -> list[FieldSpec]:
    """Validate and normalize field list into Megaton-compatible form."""
    if not isinstance(fields, Sequence) or isinstance(fields, (str, bytes)):
        raise TypeError(f"{name} must be a sequence of field specs.")
    normalized: list[FieldSpec] = []
    for item in fields:
        if isinstance(item, str):
            value = item.strip()
            if not value:
                raise ValueError(f"{name} contains an empty field name.")
            normalized.append(value)
            continue
        if (
            isinstance(item, tuple)
            and len(item) == 2
            and all(isinstance(v, str) and v.strip() for v in item)
        ):
            normalized.append((item[0].strip(), item[1].strip()))
            continue
        raise TypeError(
            f"{name} items must be str or tuple[str, str]. got={item!r}"
        )
    return normalized


def _normalize_aa_dimension(dimension: FieldSpec) -> tuple[str, str]:
    """Normalize AA dimension spec to (api_name, alias)."""
    if isinstance(dimension, str):
        dim = dimension.strip()
        if not dim:
            raise ValueError("dimension contains an empty field name.")
        alias = dim.removeprefix("variables/")
        return dim, alias

    if (
        isinstance(dimension, tuple)
        and len(dimension) == 2
        and all(isinstance(v, str) and v.strip() for v in dimension)
    ):
        return dimension[0].strip(), dimension[1].strip()

    raise TypeError(f"dimension must be str or tuple[str, str]. got={dimension!r}")


def _normalize_aa_metrics(metrics: Sequence[FieldSpec]) -> list[tuple[str, str]]:
    """Normalize AA metric specs to list[(api_name, alias)]."""
    normalized = _normalize_fields(metrics, name="metrics")
    out: list[tuple[str, str]] = []
    for metric in normalized:
        if isinstance(metric, str):
            name = metric.strip()
            out.append((name, name.removeprefix("metrics/")))
        else:
            out.append((metric[0], metric[1]))
    return out


def _pick_column(candidates: Sequence[str], target: str) -> str | None:
    target_norm = target.lower().replace("/", "").replace("_", "")
    for col in candidates:
        col_norm = str(col).lower().replace("/", "").replace("_", "")
        if col_norm == target_norm or col_norm.endswith(target_norm):
            return str(col)
    return None


def _normalize_gsc_dimension_filter(
    filters: Sequence[GscDimensionFilter] | None,
) -> list[GscDimensionFilter] | None:
    """Boundary validation for GSC dimension_filter."""
    if filters is None:
        return None
    if not isinstance(filters, Sequence) or isinstance(filters, (str, bytes)):
        raise TypeError("dimension_filter must be a sequence of filter dicts.")
    normalized: list[GscDimensionFilter] = []
    required = {"dimension", "operator", "expression"}
    for item in filters:
        if not isinstance(item, Mapping):
            raise TypeError(f"dimension_filter item must be mapping. got={item!r}")
        missing = required - set(item.keys())
        if missing:
            raise ValueError(f"dimension_filter item missing keys: {sorted(missing)}")
        normalized.append(
            GscDimensionFilter(
                dimension=str(item["dimension"]).strip(),
                operator=str(item["operator"]).strip(),
                expression=str(item["expression"]).strip(),
            )
        )
    return normalized


def _normalize_bq_params(
    params: Mapping[str, object] | None,
) -> dict[str, str | None] | None:
    """Normalize BQ query params to a string dict."""
    if params is None:
        return None
    if not isinstance(params, Mapping):
        raise TypeError("params must be a mapping of parameter name to value.")
    normalized: dict[str, str | None] = {}
    for key, value in params.items():
        k = str(key).strip()
        if not k:
            raise ValueError("params contains an empty parameter name.")
        normalized[k] = None if value is None else str(value)
    return normalized


def reset_registry() -> None:
    """Reset registry (used after env var changes or notebook re-runs)."""
    global _registry_built
    _property_map.clear()
    _site_map.clear()
    _instances.clear()
    _aa_company_map.clear()
    _registry_built = False


def get_megaton(creds_path: str | None = None):
    """Get Megaton instance (singleton per creds_path).

    When creds_path=None, uses the first discovered credential file.
    """
    if creds_path is None:
        paths = list_service_account_paths()
        if not paths:
            raise FileNotFoundError(
                "No service account JSON found. "
                "Place a JSON file in credentials/ or set MEGATON_CREDS_PATH."
            )
        creds_path = paths[0]
    if creds_path not in _instances:
        # The router picked this key, so a core tip to "pass sa=" would be misleading.
        with _router_selected_credentials():
            _instances[creds_path] = start.Megaton(creds_path, headless=True)
    return _instances[creds_path]


def _router_selected_credentials():
    try:
        from megaton.auth.hints import suppressed
    except ImportError:  # core without credential-store tips
        from contextlib import nullcontext

        return nullcontext()
    return suppressed()


def build_registry() -> None:
    """Build GA4 property/GSC site mappings across all credentials (once)."""
    global _registry_built
    if _registry_built:
        return

    paths = list_service_account_paths()

    for path in paths:
        mg = get_megaton(path)
        # GA4
        try:
            for prop in mg.properties():
                _property_map[_normalize_key(prop["id"])] = path
        except Exception as e:
            logger.debug("Skipping GA4 for %s: %s", path, e)
        # GSC
        try:
            for site in mg.sites():
                for candidate in _site_url_candidates(site):
                    _site_map[_normalize_key(candidate)] = path
        except Exception as e:
            logger.debug("Skipping GSC for %s: %s", path, e)

    _registry_built = True


def get_megaton_for_property(property_id: str):
    """Return Megaton instance for the specified GA4 property."""
    key = _normalize_key(property_id)
    build_registry()
    creds_path = _property_map.get(key)
    if creds_path is None:
        # Rebuild once in case of stale cache (e.g., long notebook sessions).
        _property_map.clear()
        _site_map.clear()
        global _registry_built
        _registry_built = False
        build_registry()
        creds_path = _property_map.get(key)
    if creds_path is None:
        creds_dir = os.environ.get("MEGATON_CREDS_PATH", "(not set)")
        found_paths = list_service_account_paths()
        known_ids = sorted(_property_map.keys()) or ["(none)"]
        raise ValueError(
            f"No credential found for property_id: {property_id}\n"
            f"  MEGATON_CREDS_PATH: {creds_dir}\n"
            f"  Credential files found: {found_paths}\n"
            f"  Known property IDs: {known_ids}"
        )
    return get_megaton(creds_path)


def get_megaton_for_site(site_url: str):
    """Return Megaton instance for the specified GSC site."""
    keys = [_normalize_key(v) for v in _site_url_candidates(site_url)]
    if not keys:
        raise ValueError(f"No credential found for site_url: {site_url}")
    build_registry()
    creds_path = None
    for key in keys:
        creds_path = _site_map.get(key)
        if creds_path is not None:
            break
    if creds_path is None:
        _property_map.clear()
        _site_map.clear()
        global _registry_built
        _registry_built = False
        build_registry()
        for key in keys:
            creds_path = _site_map.get(key)
            if creds_path is not None:
                break
    if creds_path is None:
        raise ValueError(f"No credential found for site_url: {site_url}")
    return get_megaton(creds_path)


# === Initialized instance helpers (for notebooks) ===


def get_ga4(property_id: str):
    """Return an initialized Megaton instance for GA4.

    Credential is auto-selected and account/property are pre-selected.
    The ``mg.report.run()`` result supports method chaining.

    Usage::

        mg = get_ga4("123456789")
        mg.report.set.dates("2025-06-01", "2026-01-31")
        result = mg.report.run(d=["date", "landingPage"], m=["sessions"], show=False)
        result.clean_url("landingPage").group("date").sort("date")
        df = result.df
    """
    property_id = _normalize_key(property_id)
    mg = get_megaton_for_property(property_id)
    return mg.use_property(property_id)


def get_gsc(site_url: str):
    """Return an initialized Megaton instance for GSC.

    Credential is auto-selected and site is pre-selected.
    The ``mg.search.run()`` result supports method chaining.

    Usage::

        mg = get_gsc("https://example.com")
        mg.search.set.dates("2025-06-01", "2026-01-31")
        result = mg.search.run(dimensions=["query", "page"], limit=25000)
        result.decode().clean_url().filter_impressions(min=10)
        df = result.df
    """
    site_url = _normalize_key(site_url)
    mg = get_megaton_for_site(site_url)
    mg.search.use(site_url)
    return mg


# === GA4 ===

def get_ga4_properties() -> list:
    """Return merged GA4 properties from all credentials."""
    build_registry()
    result = []
    seen_ids: set[str] = set()
    for path in dict.fromkeys(_property_map.values()):
        mg = get_megaton(path)
        for prop in mg.properties():
            if prop["id"] not in seen_ids:
                seen_ids.add(prop["id"])
                result.append({
                    "id": prop["id"],
                    "name": prop["name"],
                    "account_id": prop["account_id"],
                    "display": f"{prop['name']} ({prop['id']})"
                })
    return result


def query_ga4(
    property_id: str,
    start_date: str,
    end_date: str,
    dimensions: Sequence[FieldSpec],
    metrics: Sequence[FieldSpec],
    filter_d: Optional[str] = None,
    limit: int = 10000,
    *,
    allow_incomplete: bool = False,
) -> pd.DataFrame:
    """Execute GA4 query (auto-routed).

    Args:
        property_id: GA4 property ID.
        start_date: Start date (YYYY-MM-DD).
        end_date: End date (YYYY-MM-DD).
        dimensions: Dimensions as str or tuple(API field, alias).
            Example: ["date", ("sessionDefaultChannelGroup", "channel")]
        metrics: Metrics as str or tuple(API field, alias).
            Example: ["sessions", ("eventCount", "cv")]
        filter_d: Filter expression in "field==value;field!=value" form.
        limit: Max number of rows.
        allow_incomplete: Explicitly accept truncated/unknown completeness; default raises.
    """
    _validate_allow_incomplete(allow_incomplete)
    dimensions_l = _normalize_fields(dimensions, name="dimensions")
    metrics_l = _normalize_fields(metrics, name="metrics")
    try:
        mg = get_megaton_for_property(property_id)
    except Exception as e:
        err_msg = str(e)
        if "403" in err_msg or "permission" in err_msg.lower():
            raise PermissionError(
                f"No access to GA4 property {property_id}. "
                f"Check that the service account has Viewer role on this property."
            ) from e
        raise
    try:
        result = run_query({
            "schema_version": "1.0", "source": "ga4", "property_id": str(property_id),
            "date_range": {"start": start_date, "end": end_date},
            "dimensions": dimensions_l, "metrics": metrics_l,
            "filter_d": filter_d if filter_d else None, "limit": limit,
        }, client=mg)
    except Exception as e:
        err_msg = str(e)
        if "403" in err_msg or "permission" in err_msg.lower():
            raise PermissionError(
                f"Permission denied for GA4 property {property_id}. "
                f"The service account lacks access to run reports."
            ) from e
        raise
    df = _checked_query_frame(result, allow_incomplete=allow_incomplete)
    # Convert datetime.date columns to YYYY-MM-DD strings so JSON
    # serialization produces human-readable dates instead of epoch ms.
    if not df.empty:
        import datetime as _dt
        for col in df.columns:
            if df[col].dtype == object and len(df) > 0 and isinstance(df[col].iloc[0], _dt.date):
                df[col] = df[col].astype(str)
    return df


def query_ga4_with_credentials(
    property_id: str,
    start_date: str,
    end_date: str,
    dimensions: Sequence[FieldSpec],
    metrics: Sequence[FieldSpec],
    *,
    credentials_path: str | None = None,
    user_account: str | None = None,
    quota_project: str | None = None,
    filter_d: Optional[str] = None,
    limit: int = 10000,
    allow_incomplete: bool = False,
) -> pd.DataFrame:
    """Run a GA4 Data API report with an explicitly selected credential.

    Explicitly pass a service-account/WIF file or a stored user account (not both).
    User credentials are read from CredentialStore without interactive login;
    the returned identity must match the selected account. This bypasses
    Analytics Admin API discovery. It uses
    the same field and ``filter_d`` conventions as :func:`query_ga4`; filters
    support exact (``field==value``), not-exact (``field!=value``), and full
    regular-expression (``field=~regex``) clauses joined by ``;``.
    """
    _validate_allow_incomplete(allow_incomplete)
    dimensions_l = _normalize_fields(dimensions, name="dimensions")
    metrics_l = _normalize_fields(metrics, name="metrics")
    if type(limit) is not int or limit < 1:
        raise ValueError("limit must be 1 or greater")

    from google.analytics.data_v1beta import BetaAnalyticsDataClient
    from google.analytics.data_v1beta.types import (
        DateRange,
        Dimension,
        Filter,
        FilterExpression,
        FilterExpressionList,
        Metric,
        RunReportRequest,
    )

    from megaton_lib.google_workspace import build_service_account_credentials

    def api_name(field: FieldSpec) -> str:
        return field if isinstance(field, str) else field[0]

    def output_name(field: FieldSpec) -> str:
        return field if isinstance(field, str) else field[1]

    filter_expression = None
    if filter_d:
        expressions = []
        for raw_clause in filter_d.split(";"):
            clause = raw_clause.strip()
            if not clause:
                continue
            match = re.fullmatch(r"([^\s!=~;]+)\s*(==|!=|=~)\s*(.*)", clause, re.DOTALL)
            if match is None:
                raise ValueError(
                    "filter_d clauses must use field==value, field!=value or field=~regex"
                )
            field, operator, value = match.groups()
            if operator == "!=":
                expressions.append(
                    FilterExpression(
                        not_expression=FilterExpression(
                            filter=Filter(
                                field_name=field.strip(),
                                string_filter=Filter.StringFilter(
                                    match_type=Filter.StringFilter.MatchType.EXACT,
                                    value=value.strip(),
                                ),
                            )
                        )
                    )
                )
            elif operator == "=~":
                expressions.append(FilterExpression(filter=Filter(
                    field_name=field.strip(), string_filter=Filter.StringFilter(
                        match_type=Filter.StringFilter.MatchType.FULL_REGEXP,
                        value=value.strip(),
                    ),
                )))
            else:
                expressions.append(
                    FilterExpression(
                        filter=Filter(
                            field_name=field.strip(),
                            string_filter=Filter.StringFilter(
                                match_type=Filter.StringFilter.MatchType.EXACT,
                                value=value.strip(),
                            ),
                        )
                    )
                )
        if len(expressions) == 1:
            filter_expression = expressions[0]
        elif expressions:
            filter_expression = FilterExpression(
                and_group=FilterExpressionList(expressions=expressions)
            )

    if bool(credentials_path) == bool(user_account):
        raise ValueError("Pass exactly one of credentials_path or user_account")
    if user_account:
        from megaton.auth.store import CredentialStore

        store = CredentialStore()
        expected_email = store.resolve_email(user_account)
        credentials = store.user_credentials(
            user_account, scopes=["https://www.googleapis.com/auth/analytics.readonly"]
        )
        if store.identity(credentials).casefold() != expected_email.casefold():
            raise PermissionError("Google OAuth account does not match user_account")
    else:
        credentials = build_service_account_credentials(
            credentials_path,
            scopes=["https://www.googleapis.com/auth/analytics.readonly"],
        )
    if quota_project:
        credentials = credentials.with_quota_project(quota_project)
    client = BetaAnalyticsDataClient(credentials=credentials)

    request = RunReportRequest(
        property=f"properties/{_normalize_key(property_id)}",
        dimensions=[Dimension(name=api_name(field)) for field in dimensions_l],
        metrics=[Metric(name=api_name(field)) for field in metrics_l],
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        dimension_filter=filter_expression,
        limit=limit,
    )
    try:
        response = client.run_report(request)
    except Exception as exc:
        message = str(exc)
        if "403" in message or "permission" in message.lower():
            raise PermissionError(
                f"Permission denied for GA4 property {property_id}. "
                f"Selected credential cannot run this report: {exc}"
            ) from exc
        raise

    columns = [output_name(field) for field in dimensions_l + metrics_l]
    rows = []
    for row in response.rows:
        rows.append(
            [value.value for value in row.dimension_values]
            + [value.value for value in row.metric_values]
        )
    df = pd.DataFrame(rows, columns=columns)
    for metric in metrics_l:
        column = output_name(metric)
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors="coerce")
    total = getattr(response, "row_count", None)
    if type(total) is not int or total < len(rows):
        total = None
    metadata = {"fetched_rows": len(rows), "row_limit": limit, "total_rows": total,
                "status": "unknown" if total is None else ("complete" if len(rows) == total else "truncated"),
                "discarded_rows": 0, "limit_reached": len(rows) >= limit}
    report_metadata = getattr(response, "metadata", None)
    if report_metadata is not None:
        df.attrs["ga4_report_metadata"] = {
            "subject_to_thresholding": bool(report_metadata.subject_to_thresholding),
            "data_loss_from_other_row": bool(report_metadata.data_loss_from_other_row),
            "sampling": [{"samples_read_count": int(item.samples_read_count),
                          "sampling_space_size": int(item.sampling_space_size)}
                         for item in report_metadata.sampling_metadatas],
            "time_zone": report_metadata.time_zone,
        }
    return _require_complete(df, metadata, allow_incomplete=allow_incomplete)


# === GSC ===

def get_gsc_sites() -> list:
    """Return merged GSC sites from all credentials."""
    build_registry()
    seen: set[str] = set()
    result = []
    for path in dict.fromkeys(_site_map.values()):
        mg = get_megaton(path)
        for site in mg.sites():
            if site not in seen:
                seen.add(site)
                result.append(site)
    return result


def query_gsc(
    site_url: str,
    start_date: str,
    end_date: str,
    dimensions: Sequence[FieldSpec],
    limit: int = 25000,
    dimension_filter: Sequence[GscDimensionFilter] | None = None,
    page_to_path: bool = True,
    *,
    allow_incomplete: bool = False,
    user_account: str | None = None,
    quota_project: str | None = None,
    scope: str = "overall",
    type: str = "web",
    data_state: str = "final",
    aggregation_type: str = "auto",
) -> pd.DataFrame:
    """Execute GSC query (auto-routed).

    Args:
        site_url: Search Console site URL.
        start_date: Start date (YYYY-MM-DD).
        end_date: End date (YYYY-MM-DD).
        dimensions: Dimensions as str or tuple(API field, alias).
            Example: ["query", ("page", "url")]
        limit: Max number of rows.
        dimension_filter: List of filter objects.
            Example: [{"dimension": "query", "operator": "contains", "expression": "seo"}]
            Operators: contains, notContains, equals, notEquals, includingRegex, excludingRegex
        page_to_path: Convert page column to path-only (default: True).
            Full URL "https://example.com/path?q=1" -> "/path"
            Conversion happens after filter evaluation on full URL.
    """
    _validate_allow_incomplete(allow_incomplete)
    dimensions_l = _normalize_fields(dimensions, name="dimensions")
    dimension_filter_l = _normalize_gsc_dimension_filter(dimension_filter)
    options = {"scope": scope, "type": type, "data_state": data_state, "aggregation_type": aggregation_type}
    non_default_options = options != {"scope": "overall", "type": "web", "data_state": "final", "aggregation_type": "auto"}
    if non_default_options:
        try:
            from megaton.gsc_contract import validate_gsc_options
        except ImportError as exc:
            raise RuntimeError("Upgrade megaton to a core supporting GSC generativeAi scope") from exc
        validate_gsc_options(dimensions=dimensions_l, filters=dimension_filter_l,
                             start_date=start_date, **options)
    if quota_project and not user_account:
        raise ValueError("quota_project requires user_account")
    if user_account:
        from megaton.auth.store import CredentialStore

        store = CredentialStore()
        expected = store.resolve_email(user_account)
        credentials = store.user_credentials(
            user_account, scopes=["https://www.googleapis.com/auth/webmasters.readonly"]
        )
        if store.identity(credentials).casefold() != expected.casefold():
            raise PermissionError("Google OAuth account does not match user_account")
        mg = start.Megaton(account=user_account, headless=True, initialize_ga=False,
                           scopes=["https://www.googleapis.com/auth/webmasters.readonly"])
        mg.creds = credentials.with_quota_project(quota_project) if quota_project else credentials
    else:
        mg = get_megaton_for_site(site_url)
    result = run_query({
        "schema_version": "1.0", "source": "gsc", "site_url": str(site_url),
        "date_range": {"start": start_date, "end": end_date},
        "dimensions": dimensions_l, "limit": limit,
        "filter_d": dimension_filter_l, "page_to_path": page_to_path,
        **(options if non_default_options else {}),
    }, client=mg)
    return _checked_query_frame(result, allow_incomplete=allow_incomplete)


# === Adobe Analytics ===

def _build_aa_config(
    *,
    company_id: str,
    rsid: str,
    client_id: str | None = None,
    client_secret: str | None = None,
    org_id: str | None = None,
    token_cache_file: str | None = None,
) -> AdobeAnalyticsConfig:
    """Build AA config for query/metadata APIs with shared auth defaults."""
    return AdobeAnalyticsConfig(
        company_id=str(company_id).strip(),
        rsid=str(rsid).strip(),
        dimension="daterangeday",
        metric="occurrences",
        client_id=str(client_id).strip() if client_id else None,
        client_secret=str(client_secret).strip() if client_secret else None,
        org_id=str(org_id).strip() if org_id else None,
        token_cache_file=token_cache_file or "credentials/.adobe_token_cache.json",
    )


def _default_adobe_token_cache_file(source_path: str) -> str:
    stem = Path(source_path).stem.strip() or "adobe"
    return str(Path("credentials") / f".adobe_token_cache_{stem}.json")


def _iter_aa_candidate_configs(
    *,
    org_id: str | None = None,
    token_cache_file: str | None = None,
) -> list[AdobeAnalyticsConfig]:
    """Return candidate AA configs from env and auto-detected Adobe JSON files."""
    candidates: list[AdobeAnalyticsConfig] = []
    seen_keys: set[tuple[str, str, str]] = set()

    env_client_id = os.getenv("ADOBE_CLIENT_ID", "").strip()
    env_client_secret = os.getenv("ADOBE_CLIENT_SECRET", "").strip()
    env_org_id = (org_id or os.getenv("ADOBE_ORG_ID", "")).strip()
    if env_client_id and env_client_secret and env_org_id:
        cfg = _build_aa_config(
            company_id="",
            rsid="",
            client_id=env_client_id,
            client_secret=env_client_secret,
            org_id=env_org_id,
            token_cache_file=token_cache_file,
        )
        candidates.append(cfg)
        seen_keys.add((env_client_id, env_client_secret, env_org_id))

    for path in list_adobe_oauth_paths():
        creds = load_adobe_oauth_credentials(path)
        resolved_org_id = (org_id or creds["org_id"]).strip()
        key = (creds["client_id"], creds["client_secret"], resolved_org_id)
        if key in seen_keys:
            continue
        candidates.append(
            _build_aa_config(
                company_id="",
                rsid="",
                client_id=creds["client_id"],
                client_secret=creds["client_secret"],
                org_id=resolved_org_id,
                token_cache_file=token_cache_file or _default_adobe_token_cache_file(path),
            )
        )
        seen_keys.add(key)

    if candidates:
        return candidates

    return [
        _build_aa_config(
            company_id="",
            rsid="",
            org_id=org_id,
            token_cache_file=token_cache_file,
        )
    ]


def _copy_aa_config(
    base: AdobeAnalyticsConfig,
    *,
    company_id: str,
    rsid: str,
) -> AdobeAnalyticsConfig:
    return AdobeAnalyticsConfig(
        company_id=str(company_id).strip(),
        rsid=str(rsid).strip(),
        dimension=base.dimension,
        metric=base.metric,
        client_id=base.client_id,
        client_secret=base.client_secret,
        org_id=base.org_id,
        client_id_env=base.client_id_env,
        client_secret_env=base.client_secret_env,
        org_id_env=base.org_id_env,
        scopes=base.scopes,
        token_cache_file=base.token_cache_file,
    )


def _resolve_aa_config_for_company(
    company_id: str,
    *,
    org_id: str | None = None,
    token_cache_file: str | None = None,
) -> AdobeAnalyticsConfig:
    key = str(company_id).strip()
    cached = _aa_company_map.get(key)
    if cached is not None:
        return _copy_aa_config(cached, company_id=key, rsid="")

    candidates = _iter_aa_candidate_configs(org_id=org_id, token_cache_file=token_cache_file)
    if len(candidates) == 1 and not candidates[0].client_id and not candidates[0].client_secret:
        return _copy_aa_config(candidates[0], company_id=key, rsid="")

    errors: list[str] = []
    for base_cfg in candidates:
        try:
            client = AdobeAnalyticsClient(base_cfg)
            companies = client.list_companies()
        except Exception as exc:
            errors.append(str(exc))
            continue
        for company in companies:
            found_company_id = str(company.get("company_id", "")).strip()
            if not found_company_id:
                continue
            resolved = _copy_aa_config(base_cfg, company_id=found_company_id, rsid="")
            _aa_company_map.setdefault(found_company_id, resolved)
            if found_company_id == key:
                return _copy_aa_config(resolved, company_id=key, rsid="")

    if errors:
        raise RuntimeError(
            f"No Adobe credential could access AA company_id={key}. "
            f"Errors: {' | '.join(errors)}",
        )
    raise ValueError(f"No Adobe credential found for company_id: {key}")

def get_aa_companies(
    *,
    org_id: str | None = None,
    token_cache_file: str | None = None,
) -> list[dict[str, str]]:
    """List accessible AA companies for current credentials."""
    merged: dict[str, dict[str, str]] = {}
    errors: list[str] = []

    for base_cfg in _iter_aa_candidate_configs(org_id=org_id, token_cache_file=token_cache_file):
        try:
            client = AdobeAnalyticsClient(base_cfg)
            companies = client.list_companies()
        except Exception as exc:
            errors.append(str(exc))
            continue

        for company in companies:
            company_id = str(company.get("company_id", "")).strip()
            if not company_id:
                continue
            merged.setdefault(company_id, {"company_id": company_id, "name": str(company.get("name", "")).strip()})
            _aa_company_map.setdefault(
                company_id,
                _copy_aa_config(base_cfg, company_id=company_id, rsid=""),
            )

    if merged:
        return sorted(merged.values(), key=lambda x: (x.get("name", ""), x.get("company_id", "")))
    if errors:
        raise RuntimeError("Failed to load Adobe Analytics companies: " + " | ".join(errors))
    return []


def get_aa_dimensions(
    *,
    company_id: str,
    rsid: str,
    org_id: str | None = None,
    token_cache_file: str | None = None,
    limit: int = 2000,
) -> list[dict[str, str]]:
    """List AA dimensions for an RSID."""
    aa_cfg = _resolve_aa_config_for_company(
        company_id,
        org_id=org_id,
        token_cache_file=token_cache_file,
    )
    aa_cfg = _copy_aa_config(aa_cfg, company_id=company_id, rsid=rsid)
    client = AdobeAnalyticsClient(aa_cfg)
    dimensions = client.list_dimensions(rsid=aa_cfg.rsid, limit=limit)
    return sorted(dimensions, key=lambda x: (x.get("name", ""), x.get("id", "")))


def get_aa_metrics(
    *,
    company_id: str,
    rsid: str,
    org_id: str | None = None,
    token_cache_file: str | None = None,
    limit: int = 2000,
) -> list[dict[str, str]]:
    """List AA metrics for an RSID."""
    aa_cfg = _resolve_aa_config_for_company(
        company_id,
        org_id=org_id,
        token_cache_file=token_cache_file,
    )
    aa_cfg = _copy_aa_config(aa_cfg, company_id=company_id, rsid=rsid)
    client = AdobeAnalyticsClient(aa_cfg)
    metrics = client.list_metrics(rsid=aa_cfg.rsid, limit=limit)
    return sorted(metrics, key=lambda x: (x.get("name", ""), x.get("id", "")))


def get_aa_segments(
    *,
    company_id: str,
    rsid: str,
    org_id: str | None = None,
    token_cache_file: str | None = None,
    limit: int = 2000,
    name: str | None = None,
    include_definition: bool = False,
) -> list[dict[str, object]]:
    """List AA segments for an RSID."""
    aa_cfg = _resolve_aa_config_for_company(
        company_id,
        org_id=org_id,
        token_cache_file=token_cache_file,
    )
    aa_cfg = _copy_aa_config(aa_cfg, company_id=company_id, rsid=rsid)
    client = AdobeAnalyticsClient(aa_cfg)
    segments = client.list_segments(
        rsid=aa_cfg.rsid,
        limit=limit,
        name=name,
        include_definition=include_definition,
    )
    return sorted(segments, key=lambda x: (x.get("name", ""), x.get("id", "")))


def get_aa_report_suites(
    *,
    company_id: str,
    org_id: str | None = None,
    token_cache_file: str | None = None,
    limit: int = 1000,
) -> list[dict[str, str]]:
    """List available AA report suites for the company."""
    aa_cfg = _resolve_aa_config_for_company(
        company_id,
        org_id=org_id,
        token_cache_file=token_cache_file,
    )
    client = AdobeAnalyticsClient(aa_cfg)
    suites = client.list_report_suites(limit=limit)
    return sorted(suites, key=lambda x: (x.get("name", ""), x.get("rsid", "")))


def query_aa(
    *,
    company_id: str,
    rsid: str,
    start_date: str,
    end_date: str,
    dimension: FieldSpec,
    metrics: Sequence[FieldSpec],
    segment: str | Sequence[str] | None = None,
    segment_definition: dict[str, object] | Sequence[dict[str, object]] | None = None,
    breakdown: dict[str, object] | Sequence[dict[str, object]] | None = None,
    limit: int = 10000,
    org_id: str | None = None,
    token_cache_file: str | None = None,
) -> pd.DataFrame:
    """Execute Adobe Analytics query via built-in REST client.

    Args:
        company_id: Adobe global company id.
        rsid: Report suite id.
        start_date: Start date (YYYY-MM-DD).
        end_date: End date (YYYY-MM-DD, inclusive).
        dimension: Dimension name or (name, alias).
        metrics: Metric names or (name, alias) list.
        segment: Optional segment id or list of segment ids.
        segment_definition: Optional inline segment definition object(s).
        breakdown: Optional Adobe metricFilter breakdown object(s).
        limit: Max rows per API page.
        org_id: Optional Adobe org id override.
        token_cache_file: Optional token cache file path.
    """
    dim_name, dim_alias = _normalize_aa_dimension(dimension)
    metric_specs = _normalize_aa_metrics(metrics)
    if not metric_specs:
        raise ValueError("metrics must contain at least one metric")

    end_exclusive = (pd.to_datetime(end_date) + pd.Timedelta(days=1)).strftime("%Y-%m-%d")
    aa_cfg = _resolve_aa_config_for_company(
        company_id,
        org_id=org_id,
        token_cache_file=token_cache_file,
    )
    aa_cfg = AdobeAnalyticsConfig(
        company_id=str(company_id).strip(),
        rsid=str(rsid).strip(),
        dimension=dim_name,
        metric=metric_specs[0][0],
        client_id=aa_cfg.client_id,
        client_secret=aa_cfg.client_secret,
        org_id=aa_cfg.org_id,
        client_id_env=aa_cfg.client_id_env,
        client_secret_env=aa_cfg.client_secret_env,
        org_id_env=aa_cfg.org_id_env,
        scopes=aa_cfg.scopes,
        token_cache_file=aa_cfg.token_cache_file,
    )
    client = AdobeAnalyticsClient(aa_cfg)
    df = client.get_report(
        rsid=aa_cfg.rsid,
        dimension=dim_name,
        metrics=[spec[0] for spec in metric_specs],
        date_from=start_date,
        date_to=end_exclusive,
        limit=limit,
        segment=segment,
        segment_definition=segment_definition,
        breakdown=breakdown,
    )
    if df.empty:
        return pd.DataFrame(columns=[dim_alias, *[alias for _, alias in metric_specs]])

    rename_map: dict[str, str] = {}
    dim_col_target = dim_name if dim_name.startswith("variables/") else f"variables/{dim_name}"
    dim_col = _pick_column(list(df.columns), dim_col_target)
    if dim_col:
        rename_map[dim_col] = dim_alias

    metric_aliases: list[str] = []
    for metric_name, metric_alias in metric_specs:
        metric_col_target = metric_name if metric_name.startswith("metrics/") else f"metrics/{metric_name}"
        metric_col = _pick_column(list(df.columns), metric_col_target)
        if metric_col:
            rename_map[metric_col] = metric_alias
            metric_aliases.append(metric_alias)

    out = df.rename(columns=rename_map)
    if dim_alias not in out.columns:
        out[dim_alias] = ""
    out[dim_alias] = out[dim_alias].fillna("").astype(str)

    for metric_alias in metric_aliases:
        out[metric_alias] = pd.to_numeric(out[metric_alias], errors="coerce")

    columns = [dim_alias, *metric_aliases]
    if "itemId" in out.columns:
        columns.append("itemId")
    return out[columns]


# === BigQuery ===

_bq_clients = {}
_bq_native_clients = {}


def _bigquery_module():
    """Load google.cloud.bigquery module in a patch-friendly way."""
    return importlib.import_module("google.cloud.bigquery")


def get_bigquery(project_id: str):
    """Get BigQuery client via Megaton (legacy path)."""
    if project_id not in _bq_clients:
        mg = get_megaton()
        _bq_clients[project_id] = mg.launch_bigquery(project_id)
    return _bq_clients[project_id]


def _select_credential_path(*, creds_hint: str = "") -> str | None:
    """Pick one credential path, preferring filename match by hint."""
    paths = list_service_account_paths()
    if not paths:
        return None
    hint = (creds_hint or "").lower().strip()
    if hint:
        match = [p for p in paths if hint in os.path.basename(p).lower()]
        if match:
            return match[0]
    return paths[0]


def resolve_bq_creds_path(*, creds_hint: str = "corp") -> str | None:
    """Resolve credential JSON path for native BigQuery client.

    Resolution order:
    1) Use ``GOOGLE_APPLICATION_CREDENTIALS`` if set.
    2) Otherwise select from ``MEGATON_CREDS_PATH`` / ``credentials/*.json``:
       - Prefer filenames containing ``creds_hint``
       - Fallback to first file

    Returns:
        Resolved path, or ``None`` if no candidate exists.
    """
    gac = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    if gac:
        return gac
    return _select_credential_path(creds_hint=creds_hint)


def ensure_bq_credentials(*, creds_hint: str = "corp") -> str | None:
    """Set ``GOOGLE_APPLICATION_CREDENTIALS`` if needed and return path."""
    resolved = resolve_bq_creds_path(creds_hint=creds_hint)
    if resolved and not os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = resolved
    return resolved


def describe_auth_context(*, creds_hint: str = "corp") -> AuthContext:
    """Return current auth-resolution context (for debug/ops checks)."""
    megaton_paths = list_service_account_paths()
    gac = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "").strip()
    resolved_bq = resolve_bq_creds_path(creds_hint=creds_hint)
    return {
        "megaton_env_var": "MEGATON_CREDS_PATH",
        "megaton_env_value": os.environ.get("MEGATON_CREDS_PATH", "").strip() or None,
        "megaton_candidate_paths": megaton_paths,
        "google_application_credentials": gac or None,
        "bq_creds_hint": creds_hint,
        "resolved_bq_creds_path": resolved_bq,
        "resolved_bq_source": (
            "GOOGLE_APPLICATION_CREDENTIALS" if gac
            else ("MEGATON_CREDS_PATH_or_credentials" if resolved_bq else None)
        ),
    }


def get_bq_client(project_id: str, *, creds_hint: str = "corp"):
    """Get ``google.cloud.bigquery.Client`` directly.

    Lightweight client that bypasses Megaton's BQ wrapper and supports full
    native APIs such as parameterized queries.

    Args:
        project_id: GCP project ID.
        creds_hint: Keyword matched against filenames under credentials/.
            Used when multiple credential files exist.

    Returns:
        google.cloud.bigquery.Client
    """
    # NOTE: cache key currently uses only project_id.
    # Different creds_hint values for same project are not expected.
    # If needed, switch key to (project_id, resolved_path).
    if project_id not in _bq_native_clients:
        bigquery = _bigquery_module()
        ensure_bq_credentials(creds_hint=creds_hint)
        _bq_native_clients[project_id] = bigquery.Client(project=project_id)
    return _bq_native_clients[project_id]


def get_bq_datasets(project_id: str) -> list:
    """Get list of BigQuery datasets."""
    bq = get_bigquery(project_id)
    return bq.datasets


def query_bq(
    project_id: str,
    sql: str,
    params: Mapping[str, object] | None = None,
    *,
    location: Optional[str] = None,
    force_native: bool = False,
    creds_hint: str = "corp",
) -> pd.DataFrame:
    """Run a BigQuery query and return a DataFrame.

    Without params, uses Megaton BQ wrapper for backward compatibility.
    With params, or when ``force_native=True``, uses
    ``google.cloud.bigquery.Client`` directly.

    Args:
        project_id: GCP project ID.
        sql: SQL query string. Parameters are referenced as ``@name``.
        params: Query params in ``{"name": "value"}`` form.
            Currently treated as STRING type.
        location: BQ job location. If None, client default is used.
        force_native: Use native ``google.cloud.bigquery.Client`` even when
            ``params`` is None. Useful when the caller needs explicit
            ``location`` handling or native BigQuery features.
        creds_hint: Credential filename hint passed to ``get_bq_client()``
            when native BigQuery client is used.

    Returns:
        Query result DataFrame.
    """
    normalized_params = _normalize_bq_params(params)
    if normalized_params is None and not force_native:
        bq = get_bigquery(project_id)
        return bq.run(sql, to_dataframe=True)

    bigquery = _bigquery_module()
    client = get_bq_client(project_id, creds_hint=creds_hint)
    kwargs: dict = {}
    if normalized_params is not None:
        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter(k, "STRING", v)
                for k, v in normalized_params.items()
            ]
        )
        kwargs["job_config"] = job_config
    if location is not None:
        kwargs["location"] = location
    return client.query(sql, **kwargs).to_dataframe()


def save_to_bq(
    project_id: str,
    dataset_id: str,
    table_id: str,
    df: pd.DataFrame,
    mode: str = "overwrite",
) -> dict:
    """Save data to BigQuery table.

    Args:
        project_id: GCP project ID.
        dataset_id: Dataset ID.
        table_id: Table ID.
        df: DataFrame to save.
        mode: "overwrite" or "append"

    Returns:
        dict with table reference and row count
    """
    bq_lib = _bigquery_module()

    bq = get_bigquery(project_id)

    table_ref = f"{project_id}.{dataset_id}.{table_id}"

    disposition_map = {
        "overwrite": bq_lib.WriteDisposition.WRITE_TRUNCATE,
        "append": bq_lib.WriteDisposition.WRITE_APPEND,
    }
    if mode not in disposition_map:
        raise ValueError(f"Unsupported mode for BigQuery: {mode}")

    job_config = bq_lib.LoadJobConfig(
        write_disposition=disposition_map[mode],
        autodetect=True,
    )

    job = bq.client.load_table_from_dataframe(df, table_ref, job_config=job_config)
    job.result()  # Wait for completion.

    table = bq.client.get_table(table_ref)
    return {
        "table": table_ref,
        "row_count": table.num_rows,
    }


# === Google Sheets ===

def save_to_sheet(
    sheet_url: str,
    sheet_name: str,
    df: pd.DataFrame,
    mode: str = "overwrite",
    keys: Optional[list] = None
):
    """Save data to Google Sheets.

    Args:
        sheet_url: Spreadsheet URL.
        sheet_name: Sheet name.
        df: DataFrame to save.
        mode: "overwrite", "append", "upsert"
        keys: Key columns for upsert mode.
    """
    mg = get_megaton()
    mg.open.sheet(sheet_url)

    if mode == "overwrite":
        mg.save.to.sheet(sheet_name, df, freeze_header=True)
    elif mode == "append":
        mg.append.to.sheet(sheet_name, df)
    elif mode == "upsert":
        if not keys:
            raise ValueError("keys is required for upsert mode")
        mg.upsert.to.sheet(sheet_name, df, keys=keys)
