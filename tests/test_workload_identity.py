"""Explicit WIF routing; dummy files and mocked Google clients only."""
import json
from types import SimpleNamespace
from unittest.mock import Mock

import google.auth
import pytest

from megaton_lib import credentials, google_workspace, megaton_client as mc

pytestmark = pytest.mark.unit


@pytest.fixture
def wif_file(tmp_path):
    path = tmp_path / "federation.json"
    path.write_text(json.dumps({"type": "external_account"}), encoding="utf-8")
    return path


@pytest.fixture
def key_directory(tmp_path, monkeypatch):
    directory = tmp_path / "credentials"
    directory.mkdir()
    key = directory / "key.json"
    key.write_text(json.dumps({"type": "service_account"}))
    monkeypatch.setattr(credentials, "_resolve_default_dir", lambda value: directory)
    monkeypatch.delenv("MEGATON_CREDS_PATH", raising=False)
    monkeypatch.delenv("GOOGLE_APPLICATION_CREDENTIALS", raising=False)
    return directory, key


@pytest.fixture
def loaded(monkeypatch):
    creds = SimpleNamespace(refresh=Mock())
    loader = Mock(return_value=(creds, None))
    monkeypatch.setattr(google.auth, "load_credentials_from_file", loader)
    return creds, loader


@pytest.mark.parametrize("env", ["MEGATON_CREDS_PATH", "GOOGLE_APPLICATION_CREDENTIALS"])
def test_explicit_wif_wins_over_directory(wif_file, key_directory, monkeypatch, env):
    monkeypatch.setenv(env, str(wif_file))
    assert credentials.list_service_account_paths() == [str(wif_file)]
    assert credentials.resolve_service_account_path() == str(wif_file)


def test_megaton_env_keeps_precedence(wif_file, key_directory, monkeypatch):
    directory, key = key_directory
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(wif_file))
    for value in (key, directory):
        monkeypatch.setenv("MEGATON_CREDS_PATH", str(value))
        assert credentials.list_service_account_paths() == [str(key)]


@pytest.mark.parametrize("env", [None, "MEGATON_CREDS_PATH"])
def test_directory_discovery_does_not_collect_wif(key_directory, monkeypatch, env):
    directory, key = key_directory
    (directory / "federation.json").write_text(json.dumps({"type": "external_account"}))
    if env:
        monkeypatch.setenv(env, str(directory))
    assert credentials.list_service_account_paths() == [str(key)]
    assert credentials.resolve_service_account_path() == str(key)


@pytest.mark.parametrize("content", [None, "not-json", '{"type":"service_account"}',
                                   '{"type":"authorized_user"}'])
def test_other_adc_files_do_not_change_discovery(tmp_path, key_directory, monkeypatch, content):
    path = tmp_path / "adc.json"
    if content is not None:
        path.write_text(content)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(path))
    assert credentials.list_service_account_paths() == [str(key_directory[1])]


def test_wif_builder_preserves_scopes_and_refreshes(wif_file, loaded):
    scopes = ["https://www.googleapis.com/auth/analytics.readonly"]
    creds = google_workspace.build_service_account_credentials(wif_file, scopes=scopes)
    assert creds is loaded[0]
    loaded[1].assert_called_once_with(str(wif_file.resolve()), scopes=scopes)
    creds.refresh.assert_called_once()


def test_key_builder_keeps_existing_loader(tmp_path, monkeypatch):
    path = tmp_path / "key.json"
    path.write_text(json.dumps({"type": "service_account"}))
    loader = Mock(return_value=object())
    monkeypatch.setattr(google_workspace.service_account.Credentials, "from_service_account_file", loader)
    scopes = ["https://www.googleapis.com/auth/analytics.readonly"]
    assert google_workspace.build_service_account_credentials(path, scopes=scopes) is loader.return_value
    loader.assert_called_once_with(str(path.resolve()), scopes=scopes)


def test_explicit_ga4_query_uses_wif(wif_file, loaded, monkeypatch):
    from google.analytics import data_v1beta
    response = SimpleNamespace(row_count=1, rows=[SimpleNamespace(
        dimension_values=[SimpleNamespace(value="20260101")],
        metric_values=[SimpleNamespace(value="12")],
    )])
    client = Mock()
    client.run_report.return_value = response
    factory = Mock(return_value=client)
    monkeypatch.setattr(data_v1beta, "BetaAnalyticsDataClient", factory)
    df = mc.query_ga4_with_credentials("123", "2026-01-01", "2026-01-31", ["date"],
                                        ["sessions"], credentials_path=str(wif_file))
    factory.assert_called_once_with(credentials=loaded[0])
    loaded[1].assert_called_once_with(str(wif_file.resolve()),
                                    scopes=["https://www.googleapis.com/auth/analytics.readonly"])
    assert df.to_dict("records") == [{"date": "20260101", "sessions": 12}]


@pytest.mark.parametrize("env", ["MEGATON_CREDS_PATH", "GOOGLE_APPLICATION_CREDENTIALS"])
def test_ga4_gsc_registry_routes_explicit_wif(wif_file, key_directory, monkeypatch, env):
    monkeypatch.setenv(env, str(wif_file))
    mc.reset_registry()
    instance = Mock()
    instance.properties.return_value = [{"id": "123"}]
    instance.sites.return_value = ["https://example.com/"]
    instance.use_property.return_value = instance
    constructor = Mock(return_value=instance)
    monkeypatch.setattr(mc.start, "Megaton", constructor)
    try:
        assert mc.get_megaton() is instance
        assert mc.get_ga4("123") is instance
        assert mc.get_gsc("https://example.com/") is instance
        constructor.assert_called_once_with(str(wif_file), headless=True)
        instance.search.use.assert_called_once_with("https://example.com/")
        instance.use_property.assert_called_once_with("123")
    finally:
        mc.reset_registry()


def test_wif_refresh_failure_stops_before_api_client(wif_file, loaded, monkeypatch):
    from google.analytics import data_v1beta
    loaded[0].refresh.side_effect = google.auth.exceptions.RefreshError("invalid_grant")
    factory = Mock()
    monkeypatch.setattr(data_v1beta, "BetaAnalyticsDataClient", factory)
    with pytest.raises(google.auth.exceptions.RefreshError, match="external_account refresh failed"):
        mc.query_ga4_with_credentials("123", "2026-01-01", "2026-01-31", ["date"],
                                      ["sessions"], credentials_path=str(wif_file))
    factory.assert_not_called()
