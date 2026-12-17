import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from megaton_lib.audit.providers.tag_config import extension_workflow as flow


BEFORE = '{ "text": "\\u0061" }'
DESCRIPTOR = "sample::extensionConfiguration::config"
AFTER = '{ "text": "b" }'


def relationship(name, resource_id):
    return {name: {"data": {"id": resource_id}}}


@pytest.fixture
def config():
    return SimpleNamespace(property_id="PR1")


@pytest.fixture
def reactor(monkeypatch):
    """Simulate the readback separately from each mutation response."""
    head = {
        "id": "EX1",
        "attributes": {"name": "sample", "enabled": True, "revision_number": 0,
                       "settings": BEFORE, "version": "1.0", "updated_at": "H1",
                       "delegate_descriptor_id": DESCRIPTOR},
        "relationships": {**relationship("property", "PR1"), **relationship("extension_package", "EP1")},
        "meta": {"latest_revision_number": 4},
    }
    revision = {
        "id": "EX5",
        "attributes": {"revision_number": 5, "settings": AFTER},
        "relationships": relationship("origin", "EX1"),
    }
    library = {"id": "LB1", "attributes": {"name": "example", "state": "development", "updated_at": "L1"}}
    resources = {"rules": [{"id": "RL2", "name": "example rule", "origin_id": "RL1"}], "data_elements": []}
    members = [{"id": "EXother"}]
    routes = {
        "/extensions/EX1": head,
        "/extensions/EX5": revision,
        "/libraries/LB1": library,
        "/libraries/LB1/property": {"id": "PR1"},
        "/libraries/LB1/environment": {"id": "EN1", "attributes": {"stage": "development"}},
        "/rules/RL1": {"id": "RL1", "attributes": {}},
    }
    lists = {
        "/extensions/EX1/revisions": [revision],
        "/libraries/LB1/extensions": members,
        "/builds/BL1/extensions": members,
        "/builds/BL1/rules": resources["rules"],
    }
    api = Mock()
    api._reactor_get.side_effect = lambda config, path: {"data": deepcopy(routes[path])}
    api._paginated_list.side_effect = lambda config, path: lists[path][:]
    api.list_library_resources.side_effect = lambda *args: {name: rows[:] for name, rows in resources.items()}
    api.build_library.return_value = {"id": "BL1"}

    def patch(config, path, body, *, single_attempt):
        assert single_attempt
        data = body["data"]
        if "attributes" in data:
            head["attributes"]["settings"] = data["attributes"]["settings"]
            head["attributes"]["updated_at"] = "H2"
        else:
            assert data["meta"] == {"action": "revise"}
            head["meta"]["latest_revision_number"] += 1
        return {"data": deepcopy(head)}

    api._reactor_patch.side_effect = patch
    api._reactor_post.side_effect = lambda config, path, body: members.append(revision)
    api.remove_library_resources.side_effect = lambda *args, **kwargs: resources["rules"].clear()
    monkeypatch.setattr(flow, "api", api)
    monkeypatch.setattr(flow, "wait_for_build_completion", Mock(return_value={"status": "succeeded"}))
    return SimpleNamespace(api=api, head=head, revision=revision, library=library, members=members, routes=routes)


def get_plan(config, *, allow_descriptor_fallback=False):
    before = flow.read_extension_library_state(config, "LB1", "EX1")
    return flow.plan_extension_library_update(config, extension_id="EX1", before=before, settings=AFTER, rule_id="RL1",
                                              allow_descriptor_fallback=allow_descriptor_fallback)


def test_revise_dry_run_preserves_serialized_settings(config, reactor):
    result = flow.revise_extension_settings(config, "EX1", AFTER, expected_settings=BEFORE)
    save, revise = [operation["body"]["data"] for operation in result["operations"]]
    assert save == {"id": "EX1", "type": "extensions", "attributes": {"settings": AFTER}}
    assert revise == {"id": "EX1", "type": "extensions", "meta": {"action": "revise"}}
    assert result["settings_fallback"] is None
    assert result["revision_id"] is None
    assert json.loads(BEFORE) == {"text": "a"}
    reactor.api._reactor_patch.assert_not_called()


def test_revise_rejects_format_drift_before_write(config, reactor):
    with pytest.raises(RuntimeError, match="expected text"):
        flow.revise_extension_settings(config, "EX1", AFTER, expected_settings=BEFORE + " ", dry_run=False)
    reactor.api._reactor_patch.assert_not_called()


def test_attach_dry_run_and_idempotence(config, reactor):
    planned = flow.add_library_extension_revision(config, "LB1", "EX5", extension_id="EX1")
    assert planned["operation"]["body"]["data"] == [{"id": "EX5", "type": "extensions"}]
    reactor.api._reactor_post.assert_not_called()
    reactor.members.append(reactor.revision)
    assert not flow.add_library_extension_revision(config, "LB1", "EX5", extension_id="EX1", dry_run=False)["added"]
    reactor.api._reactor_post.assert_not_called()


@pytest.mark.parametrize("change", ["library_property", "library_state", "environment", "origin", "other_revision", "head"])
def test_attach_rejects_unsuitable_revision_or_scope(config, reactor, change):
    if change == "library_property":
        reactor.routes["/libraries/LB1/property"]["id"] = "PR2"
    if change == "library_state":
        reactor.library["attributes"]["state"] = "published"
    if change == "environment":
        reactor.routes["/libraries/LB1/environment"]["attributes"]["stage"] = "production"
    if change == "origin":
        reactor.revision["relationships"] = relationship("origin", "EX2")
    if change == "other_revision":
        old = {"id": "EX4"}
        reactor.members.append(old)
        reactor.api._paginated_list.side_effect = lambda cfg, path: (
            reactor.members if path.endswith("/extensions") else [old, reactor.revision]
        )
    revision_id = "EX1" if change == "head" else "EX5"
    with pytest.raises(RuntimeError):
        flow.add_library_extension_revision(config, "LB1", revision_id, extension_id="EX1", dry_run=False)
    reactor.api._reactor_post.assert_not_called()


def test_rollout_write_order_and_readback(config, reactor):
    plan = get_plan(config)
    record = Mock()
    flow.apply_extension_library_update(config, plan, record=record)
    assert not record.mock_calls
    flow.apply_extension_library_update(config, plan, record=record, dry_run=False)
    names = {"_reactor_patch", "_reactor_post", "remove_library_resources", "build_library"}
    assert [op for op in reactor.api.mock_calls if op[0] in names] == [
        call._reactor_patch(config, "/extensions/EX1", plan["operations"][0]["body"], single_attempt=True),
        call._reactor_patch(config, "/extensions/EX1", plan["operations"][1]["body"], single_attempt=True),
        call._reactor_post(config, "/libraries/LB1/relationships/extensions",
                           {"data": [{"type": "extensions", "id": "EX5"}]}),
        call.remove_library_resources(config, "LB1", "rules", ["RL2"], dry_run=False),
        call.build_library(config, "LB1"),
    ]
    assert [member["id"] for member in reactor.members] == ["EXother", "EX5"]
    record.assert_any_call("readback", "verified")


def test_rollout_stops_before_any_mutation_on_drift(config, reactor):
    plan = get_plan(config)
    reactor.head["attributes"]["updated_at"] = "different"
    with pytest.raises(RuntimeError, match="reviewed plan"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    reactor.api._reactor_patch.assert_not_called()
    reactor.api._reactor_post.assert_not_called()
    reactor.api.build_library.assert_not_called()


def test_rollout_stops_after_mismatched_revision(config, reactor):
    plan = get_plan(config)
    reactor.revision["attributes"]["settings"] = AFTER + " "
    with pytest.raises(RuntimeError, match="fixed extension revision"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    assert reactor.api._reactor_patch.call_count == 2
    reactor.api._reactor_post.assert_not_called()
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()


def test_rollout_stops_after_unverified_attachment(config, reactor):
    plan = get_plan(config)
    reactor.api._reactor_post.side_effect = None
    with pytest.raises(RuntimeError, match="extension readback"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    reactor.api._reactor_post.assert_called_once()
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()


def test_rollout_rejects_replacement_before_revising(config, reactor):
    old = {"id": "EX4"}
    reactor.members.append(old)
    reactor.api._paginated_list.side_effect = lambda cfg, path: (
        reactor.members if path.endswith("/extensions") else [old, reactor.revision]
    )
    with pytest.raises(RuntimeError, match="another revision"):
        get_plan(config)
    reactor.api._reactor_patch.assert_not_called()
    reactor.api._reactor_post.assert_not_called()


def test_rollout_records_noop_patch_response_before_readback_failure(config, reactor):
    plan = get_plan(config)
    record = Mock()
    reactor.api._reactor_patch.side_effect = None
    reactor.api._reactor_patch.return_value = {"data": {
        "id": "EX" + "a" * 32,
        "attributes": {"revision_number": 0, "updated_at": "2026-01-02T03:04:05.000Z",
                       "settings": BEFORE, "private_field": "unrelated-value"},
        "meta": {"latest_revision_number": 4, "private_field": "unrelated-value"},
    }}
    with pytest.raises(RuntimeError, match="settings save readback"):
        flow.apply_extension_library_update(config, plan, record=record, dry_run=False)
    record.assert_any_call("extension_patch_response", {
        "stage": "extension settings save", "resource_returned": True,
        "id": "EX" + "a" * 32, "revision_number": 0,
        "updated_at": "2026-01-02T03:04:05.000Z",
        "meta": {"latest_revision_number": 4, "upgrade_extension_package_id": None},
        "settings_returned_as_text": True, "settings_match_request": False, "settings_match_preflight": True,
    })
    reactor.api._reactor_patch.assert_called_once()
    reactor.api._reactor_post.assert_not_called()
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()


@pytest.mark.parametrize("response", [{}, [], {"data": []}])
def test_revision_response_summary_handles_missing_resource(response, reactor):
    assert flow._revision_response_summary(
        response, before=reactor.head, requested_settings=AFTER,
    ) == {"resource_returned": False}


def test_revision_response_summary_omits_raw_settings_and_untyped_metadata(reactor):
    response = {"data": {
        "id": "untyped-id",
        "attributes": {"settings": AFTER, "updated_at": "untyped-time", "revision_number": True},
        "meta": {"latest_revision_number": "untyped-revision", "upgrade_extension_package_id": "untyped-package"},
    }}
    summary = flow._revision_response_summary(response, before=reactor.head, requested_settings=AFTER)
    assert summary["settings_match_request"] and not summary["settings_match_preflight"]
    assert summary["id"] is None and summary["updated_at"] is None and summary["revision_number"] is None
    assert summary["meta"] == {"latest_revision_number": None, "upgrade_extension_package_id": None}
    assert BEFORE not in json.dumps(summary) and AFTER not in json.dumps(summary)


def test_reviewed_fallback_can_save_only_after_noop(config, reactor):
    plan = get_plan(config, allow_descriptor_fallback=True)
    save, revise, *_ = plan["operations"]
    fallback = plan["settings_fallback"]
    assert len(plan["operations"]) == 5
    assert fallback["body"]["data"]["attributes"] == {"settings": AFTER, "delegate_descriptor_id": DESCRIPTOR}
    patch = reactor.api._reactor_patch
    existing_side_effect = patch.side_effect

    def ignore_first_save(cfg, path, body, *, single_attempt):
        if body == save["body"]:
            return {"data": deepcopy(reactor.head)}
        return existing_side_effect(cfg, path, body, single_attempt=single_attempt)

    patch.side_effect = ignore_first_save
    record = Mock()
    flow.apply_extension_library_update(config, plan, record=record, dry_run=False)
    assert [request.args[2] for request in patch.call_args_list] == [
        save["body"], fallback["body"], revise["body"],
    ]
    response_stages = [args[1]["stage"] for args, _ in record.call_args_list if args[0] == "extension_patch_response"]
    assert response_stages == ["extension settings save", "extension settings save with delegate descriptor",
                               "extension head revise"]


@pytest.mark.parametrize("unexpected", ["different_settings", "revision_advanced", "not_head", "http_error"])
def test_fallback_stops_on_unexpected_first_save(config, reactor, unexpected):
    plan = get_plan(config, allow_descriptor_fallback=True)

    def failed_save(*args, **kwargs):
        if unexpected == "different_settings":
            reactor.head["attributes"]["settings"] = AFTER + " "
        if unexpected == "revision_advanced":
            reactor.head["meta"]["latest_revision_number"] += 1
        if unexpected == "not_head":
            reactor.head["attributes"]["revision_number"] = 1
        if unexpected == "http_error":
            raise RuntimeError("Reactor rejected the settings PATCH")
        return {}

    reactor.api._reactor_patch.side_effect = failed_save
    with pytest.raises(RuntimeError):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    reactor.api._reactor_patch.assert_called_once()
    reactor.api._reactor_post.assert_not_called()


def test_failed_fallback_is_attempted_only_once(config, reactor):
    plan = get_plan(config, allow_descriptor_fallback=True)
    reactor.api._reactor_patch.side_effect = None
    reactor.api._reactor_patch.return_value = {}
    with pytest.raises(RuntimeError, match="settings save readback"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    assert reactor.api._reactor_patch.call_count == 2
    reactor.api._reactor_post.assert_not_called()


def test_fallback_is_unused_when_first_save_works(config, reactor):
    plan = get_plan(config, allow_descriptor_fallback=True)
    flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    assert reactor.api._reactor_patch.call_count == 2
    assert all(request.args[2] != plan["settings_fallback"]["body"]
               for request in reactor.api._reactor_patch.call_args_list)


def test_single_attempt_patch_does_not_retry_404(config, monkeypatch):
    request = Mock(return_value=SimpleNamespace(status_code=404, text="not found"))
    retry = Mock(return_value=True)
    monkeypatch.setattr(flow.api.requests, "request", request)
    monkeypatch.setattr(flow.api, "_get_auth_headers", Mock(return_value={}))
    monkeypatch.setattr(flow.api, "_should_retry_404", retry)
    config.base_url = "https://reactor.example"
    with pytest.raises(RuntimeError, match="404"):
        flow.api._reactor_patch(config, "/extensions/EX1", {}, single_attempt=True)
    request.assert_called_once()
    assert request.call_args.kwargs["allow_redirects"] is False
    retry.assert_not_called()


def test_rollout_stops_if_revise_returns_without_increment(config, reactor):
    plan = get_plan(config)
    save_patch = reactor.api._reactor_patch.side_effect

    def ignore_revise(cfg, path, body, *, single_attempt):
        if "meta" in body["data"]:
            return {"data": deepcopy(reactor.head)}
        return save_patch(cfg, path, body, single_attempt=single_attempt)

    reactor.api._reactor_patch.side_effect = ignore_revise
    with pytest.raises(RuntimeError, match="requested revision"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    assert reactor.head["attributes"]["settings"] == AFTER
    assert reactor.head["meta"]["latest_revision_number"] == 4
    assert reactor.api._reactor_patch.call_count == 2
    reactor.api._reactor_post.assert_not_called()
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()
