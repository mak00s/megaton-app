import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from megaton_lib.audit.providers.tag_config import adobe_tags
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
        assert "meta" not in body["data"]
        head["attributes"]["settings"] = body["data"]["attributes"]["settings"]
        head["attributes"]["updated_at"] = "H2"
        return {"data": deepcopy(head)}

    def revise(config, library_id, origin_ids, *, dry_run=True):
        result = adobe_tags.revise_library_extensions(config, library_id, origin_ids)
        if not dry_run:
            assert json.loads(head["attributes"]["settings"]) == json.loads(AFTER)
            members.append(revision)
            head["meta"]["latest_revision_number"] += 1
            result.update(revised_count=1, new_extension_ids=[revision["id"]])
        return result

    api._reactor_patch.side_effect = patch
    api.revise_library_extensions.side_effect = revise
    api.remove_library_resources.side_effect = lambda *args, **kwargs: resources["rules"].clear()
    monkeypatch.setattr(flow, "api", api)
    monkeypatch.setattr(flow, "wait_for_build_completion", Mock(return_value={"status": "succeeded"}))
    return SimpleNamespace(api=api, head=head, revision=revision, library=library, members=members, routes=routes)


def get_plan(config):
    before = flow.read_extension_library_state(config, "LB1", "EX1")
    return flow.plan_extension_library_update(config, extension_id="EX1", before=before, settings=AFTER, rule_id="RL1")


def library_revise_calls(reactor):
    return [request for request in reactor.api.revise_library_extensions.call_args_list
            if request.kwargs.get("dry_run") is False]


def test_save_dry_run_preserves_serialized_settings(config, reactor):
    result = flow.apply_extension_settings(config, "EX1", AFTER, expected_settings=BEFORE)
    assert result["operation"]["body"]["data"] == {
        "id": "EX1", "type": "extensions", "attributes": {"settings": AFTER},
    }
    assert result["applied"] is False
    assert json.loads(BEFORE) == {"text": "a"}
    reactor.api._reactor_patch.assert_not_called()


def test_save_rejects_changed_values_before_write(config, reactor):
    with pytest.raises(RuntimeError, match="expected values"):
        flow.apply_extension_settings(config, "EX1", AFTER, expected_settings='{"text":"changed"}', dry_run=False)
    reactor.api._reactor_patch.assert_not_called()


@pytest.mark.parametrize("status", [200, 409])
def test_library_revision_uses_one_shared_post_without_conflict_recovery(config, monkeypatch, status):
    config.base_url = "https://reactor.example"
    response = Mock(status_code=status, text="response")
    response.json.return_value = {"data": [{"id": "EX5"}]}
    post = Mock(return_value=response)
    delete = Mock()
    monkeypatch.setattr(adobe_tags.requests, "post", post)
    monkeypatch.setattr(adobe_tags, "_get_auth_headers", Mock(return_value={}))
    monkeypatch.setattr(adobe_tags, "_reactor_delete", delete)
    plan = adobe_tags.revise_library_extensions(config, "LB1", ["EX1"])
    assert plan["operation"]["body"] == {"data": [{"id": "EX1", "type": "extensions", "meta": {"action": "revise"}}]}
    post.assert_not_called()
    if status == 200:
        result = adobe_tags.revise_library_extensions(config, "LB1", ["EX1"], dry_run=False)
        assert result["new_extension_ids"] == ["EX5"]
    else:
        with pytest.raises(RuntimeError, match="409"):
            adobe_tags.revise_library_extensions(config, "LB1", ["EX1"], dry_run=False)
    post.assert_called_once_with("https://reactor.example/libraries/LB1/relationships/extensions",
                                 headers={}, json=plan["operation"]["body"], timeout=30, allow_redirects=False)
    delete.assert_not_called()


@pytest.mark.parametrize("change", ["library_property", "library_state", "environment"])
def test_plan_rejects_unsuitable_scope(config, reactor, change):
    if change == "library_property":
        reactor.routes["/libraries/LB1/property"]["id"] = "PR2"
    if change == "library_state":
        reactor.library["attributes"]["state"] = "published"
    if change == "environment":
        reactor.routes["/libraries/LB1/environment"]["attributes"]["stage"] = "production"
    with pytest.raises(RuntimeError):
        get_plan(config)
    reactor.api._reactor_patch.assert_not_called()
    assert not library_revise_calls(reactor)


def test_rollout_write_order_and_readback(config, reactor):
    plan = get_plan(config)
    record = Mock()
    flow.apply_extension_library_update(config, plan, record=record)
    assert not record.mock_calls
    flow.apply_extension_library_update(config, plan, record=record, dry_run=False)
    names = {"_reactor_patch", "revise_library_extensions", "remove_library_resources", "build_library"}
    mutations = [op for op in reactor.api.mock_calls if op[0] in names
                 and (op[0] != "revise_library_extensions" or op.kwargs.get("dry_run") is False)]
    assert mutations == [
        call._reactor_patch(config, "/extensions/EX1", plan["operations"][0]["body"], single_attempt=True),
        call.revise_library_extensions(config, "LB1", ["EX1"], dry_run=False),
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
    assert not library_revise_calls(reactor)
    reactor.api.build_library.assert_not_called()


@pytest.mark.parametrize("change", ["settings", "origin"])
def test_rollout_stops_after_mismatched_revision(config, reactor, change):
    plan = get_plan(config)
    if change == "settings":
        reactor.revision["attributes"]["settings"] = '{"text":"different"}'
    else:
        reactor.revision["relationships"] = relationship("origin", "EX2")
    with pytest.raises(RuntimeError, match="fixed extension revision"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    reactor.api._reactor_patch.assert_called_once()
    assert len(library_revise_calls(reactor)) == 1
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()


@pytest.mark.parametrize("change", ["no_new_member", "no_increment", "conflict"])
def test_rollout_stops_on_unverified_library_revision(config, reactor, change):
    plan = get_plan(config)
    original = reactor.api.revise_library_extensions.side_effect

    def revise(cfg, library_id, ids, *, dry_run=True):
        if not dry_run and change == "conflict":
            raise RuntimeError("Reactor returned 409")
        result = original(cfg, library_id, ids, dry_run=dry_run)
        if not dry_run and change == "no_new_member":
            reactor.members.pop()
        if not dry_run and change == "no_increment":
            reactor.head["meta"]["latest_revision_number"] -= 1
        return result

    reactor.api.revise_library_extensions.side_effect = revise
    with pytest.raises(RuntimeError, match="after revising|409"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    assert len(library_revise_calls(reactor)) == 1
    reactor.api.remove_library_resources.assert_not_called()
    reactor.api.build_library.assert_not_called()


def test_rollout_rejects_replacement_before_revising(config, reactor):
    old = {"id": "EX4"}
    reactor.members.append(old)
    reactor.api._paginated_list.side_effect = lambda cfg, path: (
        reactor.members if path.endswith("/extensions") else [old, reactor.revision]
    )
    with pytest.raises(RuntimeError, match="contains a revision"):
        get_plan(config)
    reactor.api._reactor_patch.assert_not_called()
    assert not library_revise_calls(reactor)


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
        "settings_text_matches_request": False, "settings_text_matches_preflight": True,
    })
    reactor.api._reactor_patch.assert_called_once()
    assert not library_revise_calls(reactor)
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


@pytest.mark.parametrize("unexpected", ["different_settings", "revision_regressed", "not_head", "http_error"])
def test_rollout_stops_on_unexpected_settings_save(config, reactor, unexpected):
    plan = get_plan(config)

    def failed_save(*args, **kwargs):
        if unexpected == "different_settings":
            reactor.head["attributes"]["settings"] = '{"text":"different"}'
        if unexpected == "revision_regressed":
            reactor.head["meta"]["latest_revision_number"] -= 1
        if unexpected == "not_head":
            reactor.head["attributes"]["revision_number"] = 1
        if unexpected == "http_error":
            raise RuntimeError("Reactor rejected the settings PATCH")
        return {}

    reactor.api._reactor_patch.side_effect = failed_save
    with pytest.raises(RuntimeError):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    reactor.api._reactor_patch.assert_called_once()
    assert not library_revise_calls(reactor)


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


def test_rollout_accepts_normalized_settings_and_revision_advance_during_save(config, reactor):
    plan = get_plan(config)
    original_patch = reactor.api._reactor_patch.side_effect

    def normalized_save(*args, **kwargs):
        original_patch(*args, **kwargs)
        reactor.head["attributes"]["settings"] = '{"text":"b"}'
        reactor.head["meta"]["latest_revision_number"] = 5
        reactor.revision["attributes"]["revision_number"] = 6
        reactor.revision["attributes"]["settings"] = '{"text":"b"}'
        return {"data": deepcopy(reactor.head)}

    reactor.api._reactor_patch.side_effect = normalized_save
    record = Mock()
    flow.apply_extension_library_update(config, plan, record=record, dry_run=False)
    assert reactor.head["meta"]["latest_revision_number"] == 6
    summary = next(args[1] for args, _ in record.call_args_list if args[0] == "extension_patch_response")
    assert summary["settings_match_request"] and not summary["settings_text_matches_request"]
    record.assert_any_call("readback", "verified")


@pytest.mark.parametrize("different", ['{"a": true}', '{"a": [1, 2]}', '{"a": 2}', '{"a":1,"a":1}', '{"a":NaN}'])
def test_settings_comparison_rejects_value_changes_or_invalid_json(different):
    assert flow._settings_match('{"a": 1.0, "b": "\u0061"}', '{"b":"a","a":1}')
    assert not flow._settings_match('{"a": 1}', different)


@pytest.fixture
def saved_revision(reactor):
    reactor.head["attributes"]["settings"] = '{"text":"b"}'
    reactor.head["meta"]["latest_revision_number"] = 5
    reactor.revision["attributes"]["settings"] = '{"text":"b"}'
    reactor.revision["relationships"].update(relationship("property", "PR1"),
                                            **relationship("extension_package", "EP1"))
    return reactor


@pytest.mark.parametrize(("strategy", "revision_number", "target"), [
    ("attach", 5, {"id": "EX5", "type": "extensions"}),
    ("revise", 6, {"id": "EX1", "type": "extensions", "meta": {"action": "revise"}}),
])
def test_plan_saved_extension_is_read_only(config, saved_revision, strategy, revision_number, target):
    plan = flow.plan_saved_extension_library_update(
        config, library_id="LB1", extension_id="EX1", expected_settings=AFTER,
        saved_revision_id="EX5", strategy=strategy, rule_id="RL1",
    )
    assert plan["expected_library_revision_number"] == revision_number
    assert [op["method"] for op in plan["operations"]] == ["POST", "DELETE", "POST"]
    assert plan["operations"][0]["body"] == {"data": [target]}
    assert plan["verified_saved_revision"]["origin_id"] == "EX1"
    with pytest.raises(RuntimeError, match="read-only"):
        flow.apply_extension_library_update(config, plan, record=Mock(), dry_run=False)
    saved_revision.api._reactor_patch.assert_not_called()
    assert not library_revise_calls(saved_revision)


@pytest.mark.parametrize("change", ["origin", "revision", "settings"])
def test_saved_plan_rejects_drift_in_fixed_revision(config, saved_revision, change):
    fixed = saved_revision.revision
    if change == "origin":
        fixed["relationships"]["origin"] = {"data": {"id": "EX2"}}
    if change == "revision":
        fixed["attributes"]["revision_number"] = 4
    if change == "settings":
        fixed["attributes"]["settings"] = '{"text":"different"}'
    with pytest.raises(RuntimeError, match="Fixed extension revision"):
        flow.plan_saved_extension_library_update(
            config, library_id="LB1", extension_id="EX1", expected_settings=AFTER,
            saved_revision_id="EX5", strategy="attach", rule_id="RL1",
        )
    saved_revision.api._reactor_patch.assert_not_called()
    assert not library_revise_calls(saved_revision)
