import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from megaton_lib.audit.providers.tag_config import extension_workflow as flow


BEFORE = '{ "text": "\\u0061" }'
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
                       "settings": BEFORE, "version": "1.0", "updated_at": "H1"},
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

    def patch(config, path, body):
        head["attributes"]["settings"] = body["data"]["attributes"]["settings"]
        head["attributes"]["updated_at"] = "H2"
        head["meta"]["latest_revision_number"] += 1

    api._reactor_patch.side_effect = patch
    api._reactor_post.side_effect = lambda config, path, body: members.append(revision)
    api.remove_library_resources.side_effect = lambda *args, **kwargs: resources["rules"].clear()
    monkeypatch.setattr(flow, "api", api)
    monkeypatch.setattr(flow, "wait_for_build_completion", Mock(return_value={"status": "succeeded"}))
    return SimpleNamespace(api=api, head=head, revision=revision, library=library, members=members, routes=routes)


def get_plan(config):
    before = flow.read_extension_library_state(config, "LB1", "EX1")
    return flow.plan_extension_library_update(config, extension_id="EX1", before=before, settings=AFTER, rule_id="RL1")


def test_revise_dry_run_preserves_serialized_settings(config, reactor):
    result = flow.revise_extension_settings(config, "EX1", AFTER, expected_settings=BEFORE)
    data = result["operation"]["body"]["data"]
    assert data["attributes"] == {"settings": AFTER}
    assert data["meta"] == {"action": "revise"}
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
        call._reactor_patch(config, "/extensions/EX1", plan["operations"][0]["body"]),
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
    reactor.api._reactor_patch.assert_called_once()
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
