"""Guarded Reactor extension settings and development-library operations."""

from __future__ import annotations

import json

from . import adobe_tags as api
from .build_workflow import wait_for_build_completion


def _require(condition, message):
    if not condition:
        raise RuntimeError(message)


def _relationship_id(resource, name):
    return (resource.get("relationships", {}).get(name, {}).get("data") or {}).get("id")


def _get(config, path):
    return api._reactor_get(config, path)["data"]


def _head(config, extension_id):
    resource = _get(config, f"/extensions/{extension_id}")
    attributes = resource["attributes"]
    _require(resource["id"] == extension_id
             and _relationship_id(resource, "property") == config.property_id
             and attributes["revision_number"] == 0 and attributes["enabled"] is True
             and not attributes.get("deleted_at"), "Expected an enabled extension head in the configured property")
    return resource


def _development_library(config, library_id):
    path = f"/libraries/{library_id}"
    library = _get(config, path)
    attributes = library["attributes"]
    _require(library["id"] == library_id and attributes["state"] == "development"
             and not attributes.get("published_at")
             and _get(config, path + "/property")["id"] == config.property_id,
             "Expected an unpublished development library in the configured property")
    environment = _get(config, path + "/environment")
    _require(environment and environment["attributes"]["stage"] == "development",
             "The library must be assigned to a development environment")
    return library, environment


def _extension_members(config, library_id):
    return api._paginated_list(config, f"/libraries/{library_id}/extensions")


def _require_no_other_revision(config, extension_id, members, *, allowed=None):
    other_members = set(members) - {allowed}
    if not other_members:
        return
    revisions = api._paginated_list(config, f"/extensions/{extension_id}/revisions")
    related = {extension_id, *(item["id"] for item in revisions)}
    _require(not (other_members & related), "The library contains another revision of this extension")


def _operation(method, path, body):
    return {"method": method, "path": path, "body": body}


def _revise_operation(extension_id, settings):
    return _operation("PATCH", f"/extensions/{extension_id}", {"data": {
        "id": extension_id, "type": "extensions", "meta": {"action": "revise"},
        "attributes": {"settings": settings},
    }})


def _attach_operation(library_id, revision_id):
    return _operation("POST", f"/libraries/{library_id}/relationships/extensions",
                      {"data": [{"id": revision_id, "type": "extensions"}]})


def revise_extension_settings(config, extension_id, settings, *, expected_settings, dry_run=True):
    """Review or revise settings on an enabled extension head in the configured property.

    Settings are serialized JSON strings. The supplied text is sent as-is.
    Successful writes verify the head and the newly created fixed revision.
    """
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    before = _head(config, extension_id)
    _require(before["attributes"]["settings"] == expected_settings, "Extension settings differ from the expected text")
    operation = _revise_operation(extension_id, settings)
    result = {"operation": operation, "revision_id": None}
    if settings == expected_settings:
        raise ValueError("Extension settings are unchanged")
    if dry_run:
        return result
    api._reactor_patch(config, operation["path"], operation["body"])
    after = _head(config, extension_id)
    revision_number = before["meta"]["latest_revision_number"] + 1
    _require(after["attributes"]["settings"] == settings
             and after["meta"]["latest_revision_number"] == revision_number
             and after["attributes"]["version"] == before["attributes"]["version"]
             and _relationship_id(after, "extension_package") == _relationship_id(before, "extension_package"),
             "Extension head readback differs from the requested revision")
    revisions = api._paginated_list(config, f"/extensions/{extension_id}/revisions")
    candidates = [item for item in revisions if item["id"] != extension_id
                  and item["attributes"]["revision_number"] == revision_number]
    _require(len(candidates) == 1 and _relationship_id(candidates[0], "origin") == extension_id
             and candidates[0]["attributes"]["settings"] == settings,
             "Cannot verify the new fixed extension revision")
    result["revision_id"] = candidates[0]["id"]
    return result


def add_library_extension_revision(config, library_id, revision_id, *, extension_id, dry_run=True):
    """Attach a fixed extension revision, preserving all existing relationships.

    An already attached revision is a no-op. Replacing a different revision
    of the same extension requires a separate operation.
    """
    _development_library(config, library_id)
    _head(config, extension_id)
    revision = _get(config, f"/extensions/{revision_id}")
    _require(revision["id"] == revision_id and revision_id != extension_id
             and revision["attributes"]["revision_number"] > 0
             and not revision["attributes"].get("deleted_at")
             and _relationship_id(revision, "origin") == extension_id,
             "Expected a fixed revision of the extension in the configured property")
    members = _extension_members(config, library_id)
    ids = {item["id"] for item in members}
    operation = _attach_operation(library_id, revision_id)
    result = {"operation": operation, "added": False}
    _require_no_other_revision(config, extension_id, ids, allowed=revision_id)
    if revision_id in ids or dry_run:
        return result
    api._reactor_post(config, operation["path"], operation["body"])
    actual = [item["id"] for item in _extension_members(config, library_id)]
    _require(sorted(actual) == sorted(ids | {revision_id}), "Library extension readback differs from the requested membership")
    result["added"] = True
    return result


def read_extension_library_state(config, library_id, extension_id):
    """Read the state needed to review an extension rollout to Development."""
    library, environment = _development_library(config, library_id)
    origin = _head(config, extension_id)
    attributes = origin["attributes"]
    resources = api.list_library_resources(config, library_id)
    return {
        "library_id": library_id,
        "library_name": library["attributes"]["name"],
        "library_updated_at": library["attributes"]["updated_at"],
        "environment_id": environment["id"],
        "head": attributes["settings"],
        "head_updated_at": attributes["updated_at"],
        "extension_name": attributes["name"],
        "version": attributes["version"],
        "package": _relationship_id(origin, "extension_package"),
        "latest": origin["meta"]["latest_revision_number"],
        "rules": resources["rules"],
        "data_elements": resources["data_elements"],
        "extensions": sorted(item["id"] for item in _extension_members(config, library_id)),
    }


def plan_extension_library_update(config, *, extension_id, before, settings, rule_id=None):
    """Plan a settings revision, attachment, optional rule detach and build."""
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    _require(settings != before["head"], "Extension settings are unchanged")
    library_id = before["library_id"]
    _require_no_other_revision(config, extension_id, before["extensions"])
    operations = [_revise_operation(extension_id, settings),
                  _attach_operation(library_id, "<verified_new_revision_id>")]
    if rule_id is not None:
        matches = [item for item in before["rules"] if item["origin_id"] == rule_id]
        _require(len(matches) == 1, "Expected exactly one attached revision of the rule")
        operations.append(_operation("DELETE", f"/libraries/{library_id}/relationships/rules",
                                     {"data": [{"type": "rules", "id": matches[0]["id"]}]}))
    operations.append(_operation("POST", f"/libraries/{library_id}/builds",
                                 {"data": {"type": "builds", "attributes": {}}}))
    return {"property_id": config.property_id, "extension_id": extension_id, "before": before,
            "rule_id": rule_id, "operations": operations}


def apply_extension_library_update(config, plan, *, record, dry_run=True):
    """Verify a reviewed rollout and optionally run it. Stop on the first mismatch."""
    before = plan["before"]
    library_id = before["library_id"]
    extension_id = plan["extension_id"]
    rule_id = plan["rule_id"]
    settings = plan["operations"][0]["body"]["data"]["attributes"]["settings"]
    current = read_extension_library_state(config, library_id, extension_id)
    _require(plan_extension_library_update(config, extension_id=extension_id, before=current,
                                           settings=settings, rule_id=rule_id) == plan,
             "Current state or operations differ from the reviewed plan")
    if dry_run:
        return

    def read_state():
        return read_extension_library_state(config, library_id, extension_id)

    def unchanged(actual, expected, keys):
        return all(actual[key] == expected[key] for key in keys)

    record("sending", "extension head revise")
    revised = revise_extension_settings(config, extension_id, settings, expected_settings=before["head"], dry_run=False)
    revision_id = revised["revision_id"]
    record("extension_revision", revision_id)
    after = read_state()
    head_keys = ("head", "latest", "head_updated_at", "extension_name", "version", "package")
    library_keys = ("library_name", "environment_id", "library_updated_at", "rules", "data_elements", "extensions")
    _require(unchanged(after, before, library_keys) and after["head"] == settings
             and after["latest"] == before["latest"] + 1
             and unchanged(after, before, ("extension_name", "version", "package")),
             "Extension or library changed during the rollout")
    record("sending", "attach verified revision")
    add_library_extension_revision(config, library_id, revision_id, extension_id=extension_id, dry_run=False)
    expected_extensions = sorted(set(before["extensions"]) | {revision_id})
    attached = read_state()
    stable = (*head_keys, "library_name", "environment_id", "data_elements")
    _require(attached["extensions"] == expected_extensions and attached["rules"] == before["rules"]
             and unchanged(attached, after, stable), "Unexpected library state after attaching the extension")
    expected_rules = before["rules"]
    if rule_id is not None:
        expected_rules = [item for item in expected_rules if item["origin_id"] != rule_id]
        record("sending", "remove only the rule relationship")
        api.remove_library_resources(config, library_id, "rules",
                                     [plan["operations"][2]["body"]["data"][0]["id"]], dry_run=False)

    def verify():
        state = read_state()
        _require(state["extensions"] == expected_extensions and state["rules"] == expected_rules
                 and unchanged(state, attached, stable), "Library or head readback differs from the plan")
        stored = _get(config, f"/extensions/{revision_id}")
        _require(stored["attributes"]["settings"] == settings, "Fixed revision settings differ from the plan")
        if rule_id is not None:
            rule = _get(config, f"/rules/{rule_id}")
            _require(rule["id"] == rule_id and not rule["attributes"].get("deleted_at"), "Cannot verify the original rule")

    verify()
    record("sending", "development build")
    build = api.build_library(config, library_id)
    record("build", build)
    result = wait_for_build_completion(config, build["id"])
    record("build_result", result)
    _require(result["status"] == "succeeded", "Development build did not succeed")
    verify()
    built_extensions = api._paginated_list(config, f"/builds/{build['id']}/extensions")
    _require(sum(item["id"] == revision_id for item in built_extensions) == 1, "Built extension differs from the plan")
    if rule_id is not None:
        built_rules = api._paginated_list(config, f"/builds/{build['id']}/rules")
        _require(all(item["id"] != rule_id and _relationship_id(item, "origin") != rule_id for item in built_rules),
                 "The detached rule is present in the build")
    record("readback", "verified")
