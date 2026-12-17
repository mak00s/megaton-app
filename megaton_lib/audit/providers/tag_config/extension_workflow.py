"""Guarded Reactor extension settings and development-library operations."""

from __future__ import annotations

import json
import re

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


def _require_no_other_revision(config, extension_id, members):
    if members:
        revisions = api._paginated_list(config, f"/extensions/{extension_id}/revisions")
        related = {extension_id, *(item["id"] for item in revisions)}
        _require(not (set(members) & related), "The library contains a revision of this extension")


def _operation(method, path, body):
    return {"method": method, "path": path, "body": body}


def _settings_operation(extension_id, settings):
    return _operation("PATCH", f"/extensions/{extension_id}", {"data": {
        "id": extension_id, "type": "extensions", "attributes": {"settings": settings},
    }})


def _revision_response_summary(response, *, before, requested_settings):
    """Record comparison results and typed metadata without storing settings or raw response fields."""
    resource = response.get("data") if isinstance(response, dict) else None
    if not isinstance(resource, dict):
        return {"resource_returned": False}
    raw_attributes = resource.get("attributes")
    raw_meta = resource.get("meta")
    attributes = raw_attributes if isinstance(raw_attributes, dict) else {}
    meta = raw_meta if isinstance(raw_meta, dict) else {}
    settings = attributes.get("settings")
    revision = attributes.get("revision_number")
    latest = meta.get("latest_revision_number")
    updated_at = attributes.get("updated_at")
    timestamp_pattern = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})"
    resource_id = resource.get("id")
    upgrade_id = meta.get("upgrade_extension_package_id")
    return {
        "resource_returned": True,
        "id": resource_id if isinstance(resource_id, str) and re.fullmatch(r"EX[0-9a-f]{32}", resource_id) else None,
        "revision_number": revision if type(revision) is int else None,
        "updated_at": updated_at if isinstance(updated_at, str) and re.fullmatch(timestamp_pattern, updated_at) else None,
        "meta": {
            "latest_revision_number": latest if type(latest) is int else None,
            "upgrade_extension_package_id": (
                upgrade_id if isinstance(upgrade_id, str) and re.fullmatch(r"EP[0-9a-f]{32}", upgrade_id) else None
            ),
        },
        "settings_returned_as_text": isinstance(settings, str),
        "settings_match_request": isinstance(settings, str) and settings == requested_settings,
        "settings_match_preflight": isinstance(settings, str) and settings == before["attributes"]["settings"],
    }


def apply_extension_settings(config, extension_id, settings, *, expected_settings, dry_run=True, record=None):
    """Save settings on an extension head and verify that its revision has not advanced."""
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    before = _head(config, extension_id)
    attributes = before["attributes"]
    _require(attributes["settings"] == expected_settings, "Extension settings differ from the expected text")
    _require(settings != expected_settings, "Extension settings are unchanged")
    operation = _settings_operation(extension_id, settings)
    result = {"operation": operation, "applied": False}
    if dry_run:
        return result

    stage = "extension settings save"
    if record is not None:
        record("sending", stage)
    response = api._reactor_patch(config, operation["path"], operation["body"], single_attempt=True)
    if record is not None:
        summary = _revision_response_summary(response, before=before, requested_settings=settings)
        record("extension_patch_response", {"stage": stage, **summary})
    saved = _head(config, extension_id)
    current = saved["attributes"]
    _require(saved["meta"]["latest_revision_number"] == before["meta"]["latest_revision_number"]
             and current["version"] == attributes["version"]
             and current.get("delegate_descriptor_id") == attributes.get("delegate_descriptor_id")
             and _relationship_id(saved, "extension_package") == _relationship_id(before, "extension_package"),
             "Extension identity or revision changed during settings save")
    _require(current["settings"] == settings, "Extension settings save readback differs from the requested text")
    result["applied"] = True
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
        "delegate_descriptor_id": attributes.get("delegate_descriptor_id"),
        "version": attributes["version"],
        "package": _relationship_id(origin, "extension_package"),
        "latest": origin["meta"]["latest_revision_number"],
        "rules": resources["rules"],
        "data_elements": resources["data_elements"],
        "extensions": sorted(item["id"] for item in _extension_members(config, library_id)),
    }


def plan_extension_library_update(config, *, extension_id, before, settings, rule_id=None):
    """Plan a settings save, library revision, optional rule detach and build."""
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    _require(settings != before["head"], "Extension settings are unchanged")
    library_id = before["library_id"]
    _require_no_other_revision(config, extension_id, before["extensions"])
    operations = [_settings_operation(extension_id, settings),
                  api.revise_library_extensions(config, library_id, [extension_id])["operation"]]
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

    apply_extension_settings(
        config, extension_id, settings, expected_settings=before["head"], dry_run=False, record=record,
    )
    saved = read_state()
    identity_keys = ("extension_name", "version", "package", "delegate_descriptor_id")
    library_keys = ("library_name", "environment_id", "library_updated_at", "rules", "data_elements", "extensions")
    _require(unchanged(saved, before, (*library_keys, *identity_keys, "latest")) and saved["head"] == settings,
             "Extension or library changed during settings save")

    record("sending", "revise extension in development library")
    revised = api.revise_library_extensions(config, library_id, [extension_id], dry_run=False)
    record("library_extension_revise_response", {"revised_count": revised["revised_count"]})
    attached = read_state()
    stable = (*identity_keys, "library_name", "environment_id", "data_elements", "head")
    added = set(attached["extensions"]) - set(before["extensions"])
    _require(len(added) == 1 and all(rid in attached["extensions"] for rid in before["extensions"])
             and attached["rules"] == before["rules"] and unchanged(attached, saved, stable)
             and attached["latest"] == before["latest"] + 1,
             "Unexpected library or extension state after revising the extension")
    revision_id, = added
    _require(revised["new_extension_ids"].count(revision_id) == 1 and revision_id != extension_id,
             "The reported extension revision differs from the library membership")
    expected_extensions = sorted([*before["extensions"], revision_id])
    _require(attached["extensions"] == expected_extensions, "Unexpected extension membership after revising")
    stable = (*stable, "latest", "head_updated_at")

    def verify_revision():
        stored = _get(config, f"/extensions/{revision_id}")
        _require(stored["id"] == revision_id and _relationship_id(stored, "origin") == extension_id
                 and stored["attributes"]["revision_number"] == attached["latest"]
                 and stored["attributes"]["settings"] == settings,
                 "Cannot verify the new fixed extension revision")

    verify_revision()
    record("extension_revision", revision_id)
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
        verify_revision()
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
