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


def _require_no_other_revision(config, extension_id, members, *, allowed=None):
    other_members = set(members) - {allowed}
    if not other_members:
        return
    revisions = api._paginated_list(config, f"/extensions/{extension_id}/revisions")
    related = {extension_id, *(item["id"] for item in revisions)}
    _require(not (other_members & related), "The library contains another revision of this extension")


def _operation(method, path, body):
    return {"method": method, "path": path, "body": body}


def _settings_operation(extension_id, settings, *, descriptor=None):
    attributes = {"settings": settings}
    if descriptor is not None:
        attributes["delegate_descriptor_id"] = descriptor
    return _operation("PATCH", f"/extensions/{extension_id}", {"data": {
        "id": extension_id, "type": "extensions", "attributes": attributes,
    }})


def _revise_operation(extension_id):
    return _operation("PATCH", f"/extensions/{extension_id}", {"data": {
        "id": extension_id, "type": "extensions", "meta": {"action": "revise"},
    }})


def _fallback_operation(extension_id, settings, descriptor, enabled):
    if not enabled:
        return None
    _require(isinstance(descriptor, str) and bool(descriptor.strip()),
             "The current extension has no delegate descriptor for the settings fallback")
    return _settings_operation(extension_id, settings, descriptor=descriptor)


def _attach_operation(library_id, revision_id):
    return _operation("POST", f"/libraries/{library_id}/relationships/extensions",
                      {"data": [{"id": revision_id, "type": "extensions"}]})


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


def revise_extension_settings(
    config, extension_id, settings, *, expected_settings, dry_run=True, record=None,
    allow_descriptor_fallback=False,
):
    """Save and verify extension settings before creating and verifying a fixed revision.

    Settings are serialized JSON strings. The supplied text is sent as-is.
    The optional fallback is sent once after a successful settings PATCH whose
    readback still contains the exact original settings under the original revision.
    An optional ``record(stage, details)`` callback receives sanitized PATCH responses.
    """
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    before = _head(config, extension_id)
    attributes = before["attributes"]
    _require(attributes["settings"] == expected_settings, "Extension settings differ from the expected text")
    if settings == expected_settings:
        raise ValueError("Extension settings are unchanged")
    descriptor = attributes.get("delegate_descriptor_id")
    save = _settings_operation(extension_id, settings)
    revise = _revise_operation(extension_id)
    fallback = _fallback_operation(extension_id, settings, descriptor, allow_descriptor_fallback)
    result = {"operations": [save, revise], "settings_fallback": fallback, "revision_id": None}
    if dry_run:
        return result

    def patch_and_read(operation, stage):
        if record is not None:
            record("sending", stage)
        response = api._reactor_patch(config, operation["path"], operation["body"], single_attempt=True)
        if record is not None:
            summary = _revision_response_summary(response, before=before, requested_settings=settings)
            record("extension_patch_response", {"stage": stage, **summary})
        return _head(config, extension_id)

    def verify_head(resource, latest, message):
        current = resource["attributes"]
        _require(resource["meta"]["latest_revision_number"] == latest
                 and current["version"] == attributes["version"]
                 and current.get("delegate_descriptor_id") == descriptor
                 and _relationship_id(resource, "extension_package") == _relationship_id(before, "extension_package"),
                 message)

    original_latest = before["meta"]["latest_revision_number"]
    saved = patch_and_read(save, "extension settings save")
    verify_head(saved, original_latest, "Extension identity or revision changed during settings save")
    if saved["attributes"]["settings"] == expected_settings and fallback is not None:
        saved = patch_and_read(fallback, "extension settings save with delegate descriptor")
        verify_head(saved, original_latest, "Extension identity or revision changed during settings fallback")
    _require(saved["attributes"]["settings"] == settings,
             "Extension settings save readback differs from the requested text")

    revision_number = original_latest + 1
    after = patch_and_read(revise, "extension head revise")
    verify_head(after, revision_number, "Extension head readback differs from the requested revision")
    _require(after["attributes"]["settings"] == settings,
             "Extension head settings changed while creating the revision")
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
        "delegate_descriptor_id": attributes.get("delegate_descriptor_id"),
        "version": attributes["version"],
        "package": _relationship_id(origin, "extension_package"),
        "latest": origin["meta"]["latest_revision_number"],
        "rules": resources["rules"],
        "data_elements": resources["data_elements"],
        "extensions": sorted(item["id"] for item in _extension_members(config, library_id)),
    }


def plan_extension_library_update(
    config, *, extension_id, before, settings, rule_id=None, allow_descriptor_fallback=False,
):
    """Plan a settings revision, attachment, optional rule detach and build."""
    if not isinstance(settings, str) or not isinstance(json.loads(settings), dict):
        raise ValueError("Extension settings must be a serialized JSON object")
    _require(settings != before["head"], "Extension settings are unchanged")
    library_id = before["library_id"]
    _require_no_other_revision(config, extension_id, before["extensions"])
    operations = [_settings_operation(extension_id, settings), _revise_operation(extension_id),
                  _attach_operation(library_id, "<verified_new_revision_id>")]
    if rule_id is not None:
        matches = [item for item in before["rules"] if item["origin_id"] == rule_id]
        _require(len(matches) == 1, "Expected exactly one attached revision of the rule")
        operations.append(_operation("DELETE", f"/libraries/{library_id}/relationships/rules",
                                     {"data": [{"type": "rules", "id": matches[0]["id"]}]}))
    operations.append(_operation("POST", f"/libraries/{library_id}/builds",
                                 {"data": {"type": "builds", "attributes": {}}}))
    fallback = _fallback_operation(extension_id, settings, before.get("delegate_descriptor_id"),
                                   allow_descriptor_fallback)
    return {"property_id": config.property_id, "extension_id": extension_id, "before": before,
            "rule_id": rule_id, "operations": operations, "settings_fallback": fallback}


def apply_extension_library_update(config, plan, *, record, dry_run=True):
    """Verify a reviewed rollout and optionally run it. Stop on the first mismatch."""
    before = plan["before"]
    library_id = before["library_id"]
    extension_id = plan["extension_id"]
    rule_id = plan["rule_id"]
    settings = plan["operations"][0]["body"]["data"]["attributes"]["settings"]
    allow_descriptor_fallback = plan.get("settings_fallback") is not None
    current = read_extension_library_state(config, library_id, extension_id)
    _require(plan_extension_library_update(config, extension_id=extension_id, before=current, settings=settings,
                                           rule_id=rule_id, allow_descriptor_fallback=allow_descriptor_fallback) == plan,
             "Current state or operations differ from the reviewed plan")
    if dry_run:
        return

    def read_state():
        return read_extension_library_state(config, library_id, extension_id)

    def unchanged(actual, expected, keys):
        return all(actual[key] == expected[key] for key in keys)

    revised = revise_extension_settings(
        config, extension_id, settings, expected_settings=before["head"], dry_run=False, record=record,
        allow_descriptor_fallback=allow_descriptor_fallback,
    )
    revision_id = revised["revision_id"]
    record("extension_revision", revision_id)
    after = read_state()
    identity_keys = ("extension_name", "version", "package", "delegate_descriptor_id")
    head_keys = ("head", "latest", "head_updated_at", *identity_keys)
    library_keys = ("library_name", "environment_id", "library_updated_at", "rules", "data_elements", "extensions")
    _require(unchanged(after, before, library_keys) and after["head"] == settings
             and after["latest"] == before["latest"] + 1
             and unchanged(after, before, identity_keys),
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
                                     [plan["operations"][3]["body"]["data"][0]["id"]], dry_run=False)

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
