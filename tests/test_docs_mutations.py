from copy import deepcopy
import json
from unittest.mock import Mock

import pytest

from megaton_lib.docs_client import DocsClient, DocsEditError
from megaton_lib import docs_mutations as m
from megaton_lib import docs_mutate as cli


def paragraph(text, *, style="NORMAL_TEXT", bullet=False, bold=False):
    return {"paragraph": {"paragraphStyle": {"namedStyleType": style},
                           **({"bullet": {"listId": "list1"}} if bullet else {}),
                           "elements": [{"textRun": {"content": text + "\n", "textStyle": {"bold": bold}}}]}}


def table(values, *, styled=False):
    rows = []
    for r, values_row in enumerate(values):
        rows.append({"tableCells": [
            {"content": [paragraph(v, bold=styled and r in {0, len(values) - 1})],
             "tableCellStyle": {"backgroundColor": m._color("#e8eaed")} if styled and r in {0, len(values) - 1} else {}}
            for v in values_row]})
    return {"table": {"rows": len(values), "columns": len(values[0]), "tableRows": rows, "tableStyle": {}}}


def document(blocks=None, *, revision="r1", tab="t.0", images=None):
    blocks = deepcopy(blocks or [paragraph("Title", style="HEADING_1"), paragraph("Analysis"), paragraph("")])

    def index(block, start):
        block["startIndex"] = start
        if "paragraph" in block:
            for element in block["paragraph"]["elements"]:
                element["startIndex"] = start
                start += m.utf16_length(element["textRun"]["content"]) if "textRun" in element else 1
                element["endIndex"] = start
        else:
            start += 1
            for row in block["table"]["tableRows"]:
                row["startIndex"] = start
                start += 1
                for cell in row["tableCells"]:
                    cell["startIndex"] = start
                    start += 1
                    for p in cell["content"]:
                        start = index(p, start)
                    cell["endIndex"] = start
                row["endIndex"] = start
            start += 1
        block["endIndex"] = start
        return start
    cursor = 1
    for block in blocks:
        cursor = index(block, cursor)
    return {"documentId": "doc1", "revisionId": revision, "tabs": [{
        "tabProperties": {"tabId": tab}, "documentTab": {"body": {"content": blocks}, "inlineObjects": images or {}}}]}


def client_with(*snapshots, revisions=()):
    service = Mock()
    api = service.documents.return_value
    api.get.return_value.execute.side_effect = snapshots
    api.batchUpdate.return_value.execute.side_effect = [
        {"writeControl": {"requiredRevisionId": r}, "replies": []} for r in revisions]
    return DocsClient(service), api


def plan_for(ops, doc=None):
    return m.plan_mutations(doc or document(), operations=ops, concurrency="strict")


def insert_op():
    return m.insert_paragraphs_after_anchor(m.paragraph_anchor("Title"),
        [{"text": "Comment", "paragraph_style": {"namedStyleType": "HEADING_2"}}, {"text": "😀 finding", "bullet": True}], operation_id="comments")


def apply(client, plan, tmp_path, **kwargs):
    return client.apply_mutation_plan(plan, apply=True, approved_digest=plan.digest,
                                     receipt_path=tmp_path / "receipt.json", **kwargs)


@pytest.mark.parametrize("kind", ["insert_paragraphs", "insert_image", "insert_table", "move_paragraphs"])
@pytest.mark.parametrize("position", ["before", "after"])
def test_table_start_rejected_during_plan(kind, position):
    d = document([paragraph("Source"), paragraph("Before table"), table([["x"]]), paragraph("")])
    anchor = ({"kind": "table", "fingerprint": m.get_normalized_outline(d)[2]["fingerprint"]}
              if position == "before" else m.paragraph_anchor("Before table"))
    op = {"id": "bad", "operation": kind, "anchor": anchor, "position": position}
    if kind == "move_paragraphs":
        op.update(anchor=m.paragraph_anchor("Source"), destination=anchor)
    client, api = client_with(d)
    with pytest.raises(DocsEditError, match='table start.*position="before"'):
        client.plan_mutations("doc1", operations=[op], concurrency="strict")
    api.batchUpdate.assert_not_called()


@pytest.mark.parametrize("kind", ["insert_paragraphs", "replace_paragraphs"])
def test_new_text_resets_full_mask_including_empty_paragraph(kind):
    op = {"id": "new", "operation": kind, "anchor": m.paragraph_anchor("Title"),
          "paragraphs": [{"text": "new", "text_style": {"bold": True}}, ""]}
    p = plan_for([op]).to_dict()
    requests = m._compile(p["stages"][0], document(), "t.0", "write")
    styles = [r["updateTextStyle"] for r in requests if "updateTextStyle" in r]
    assert [r["textStyle"] for r in styles] == [{"bold": True}, {}]
    assert all(set(r["fields"].split(",")) == m.TEXT_FIELDS for r in styles)
    assert styles[1]["range"]["endIndex"] - styles[1]["range"]["startIndex"] == 1


@pytest.mark.parametrize("extra", [
    {"link": {"url": "https://example.com"}}, {"fontSize": {"magnitude": 18, "unit": "PT"}},
    {"foregroundColor": m._color("#ff0000")}, {"backgroundColor": m._color("#ff0000")},
    {"weightedFontFamily": {"fontFamily": "Arial"}}, {"smallCaps": True}, {"baselineOffset": "SUPERSCRIPT"},
])
def test_reset_verification_rejects_inherited_fields(extra):
    block = paragraph("new")
    block["paragraph"]["elements"][0]["textRun"]["textStyle"].update(extra)
    if "link" in extra:
        block["paragraph"]["elements"][0]["textRun"]["content"] = "new"
        block["paragraph"]["elements"].append({"textRun": {"content": "\n", "textStyle": {}}})
    actual = m.get_normalized_outline(document([block, paragraph("")]))[0]
    expected = m._paragraph("new")
    assert not m._node_matches(expected, actual, {})
    expected["text_style"].update(extra)
    assert m._node_matches(expected, actual, {})
    expected["text_style"] = {}
    expected["text_style_mode"] = "patch"
    assert m._node_matches(expected, actual, {})


def test_reset_verifies_newline_and_accepts_default_false():
    expected = m._paragraph("")
    block = paragraph("")
    actual = m.get_normalized_outline(document([block]))[0]
    assert m._node_matches(expected, actual, {})
    block["paragraph"]["elements"][0]["textRun"]["textStyle"]["link"] = {"url": "https://example.com"}
    actual = m.get_normalized_outline(document([block]))[0]
    assert not m._node_matches(expected, actual, {})


def test_api_normalized_color_font_and_newline_link():
    expected = m._paragraph({'text': 'Linked', 'text_style': {
        'weightedFontFamily': {'fontFamily': 'Arial'}, 'link': {'url': 'https://example.com'},
        'foregroundColor': {'color': {'rgbColor': {'red': 0.1}}}}})
    actual = {'kind': 'paragraph', 'text': 'Linked\n', 'bullet': False,
              'paragraph_style': {'namedStyleType': 'NORMAL_TEXT'},
              'inherited_text_style': {'weightedFontFamily': {'fontFamily': 'Arial', 'weight': 400}},
              'runs': [{'text': 'Linked', 'style': {'link': {'url': 'https://example.com'},
                        'foregroundColor': {'color': {'rgbColor': {'red': 26 / 255}}}}},
                       {'text': '\n', 'style': {'foregroundColor': {'color': {'rgbColor': {'red': 26 / 255}}}}}]}
    assert m._node_matches(expected, actual, {})
    actual['inherited_text_style']['weightedFontFamily']['fontFamily'] = 'Courier New'
    assert not m._node_matches(expected, actual, {})
    actual['inherited_text_style']['weightedFontFamily']['fontFamily'] = 'Arial'
    actual['runs'][0]['style']['foregroundColor']['color']['rgbColor']['red'] = 27 / 255
    assert not m._node_matches(expected, actual, {})


def test_named_style_defaults_are_read_from_selected_tab():
    d = document()
    d['tabs'][0]['documentTab']['namedStyles'] = {'styles': [
        {'namedStyleType': 'NORMAL_TEXT', 'textStyle': {'weightedFontFamily': {'fontFamily': 'Arial'}}}]}
    assert m.get_normalized_outline(d)[0]['inherited_text_style']['weightedFontFamily']['fontFamily'] == 'Arial'


def test_existing_style_patch_keeps_link_and_uses_only_requested_mask():
    block = paragraph("Title")
    block["paragraph"]["elements"][0]["textRun"]["textStyle"]["link"] = {"url": "https://example.com"}
    d = document([block, paragraph("")])
    op = {"id": "bold", "operation": "style_paragraph", "anchor": m.paragraph_anchor("Title"),
          "text_style": {"bold": True}}
    p = plan_for([op], d).to_dict()
    requests = m._compile(p["stages"][0], d, "t.0", "write")
    update = next(r["updateTextStyle"] for r in requests if "updateTextStyle" in r)
    assert update["fields"] == "bold"
    block["paragraph"]["elements"][0]["textRun"]["textStyle"]["bold"] = True
    actual = m.get_normalized_outline(document([block, paragraph("")]))[0]
    assert m._node_matches(p["after"][0], actual, {})


def test_inherited_style_readback_does_not_report_verified(tmp_path):
    plan = plan_for([insert_op()])
    block = paragraph("Comment", style="HEADING_2")
    block["paragraph"]["elements"][0]["textRun"]["textStyle"]["link"] = {"url": "https://example.com"}
    after = document([paragraph("Title", style="HEADING_1"), block, paragraph("😀 finding", bullet=True),
                      paragraph("Analysis"), paragraph("")], revision="r2")
    client, api = client_with(document(), document(), after, revisions=["r2"])
    result = apply(client, plan, tmp_path)
    assert not result["verified"]
    assert not result["ok"]
    assert api.batchUpdate.call_count == 1


def test_move_resets_destination_and_keeps_source_style():
    block = paragraph("Source")
    block["paragraph"]["paragraphStyle"]["direction"] = "LEFT_TO_RIGHT"
    style = {"fontSize": {"magnitude": 18, "unit": "PT"}, "link": {"url": "https://example.com"}}
    block["paragraph"]["elements"][0]["textRun"]["textStyle"] = style
    d = document([block, paragraph("Target"), paragraph("")])
    op = m.move_paragraph_block(m.paragraph_anchor("Source"), m.paragraph_anchor("Source"),
                                m.paragraph_anchor("Target"), operation_id="move")
    p = plan_for([op], d).to_dict()
    requests = m._compile(p["stages"][0], d, "t.0", "write")
    update = next(r["updateTextStyle"] for r in requests if "updateTextStyle" in r)
    assert update["textStyle"] == style
    assert set(update["fields"].split(",")) == m.TEXT_FIELDS
    assert p["after"][1]["text_style_mode"] == "reset"
    paragraph_update = next(r["updateParagraphStyle"] for r in requests if "updateParagraphStyle" in r)
    assert paragraph_update["paragraphStyle"]["direction"] == "LEFT_TO_RIGHT"


@pytest.mark.parametrize("error", [DocsEditError("Anchor must be unique."), RuntimeError("SECRET BODY")])
def test_cli_exposes_only_safe_validation_messages(tmp_path, monkeypatch, capsys, error):
    monkeypatch.setattr(DocsClient, "from_oauth_file", Mock(side_effect=error))
    assert cli.main(["--token", "unused", "--expected-email", "test@example.com", "get", "doc1",
                     "--output", str(tmp_path / "snapshot.json")]) == 1
    output = capsys.readouterr().out
    result = json.loads(output)
    if isinstance(error, DocsEditError):
        assert result["message"] == str(error)
    else:
        assert "message" not in result
        assert "SECRET BODY" not in output


def test_plan_is_deterministic_and_preview_writes_nothing(tmp_path):
    plan = plan_for([insert_op()])
    assert m.DocsMutationPlan.from_dict(plan.to_dict()) == plan
    client, api = client_with()
    assert client.apply_mutation_plan(plan)["write_status"] == "not_started"
    api.get.assert_not_called()
    api.batchUpdate.assert_not_called()
    assert not list(tmp_path.iterdir())
    with pytest.raises(DocsEditError):
        client.apply_mutation_plan(plan, apply=True, approved_digest="bad", receipt_path=tmp_path / "r")


@pytest.mark.parametrize("count", [0, 2])
def test_anchor_must_be_unique(count):
    d = document([*[paragraph("Title") for _ in range(count)], paragraph("")])
    with pytest.raises(DocsEditError, match="anchor match"):
        plan_for([insert_op()], d)


def test_nested_tabs_require_id_and_requests_use_selected_tab():
    d = document(tab="t.outer")
    child = document(tab="t.child")["tabs"][0]
    d["tabs"][0]["childTabs"] = [child]
    with pytest.raises(DocsEditError, match="tab_id"):
        plan_for([insert_op()], d)
    p = m.plan_mutations(d, operations=[insert_op()], tab_id="t.child", concurrency="strict").to_dict()
    reqs = m._compile(p["stages"][0], d, "t.child", "write")
    for req in reqs:
        value = next(iter(req.values()))
        assert value.get("range", value.get("location"))["tabId"] == "t.child"


def test_apply_paragraphs_bullets_and_utf16(tmp_path):
    plan = plan_for([insert_op()])
    after = document([paragraph("Title", style="HEADING_1"), paragraph("Comment", style="HEADING_2"),
                      paragraph("😀 finding", bullet=True), paragraph("Analysis"), paragraph("")], revision="r2")
    client, api = client_with(document(), document(), after, revisions=["r2"])
    result = apply(client, plan, tmp_path)
    assert result["ok"] and result["verified"]
    assert result["operations"] == [{"operation_id": "comments", "verified": True}]
    requests = api.batchUpdate.call_args.kwargs["body"]["requests"]
    assert requests[0]["insertText"]["text"] == "Comment\n😀 finding\n"
    bullet = next(r["createParagraphBullets"] for r in requests if "createParagraphBullets" in r)
    assert bullet["range"]["endIndex"] - bullet["range"]["startIndex"] == 11
    assert api.batchUpdate.call_args.kwargs["body"]["writeControl"] == {"requiredRevisionId": "r1"}
    api.batchUpdate.return_value.execute.assert_called_once_with(num_retries=0)
    assert (tmp_path / "receipt.json").stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("change", ["revision", "plan", "image"])
def test_stale_inputs_rejected_before_writes(tmp_path, change):
    d = document()
    plan = plan_for([insert_op()])
    if change == "revision":
        d["revisionId"] = "changed"
    elif change == "plan":
        value = plan.to_dict()
        value["stages"][0]["at"] = 0
        with pytest.raises(DocsEditError, match="digest"):
            m.DocsMutationPlan.from_dict(value)
        return
    else:
        from PIL import Image
        path = tmp_path / "chart.png"
        Image.new("RGB", (10, 10)).save(path)
        plan = plan_for([m.insert_image_after_anchor(m.paragraph_anchor("Title"), path,
                                                     width_pt=10, height_pt=10, operation_id="chart")])
        Image.new("RGB", (20, 20)).save(path)
    client, api = client_with(d)
    with pytest.raises(DocsEditError, match="changed"):
        apply(client, plan, tmp_path)
    api.batchUpdate.assert_not_called()


def test_unknown_write_never_retries_or_leaks(tmp_path):
    plan = plan_for([insert_op()])
    client, api = client_with(document(), document())
    api.batchUpdate.return_value.execute.side_effect = TimeoutError("secret token and private document")
    result = apply(client, plan, tmp_path)
    assert not result["ok"] and result["write_status"] == "unknown"
    api.batchUpdate.return_value.execute.assert_called_once_with(num_retries=0)
    assert "secret" not in json.dumps(result)
    with pytest.raises(FileExistsError):
        client2, _ = client_with(document())
        apply(client2, plan, tmp_path)


@pytest.mark.parametrize("mutate", ["text", "style", "bullet", "outside", "revision"])
def test_readback_mismatch_stops(tmp_path, mutate):
    plan = plan_for([insert_op()])
    after = document([paragraph("Title", style="HEADING_1"), paragraph("Comment", style="HEADING_2"),
                      paragraph("😀 finding", bullet=True), paragraph("Analysis"), paragraph("")], revision="r2")
    blocks = after["tabs"][0]["documentTab"]["body"]["content"]
    if mutate == "style":
        blocks[1]["paragraph"]["paragraphStyle"]["namedStyleType"] = "NORMAL_TEXT"
    elif mutate == "bullet":
        del blocks[2]["paragraph"]["bullet"]
    elif mutate == "revision":
        after["revisionId"] = "collaborator"
    else:
        blocks[3 if mutate == "outside" else 1]["paragraph"]["elements"][0]["textRun"]["content"] = "changed\n"
    client, api = client_with(document(), document(), after, revisions=["r2"])
    result = apply(client, plan, tmp_path)
    assert not result["ok"] and not result["verified"]
    assert result["write_status"] == "partial"
    assert api.batchUpdate.call_count == 1


def test_table_6x6_reindexes_values_and_styles(tmp_path):
    values = [[f"{r}😀{c}" for c in range(6)] for r in range(6)]
    plan = plan_for([m.insert_table_after_anchor(m.paragraph_anchor("Title"), values, operation_id="metrics",
                                               header_rows=[0], total_rows=[5])])
    snapshots = []
    for rev, vals, styled in [("r2", [[""] * 6 for _ in range(6)], False), ("r3", values, False), ("r4", values, True)]:
        snapshots.append(document([paragraph("Title", style="HEADING_1"), paragraph(""), table(vals, styled=styled),
                                   paragraph("Analysis"), paragraph("")], revision=rev))
    client, api = client_with(document(), document(), *snapshots, revisions=["r2", "r3", "r4"])
    result = apply(client, plan, tmp_path)
    assert result["ok"], result
    calls = api.batchUpdate.call_args_list
    values_requests = calls[1].kwargs["body"]["requests"]
    indices = [r["insertText"]["location"]["index"] for r in values_requests]
    assert len(indices) == 36 and indices == sorted(indices, reverse=True)
    assert all(c.kwargs["body"]["writeControl"] == {"requiredRevisionId": r} for c, r in zip(calls, ["r1", "r2", "r3"]))
    styles = calls[2].kwargs["body"]["requests"]
    assert len([r for r in styles if "updateTableCellStyle" in r]) == 12
    text_styles = [r["updateTextStyle"] for r in styles if "updateTextStyle" in r]
    assert len(text_styles) >= 36
    assert all(set(r["fields"].split(",")) == m.TEXT_FIELDS for r in text_styles)


def test_remove_bullets_and_style():
    d = document([paragraph("Title", bullet=True), paragraph("")])
    op = {"id": "style", "operation": "style_paragraph", "anchor": m.paragraph_anchor("Title"),
          "bullet": False, "text_style": {"bold": True}}
    p = plan_for([op], d).to_dict()
    reqs = m._compile(p["stages"][0], d, "t.0", "write")
    assert any("deleteParagraphBullets" in r for r in reqs)
    assert not any("createParagraphBullets" in r for r in reqs)


def test_move_keeps_analysis_and_uses_utf16_indices():
    d = document([paragraph("Heading"), paragraph("😀 Analysis"), paragraph("Destination"), paragraph("")])
    op = m.move_paragraph_block(m.paragraph_anchor("😀 Analysis"), m.paragraph_anchor("😀 Analysis"),
                                m.paragraph_anchor("Destination"), operation_id="move")
    p = plan_for([op], d).to_dict()
    assert [n["text"] for n in p["after"]] == ["Heading\n", "Destination\n", "😀 Analysis\n", "\n"]
    reqs = m._compile(p["stages"][0], d, "t.0", "write")
    assert reqs[1]["insertText"]["location"]["index"] == 21


def test_inline_image_id_position_and_size_verified(tmp_path):
    from PIL import Image
    path = tmp_path / "chart.png"
    Image.new("RGB", (10, 10)).save(path)
    plan = plan_for([m.insert_image_after_anchor(m.paragraph_anchor("Title"), path,
                                                 width_pt=30, height_pt=20, operation_id="chart")])
    image = paragraph("")
    image["paragraph"]["elements"].insert(0, {"inlineObjectElement": {"inlineObjectId": "image1"}})
    props = {"image1": {"inlineObjectProperties": {"embeddedObject": {"size": {
        "width": {"magnitude": 30, "unit": "PT"}, "height": {"magnitude": 20, "unit": "PT"}}}}}}
    after = document([paragraph("Title", style="HEADING_1"), image, paragraph("Analysis"), paragraph("")], revision="r2", images=props)
    client, api = client_with(document(), document(), after)
    api.batchUpdate.return_value.execute.side_effect = None
    api.batchUpdate.return_value.execute.return_value = {"writeControl": {"requiredRevisionId": "r2"},
                                                       "replies": [{"insertInlineImage": {"objectId": "image1"}}]}
    stager = Mock()
    stager.stage.return_value = "https://example.test/image.png"
    result = apply(client, plan, tmp_path, image_stager=stager)
    assert result["ok"] and result["objects"] == {"chart": "image1"}
    stager.cleanup.assert_called_once()
    verify_client, _ = client_with(after)
    assert verify_client.verify_mutation_plan(plan, receipt=result)["verified"]
    assert m.find_inline_object_after_heading(after, m.paragraph_anchor("Title")) == {"kind": "image", "object_id": "image1"}
    bad = deepcopy(after)
    bad["tabs"][0]["documentTab"]["inlineObjects"]["image1"]["inlineObjectProperties"]["embeddedObject"]["size"]["width"]["magnitude"] = 99
    verify_client, _ = client_with(bad)
    assert not verify_client.verify_mutation_plan(plan, receipt=result)["verified"]


def test_cli_preview_no_auth_no_body_stdout(tmp_path, monkeypatch, capsys):
    plan = plan_for([insert_op()])
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan.preview()))
    auth = Mock(side_effect=AssertionError("must not authenticate"))
    monkeypatch.setattr(cli.DocsClient, "from_oauth_file", auth)
    assert cli.main(["--token", "missing", "--expected-email", "a@b.test", "apply", "--plan", str(path)]) == 0
    output = capsys.readouterr().out
    assert "finding" not in output and "Analysis" not in output
    auth.assert_not_called()


@pytest.mark.parametrize("mode", [[], ["--concurrency", "strict"]])
def test_cli_get_multitab_and_plan_private_files(tmp_path, monkeypatch, capsys, mode):
    d = document()
    d["tabs"].append(document(tab="t.second")["tabs"][0])
    client, api = client_with(d, d)
    monkeypatch.setattr(cli.DocsClient, "from_oauth_file", Mock(return_value=client))
    prefix = ["--token", "token", "--expected-email", "a@b.test"]
    output = tmp_path / "snapshot.json"
    assert cli.main([*prefix, "get", "doc1", "--output", str(output)]) == 0
    assert len(json.loads(output.read_text())["document"]["tabs"]) == 2
    assert "Analysis" not in capsys.readouterr().out
    ops = tmp_path / "ops.json"
    ops.write_text(json.dumps([insert_op()]))
    saved = tmp_path / "plan.json"
    assert cli.main([*prefix, "plan", "doc1", "--tab-id", "t.0", "--operations", str(ops),
                     "--output", str(saved), *mode]) == 0
    assert "finding" not in capsys.readouterr().out
    assert saved.stat().st_mode & 0o777 == 0o600
    payload = json.loads(saved.read_text())["plan"]
    if mode:
        assert payload == m.plan_mutations(d, operations=[insert_op()], tab_id="t.0",
                                           concurrency="strict").to_dict()
    else:
        assert payload["concurrency"] == "scoped"
    api.batchUpdate.assert_not_called()


def test_cli_apply_and_verify_use_receipt(tmp_path, monkeypatch, capsys):
    plan = plan_for([insert_op()])
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan.preview()))
    receipt = tmp_path / "receipt.json"
    receipt.write_text(json.dumps({"test": "receipt"}))
    client = Mock()
    client.apply_mutation_plan.return_value = {"ok": True, "verified": True}
    client.verify_mutation_plan.return_value = {"ok": False, "verified": False}
    monkeypatch.setattr(cli.DocsClient, "from_oauth_file", Mock(return_value=client))
    prefix = ["--token", "token", "--expected-email", "a@b.test"]
    assert cli.main([*prefix, "apply", "--plan", str(path), "--apply", "--approved-digest", plan.digest,
                     "--receipt", str(receipt)]) == 0
    client.apply_mutation_plan.assert_called_once_with(plan, apply=True, approved_digest=plan.digest,
                                                       receipt_path=receipt, image_stager=None)
    assert cli.main([*prefix, "verify", "--plan", str(path), "--receipt", str(receipt)]) == 1
    client.verify_mutation_plan.assert_called_once_with(plan, receipt={"test": "receipt"})
    capsys.readouterr()


def test_schema_requests_are_valid_google_field_names():
    from googleapiclient.discovery_cache import get_static_doc
    schemas = json.loads(get_static_doc("docs", "v1"))["schemas"]
    values = [["a", "b"], ["c", "d"]]
    p = plan_for([m.insert_table_after_anchor(m.paragraph_anchor("Title"), values, operation_id="table",
                                             column_widths_pt=[60, 90], header_rows=[0])]).to_dict()
    d = document([paragraph("Title", style="HEADING_1"), paragraph(""), table(values), paragraph("Analysis"), paragraph("")])
    for req in m._compile(p["stages"][0], d, "t.0", "styles"):
        kind, fields = next(iter(req.items()))
        schema = schemas["Request"]["properties"][kind]["$ref"]
        assert set(fields) <= set(schemas[schema]["properties"])


def test_child_tab_edits_do_not_mark_parent_changed(tmp_path):
    original = document(tab="t.parent")
    original["tabs"][0]["childTabs"] = [document()["tabs"][0]]
    plan = m.plan_mutations(original, operations=[insert_op()], tab_id="t.0", concurrency="strict")
    after = deepcopy(original)
    after["revisionId"] = "r2"
    after["tabs"][0]["childTabs"] = [document([paragraph("Title", style="HEADING_1"),
        paragraph("Comment", style="HEADING_2"), paragraph("😀 finding", bullet=True),
        paragraph("Analysis"), paragraph("")])["tabs"][0]]
    client, _ = client_with(original, original, after, revisions=["r2"])
    assert apply(client, plan, tmp_path)["verified"]


def test_existing_table_row_styles_preserve_values():
    d = document([paragraph("Title"), table([["Name", "Value"], ["x", "1"]]), paragraph("")])
    t = m.get_normalized_outline(d)[1]
    op = m.style_table_rows({"kind": "table", "fingerprint": t["fingerprint"]}, [0], operation_id="header",
                             cell_style={"backgroundColor": m._color("#ffffff")}, text_style={"bold": True}, alignment="CENTER")
    p = plan_for([op], d).to_dict()
    requests = m._compile(p["stages"][0], d, "t.0", "write")
    assert not any("insertText" in r or "deleteContentRange" in r for r in requests)
    assert len([r for r in requests if "updateTableCellStyle" in r]) == 2
    assert all(r["updateTextStyle"]["fields"] == "bold" for r in requests if "updateTextStyle" in r)


def test_text_replace_utf16_and_deletion():
    d = document([paragraph("😀 value here"), paragraph("")])
    p = plan_for([m.replace_text(m.paragraph_anchor("😀 value here"), "value", "", operation_id="delete")], d).to_dict()
    request = m._compile(p["stages"][0], d, "t.0", "write")[0]
    assert request["deleteContentRange"]["range"] == {"tabId": "t.0", "startIndex": 4, "endIndex": 9}
    assert p["after"][0]["text"] == "😀  here\n"


LABEL_STYLE = {"bold": True}
LINK_STYLE = {"italic": True, "underline": True, "link": {"url": "https://example.com/report"}}


def mixed_document(link_text="old", *, revision="r1", label_style=None, link_style=None, tail_style=None):
    block = paragraph("")
    block["paragraph"]["elements"] = [
        {"textRun": {"content": "😀 Label: ", "textStyle": LABEL_STYLE if label_style is None else label_style}},
        {"textRun": {"content": link_text, "textStyle": LINK_STYLE if link_style is None else link_style}},
        {"textRun": {"content": " remains.\n", "textStyle": {} if tail_style is None else tail_style}},
    ]
    return document([block], revision=revision)


def mixed_replace(match="old", text="new 😀"):
    return m.replace_text(m.paragraph_anchor("😀 Label: old remains."), match, text, operation_id="replace")


def test_replace_rejects_empty_match_during_planning():
    with pytest.raises(DocsEditError, match="nonempty match; use insert_text"):
        plan_for([mixed_replace("")], mixed_document())


@pytest.mark.parametrize("readback_style, verified", [
    ({"underline": True}, True),
    ({"underline": True, "italic": True, "fontSize": {"magnitude": 14, "unit": "PT"}}, True),
    ({"underline": True, "italic": False}, False),
    ({"underline": True, "fontSize": {"magnitude": 10, "unit": "PT"}}, False),
])
def test_mixed_replace_preserves_inherited_named_style(tmp_path, readback_style, verified):
    def heading(text, style, revision):
        snapshot = mixed_document(text, link_style=style, revision=revision)
        tab = snapshot["tabs"][0]["documentTab"]
        tab["body"]["content"][0]["paragraph"]["paragraphStyle"]["namedStyleType"] = "HEADING_2"
        tab["namedStyles"] = {"styles": [
            {"namedStyleType": "NORMAL_TEXT", "textStyle": {"fontSize": {"magnitude": 10, "unit": "PT"}}},
            {"namedStyleType": "HEADING_2", "textStyle": {
                "italic": True, "fontSize": {"magnitude": 14, "unit": "PT"}}},
        ]}
        return snapshot

    original = heading("old", {"underline": True}, "r1")
    plan = plan_for([mixed_replace()], original)
    preview = plan.preview()["plan"]["after"][0]
    assert preview["runs"][1] == {"text": "new 😀", "style": {"underline": True}}
    assert preview["inherited_text_style"] == {"italic": True, "fontSize": {"magnitude": 14, "unit": "PT"}}
    after = heading("new 😀", readback_style, "r2")
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, plan, tmp_path)
    assert receipt["verified"] is verified
    if not verified:
        assert receipt["mismatches"] == ["block:0:paragraph_mismatch"]
    style_request = api.batchUpdate.call_args.kwargs["body"]["requests"][1]["updateTextStyle"]
    assert style_request["textStyle"] == {"underline": True}
    assert {"italic", "fontSize"} <= set(style_request["fields"].split(","))


def test_mixed_replacement_previews_and_applies_same_link_and_styles(tmp_path):
    original = mixed_document()
    plan = plan_for([mixed_replace()], original)
    assert plan.preview()["plan"]["after"][0]["runs"] == [
        {"text": "😀 Label: ", "style": LABEL_STYLE},
        {"text": "new 😀", "style": LINK_STYLE},
        {"text": " remains.\n", "style": {}},
    ]
    client, api = client_with(original, original, mixed_document("new 😀", revision="r2"), revisions=["r2"])
    assert apply(client, plan, tmp_path)["verified"] is True
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r1"}
    insertion, clear, restore, deletion = body["requests"]
    assert insertion["insertText"] == {"location": {"tabId": "t.0", "index": 11}, "text": "new 😀"}
    inserted_range = {"tabId": "t.0", "startIndex": 11, "endIndex": 17}
    assert clear["updateTextStyle"]["range"] == restore["updateTextStyle"]["range"] == inserted_range
    assert clear["updateTextStyle"]["textStyle"] == {"italic": True, "underline": True}
    assert restore["updateTextStyle"]["textStyle"] == LINK_STYLE
    assert set(clear["updateTextStyle"]["fields"].split(",")) == m.TEXT_FIELDS
    assert deletion["deleteContentRange"]["range"] == {"tabId": "t.0", "startIndex": 17, "endIndex": 20}
    api.batchUpdate.return_value.execute.assert_called_once_with(num_retries=0)


@pytest.mark.parametrize("match", ["Label: old", "old remains"])
def test_replace_rejects_cross_run_match(match):
    with pytest.raises(DocsEditError, match="single text run"):
        plan_for([mixed_replace(match)], mixed_document())


def test_replace_clears_inherited_link_on_plain_replacement():
    original = mixed_document()
    plan = plan_for([mixed_replace(" remains.", " stays.")], original).to_dict()
    requests = m._compile(plan["stages"][0], original, "t.0", "write")
    style = requests[1]["updateTextStyle"]
    assert style["textStyle"] == {}
    assert "link" in style["fields"].split(",")


def test_replace_inside_link_preserves_surrounding_link_text():
    original = mixed_document("the old copy")
    op = m.replace_text(m.paragraph_anchor("😀 Label: the old copy remains."),
                        "old", "new", operation_id="replace")
    payload = plan_for([op], original).to_dict()
    assert payload["after"][0]["runs"][1] == {"text": "the new copy", "style": LINK_STYLE}


def test_replace_rejects_internal_link_on_target_run():
    original = mixed_document(link_style={"link": {"heading": {"id": "heading1", "tabId": "t.0"}}})
    with pytest.raises(DocsEditError, match="unsupported style fields or link type"):
        plan_for([mixed_replace()], original)


def test_replacing_new_linked_paragraph_keeps_newline_unlinked():
    insert = m.insert_paragraphs_after_anchor(m.paragraph_anchor("Title"),
        [{"text": "old", "text_style": LINK_STYLE}], operation_id="insert")
    replace = m.replace_text(m.paragraph_anchor("old"), "old", "new", operation_id="replace")
    payload = plan_for([insert, replace]).to_dict()
    assert payload["after"][1]["runs"] == [
        {"text": "new", "style": LINK_STYLE},
        {"text": "\n", "style": {"italic": True, "underline": True}},
    ]


@pytest.mark.parametrize("changed_styles", [
    {"link_style": {"italic": True, "underline": True}},
    {"link_style": {**LINK_STYLE, "link": {"url": "https://example.com/other"}}},
    {"label_style": {}},
    {"tail_style": {"link": LINK_STYLE["link"]}},
])
def test_mixed_replace_readback_rejects_style_and_link_drift(tmp_path, changed_styles):
    original = mixed_document()
    plan = plan_for([mixed_replace()], original)
    after = mixed_document("new 😀", revision="r2", **changed_styles)
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, plan, tmp_path)
    assert receipt["verified"] is False
    assert receipt["mismatches"] == ["block:0:paragraph_mismatch"]
    api.batchUpdate.assert_called_once()


def test_mixed_replace_stale_revision_never_writes(tmp_path):
    plan = plan_for([mixed_replace()], mixed_document())
    client, api = client_with(mixed_document(revision="r2"))
    with pytest.raises(DocsEditError, match="plan and review again"):
        apply(client, plan, tmp_path)
    api.batchUpdate.assert_not_called()
    assert not (tmp_path / "receipt.json").exists()


def cell_table(text="😀 old copy", *, link=LINK_STYLE):
    block = table([["Key", "Value"], ["Entry", ""]], styled=True)
    rows = block["table"]["tableRows"]
    cell = rows[1]["tableCells"][1]["content"][0]
    cell["paragraph"]["elements"] = [
        {"textRun": {"content": "😀 ", "textStyle": LABEL_STYLE}},
        {"textRun": {"content": text.removeprefix("😀 "), "textStyle": link}},
        {"textRun": {"content": "\n", "textStyle": {}}},
    ]
    return block


def cell_plan(original, match="old", replacement="new 😀", **kwargs):
    fingerprint = m.get_normalized_outline(original)[1]["fingerprint"]
    return plan_for([m.replace_text(m.table_cell_anchor(fingerprint, 1, 1, **kwargs),
                                    match, replacement, operation_id="cell-edit")], original)


def test_replace_in_existing_cell_compiles_utf16_and_preserves_link(tmp_path):
    original = document([paragraph("Title"), cell_table(), paragraph("Tail")])
    plan = cell_plan(original)
    preview = plan.preview()["plan"]["after"][1]["cells"][1][1]["paragraphs"][0]
    assert preview["runs"][1] == {"text": "new 😀 copy", "style": LINK_STYLE}
    after = document([paragraph("Title"), cell_table("😀 new 😀 copy"), paragraph("Tail")], revision="r2")
    client, api = client_with(original, original, after, revisions=["r2"])
    assert apply(client, plan, tmp_path)["verified"]
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r1"}
    insert, _, update, delete = body["requests"]
    block = original["tabs"][0]["documentTab"]["body"]["content"][1]
    cell = block["table"]["tableRows"][1]["tableCells"][1]["content"][0]
    start = cell["startIndex"] + 3
    assert insert["insertText"]["location"] == {"tabId": "t.0", "index": start}
    assert update["updateTextStyle"]["textStyle"] == LINK_STYLE
    assert delete["deleteContentRange"]["range"] == {"tabId": "t.0", "startIndex": start + 6, "endIndex": start + 9}


@pytest.mark.parametrize("drift", ["other_cell_style", "column_width", "target_link"])
def test_cell_edit_detects_readback_drift(tmp_path, drift):
    original = document([paragraph("Title"), cell_table(), paragraph("Tail")])
    plan = cell_plan(original)
    block = cell_table("😀 new 😀 copy", link={} if drift == "target_link" else LINK_STYLE)
    if drift == "other_cell_style":
        block["table"]["tableRows"][1]["tableCells"][0]["tableCellStyle"]["paddingLeft"] = {"magnitude": 10, "unit": "PT"}
    if drift == "column_width":
        block["table"]["tableStyle"]["tableColumnProperties"] = [{"widthType": "EVENLY_DISTRIBUTED"}] * 2
    after = document([paragraph("Title"), block, paragraph("Tail")], revision="r2")
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, plan, tmp_path)
    assert not receipt["verified"] and receipt["mismatches"] == ["block:1:table_mismatch"]
    api.batchUpdate.assert_called_once()


@pytest.mark.parametrize("condition, error", [
    ("merged", "unmerged"), ("nested", "unmerged"), ("duplicate", "found 2"),
    ("cross_run", "single text run"), ("multiple_paragraphs", "paragraph index"),
])
def test_cell_replacement_rejects_unsafe_target(condition, error):
    block = cell_table()
    cell = block["table"]["tableRows"][1]["tableCells"][1]
    if condition == "merged":
        cell["tableCellStyle"]["columnSpan"] = 2
    if condition == "nested":
        cell["content"].append(table([["Nested"]]))
    if condition == "multiple_paragraphs":
        cell["content"].append(paragraph("Second paragraph"))
    duplicate = [block] if condition == "duplicate" else []
    doc = document([paragraph("Title"), block, *duplicate, paragraph("Tail")])
    with pytest.raises(DocsEditError, match=error):
        cell_plan(doc, "😀 old" if condition == "cross_run" else "old")
    if condition == "multiple_paragraphs":
        cell_plan(doc, "Second", paragraph=1)


def test_multiple_cell_edits_reindex_in_one_plan(tmp_path):
    def make_doc(first, second, revision):
        return document([paragraph("Title"), table([[first, second]]), paragraph("Tail")], revision=revision)

    original = make_doc("A", "B", "r1")
    fingerprint = m.get_normalized_outline(original)[1]["fingerprint"]
    plan = plan_for([
        m.replace_text(m.table_cell_anchor(fingerprint, 0, 0), "A", "😀 Next", operation_id="first"),
        m.replace_text(m.table_cell_anchor(fingerprint, 0, 1), "B", "End", operation_id="second"),
    ], original)
    intermediate = make_doc("😀 Next", "B", "r2")
    client, api = client_with(original, original, intermediate, make_doc("😀 Next", "End", "r3"),
                              revisions=["r2", "r3"])
    assert apply(client, plan, tmp_path)["verified"]
    second = intermediate["tabs"][0]["documentTab"]["body"]["content"][1]["table"]["tableRows"][0]["tableCells"][1]
    assert api.batchUpdate.call_args.kwargs["body"]["requests"][0]["insertText"]["location"]["index"] == (
        second["content"][0]["startIndex"])


@pytest.mark.parametrize("list_id, verified", [("list1", True), ("other", False)])
def test_replace_bullet_preserves_list_id_and_level(tmp_path, list_id, verified):
    def list_doc(text, identity, revision):
        item = paragraph(text, bullet=True, bold=True)
        item["paragraph"]["bullet"] = {"listId": identity, "nestingLevel": 1}
        return document([paragraph("Title"), item, paragraph("Tail")], revision=revision)

    original = list_doc("Old item", "list1", "r1")
    plan = plan_for([m.replace_text(m.paragraph_anchor("Old item"), "Old", "New", operation_id="item")], original)
    assert plan.to_dict()["after"][1]["bullet_properties"]["level"] == 1
    client, api = client_with(original, original, list_doc("New item", list_id, "r2"), revisions=["r2"])
    assert apply(client, plan, tmp_path)["verified"] is verified
    assert set().union(*(r.keys() for r in api.batchUpdate.call_args.kwargs["body"]["requests"])) == {
        "insertText", "updateTextStyle", "deleteContentRange"}


def test_replace_rejects_empty_bullet():
    original = document([paragraph("Bullet", bullet=True), paragraph("")])
    op = m.replace_text(m.paragraph_anchor("Bullet"), "Bullet", "", operation_id="item")
    with pytest.raises(DocsEditError, match="empty bullet"):
        plan_for([op], original)


def standalone_image():
    image = paragraph("")
    image["paragraph"]["elements"].insert(0, {"inlineObjectElement": {"inlineObjectId": "image1"}})
    return image


@pytest.mark.parametrize("kind", ["table", "image", "empty"])
@pytest.mark.parametrize("changed_tail", [False, True])
def test_delete_exact_body_block_and_verify_neighbours(tmp_path, kind, changed_tail):
    title, tail = paragraph("Title", style="HEADING_1"), paragraph("Tail")
    middle = {"table": [table([["Value"]])], "image": [standalone_image()],
              "empty": [paragraph("", bold=True), paragraph("")]}[kind]
    original = document([title, *middle, tail])
    outline = m.get_normalized_outline(original)
    if kind == "table":
        op = m.delete_table(outline[1]["fingerprint"], operation_id="remove")
    elif kind == "image":
        op = m.delete_image_paragraph("image1", operation_id="remove")
    else:
        op = m.delete_empty_paragraph(m.paragraph_anchor("Title"), m.paragraph_anchor("Tail"),
                                      index=1, operation_id="remove")
    plan = plan_for([op], original)
    index = 2 if kind == "empty" else 1
    assert plan.to_dict()["stages"][0]["range"] == [index, index + 1]
    remaining = [middle[0]] if kind == "empty" else []
    after = document([title, *remaining, paragraph("Changed") if changed_tail else tail], revision="r2")
    client, api = client_with(original, original, after, revisions=["r2"])
    assert apply(client, plan, tmp_path)["verified"] is not changed_tail
    target = outline[index]
    assert api.batchUpdate.call_args.kwargs["body"]["requests"] == [
        {"deleteContentRange": {"range": {"tabId": "t.0", "startIndex": target["start"], "endIndex": target["end"]}}}]


def test_empty_delete_requires_unique_gap_and_explicit_index():
    title, tail = m.paragraph_anchor("Title"), m.paragraph_anchor("Tail")
    op = m.delete_empty_paragraph(title, tail, operation_id="remove")
    with pytest.raises(DocsEditError, match="zero-based index"):
        plan_for([op], document([paragraph("Title"), paragraph(""), paragraph(""), paragraph("Tail")]))
    with pytest.raises(DocsEditError, match="only existing plain empty paragraphs"):
        plan_for([op], document([paragraph("Title"), paragraph(""), paragraph("Keep"), paragraph("Tail")]))


def test_empty_delete_preserves_required_newline_before_table():
    original = document([paragraph("Title"), paragraph(""), table([["Value"]]), paragraph("Tail")])
    table_anchor = {"kind": "table", "fingerprint": m.get_normalized_outline(original)[2]["fingerprint"]}
    op = m.delete_empty_paragraph(m.paragraph_anchor("Title"), table_anchor, operation_id="remove")
    with pytest.raises(DocsEditError, match="newline before a table"):
        plan_for([op], original)


def test_reject_image_with_text_and_terminal_image():
    image = standalone_image()
    op = m.delete_image_paragraph("image1", operation_id="remove")
    with pytest.raises(DocsEditError, match="final body block"):
        plan_for([op], document([paragraph("Title"), image]))
    image["paragraph"]["elements"][-1]["textRun"]["content"] = "Caption\n"
    with pytest.raises(DocsEditError, match="found 0"):
        plan_for([op], document([paragraph("Title"), image, paragraph("Tail")]))


def test_cell_edit_revision_conflict_does_not_write(tmp_path):
    blocks = [paragraph("Title"), cell_table(), paragraph("Tail")]
    plan = cell_plan(document(blocks))
    client, api = client_with(document(blocks, revision="r2"))
    with pytest.raises(DocsEditError, match="plan and review again"):
        apply(client, plan, tmp_path)
    api.batchUpdate.assert_not_called()


def concurrent_doc(*, intro="Intro", target="Original", tail="Notes", revision="r1", extra=False):
    blocks = [paragraph("Other section", style="HEADING_1"), paragraph(intro)]
    if extra:
        blocks.append(paragraph("An inserted paragraph 😀"))
    return document([*blocks, paragraph("Reviewed section", style="HEADING_1"), paragraph("Before"),
                     paragraph(target), paragraph("After"), paragraph("Later section", style="HEADING_1"),
                     paragraph(tail)], revision=revision)


def concurrent_plan(doc=None, *, concurrency="scoped"):
    op = m.replace_text(m.paragraph_anchor("Original"), "Original", "Replacement", operation_id="edit")
    return m.plan_mutations(doc or concurrent_doc(), operations=[op], concurrency=concurrency)


def test_scoped_replacement_relocates_and_records_concurrent_changes(tmp_path):
    plan = concurrent_plan()
    assert plan.preview()["summary"][0]["guarded_range"] == [3, 6]
    fresh = concurrent_doc(intro="Edited outside", extra=True, revision="r2")
    after = concurrent_doc(intro="Edited outside", extra=True, target="Replacement",
                           tail="Changed after the batch", revision="r4")
    client, api = client_with(fresh, fresh, after, revisions=["r3"])
    receipt = apply(client, plan, tmp_path)
    assert receipt["verified"]
    assert receipt["plan_digest"] == plan.digest
    assert receipt["outside_scope_changes"] == ["body"]
    entry = receipt["stages"][0]
    assert entry["required_revision_id"] == "r2" and entry["readback_revision_id"] == "r4"
    assert entry["outside_before_write"] == entry["outside_during_readback"] == ["body"]
    assert entry["outside_readback_state"] == "changed_after_batch_revision"
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r2"}
    block = fresh["tabs"][0]["documentTab"]["body"]["content"][5]
    assert body["requests"][0]["insertText"]["location"]["index"] == block["startIndex"]
    reread, _ = client_with(after)
    assert reread.verify_mutation_plan(plan, receipt=receipt)["outside_scope_changes"] == ["body"]


def test_scoped_style_paragraph_uses_reviewed_bullet_and_live_paragraph_bounds(tmp_path):
    blocks = [paragraph("Other section", style="HEADING_1"), paragraph("Intro"),
              paragraph("Reviewed section", style="HEADING_1"), paragraph("Before"),
              paragraph("Hi"), paragraph("After"), paragraph("Later", style="HEADING_1"),
              paragraph("A long paragraph by a collaborator here"), paragraph("")]
    original = document(blocks)
    latest = document([*blocks[:2], paragraph("x" * 200), paragraph("y"), *blocks[2:]], revision="r2")
    op = {"id": "style", "operation": "style_paragraph", "anchor": m.paragraph_anchor("Hi"),
          "text_style": {"bold": True}, "bullet": True}
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")
    client, api = client_with(original, latest, latest, revisions=["r3"])
    apply(client, plan, tmp_path)
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r2"}
    assert body["requests"] == [
        {"deleteParagraphBullets": {"range": {"tabId": "t.0", "startIndex": 248, "endIndex": 251}}},
        {"updateTextStyle": {"range": {"tabId": "t.0", "startIndex": 248, "endIndex": 250},
                             "textStyle": {"bold": True}, "fields": "bold"}},
        {"createParagraphBullets": {"range": {"tabId": "t.0", "startIndex": 248, "endIndex": 251},
                                   "bulletPreset": "BULLET_DISC_CIRCLE_SQUARE"}},
    ]
    assert_requests_match_strict(tmp_path, plan, latest, api, latest)


def assert_requests_match_strict(tmp_path, scoped_plan, latest, scoped_api, *readbacks, replies=None, **kwargs):
    payload = scoped_plan.to_dict()
    strict = m.plan_mutations(latest, operations=payload["operations"], tab_id=payload["tab_id"], concurrency="strict")
    client, api = client_with(latest, latest, *readbacks, revisions=["r3"])
    if replies is not None:
        api.batchUpdate.return_value.execute.side_effect = replies
    strict_dir = tmp_path / "strict"
    strict_dir.mkdir()
    apply(client, strict, strict_dir, **kwargs)
    scoped_batches = [call.kwargs["body"] for call in scoped_api.batchUpdate.call_args_list]
    strict_batches = [call.kwargs["body"] for call in api.batchUpdate.call_args_list]
    assert scoped_batches
    assert scoped_batches == strict_batches, [op["operation"] for op in payload["operations"]]


def request_positions(requests):
    result = []
    for request in requests:
        kind, spec = next(iter(request.items()))
        if "range" in spec:
            region = spec["range"]
            assert region["tabId"] == "t.0"
            result.append((kind, region["startIndex"], region["endIndex"]))
        else:
            location = spec.get("location") or spec.get("tableStartLocation")
            if location is None:
                cell = spec["tableRange"]["tableCellLocation"]
                location = cell["tableStartLocation"]
                assert spec["tableRange"]["rowSpan"] == spec["tableRange"]["columnSpan"] == 1
                result.append((kind, location["index"], cell["rowIndex"], cell["columnIndex"]))
            else:
                result.append((kind, location["index"]))
            assert location["tabId"] == "t.0"
    return result


@pytest.mark.parametrize("kind", ["insert_paragraphs", "delete_paragraphs", "replace_paragraphs",
                                  "move_forward", "move_backward", "insert_text", "style_remove_bullet"])
def test_scoped_paragraph_operations_send_only_live_ranges(tmp_path, kind):
    operation_kind = "move_paragraphs" if kind.startswith("move_") else (
        "style_paragraph" if kind == "style_remove_bullet" else kind)
    blocks = [paragraph("Other", style="HEADING_1"), paragraph("Intro"),
              paragraph("Reviewed", style="HEADING_1"), paragraph("Before"), paragraph("😀 target", bullet=kind == "style_remove_bullet"),
              paragraph("Second"), paragraph("Destination"), paragraph("After"),
              paragraph("Later", style="HEADING_1"), paragraph("Tail")]
    original = document(blocks)
    latest = document([*blocks[:2], paragraph("Other editor 😀"), *blocks[2:]], revision="r2")
    op = {"operation": operation_kind, "id": "edit", "anchor": m.paragraph_anchor("😀 target")}
    if kind in {"delete_paragraphs", "replace_paragraphs"}:
        op["last"] = m.paragraph_anchor("Second")
    if kind in {"insert_paragraphs", "replace_paragraphs"}:
        op["paragraphs"] = [{"text": "New 😀", "text_style": {"bold": True}}]
    if kind.startswith("move_"):
        op["destination"] = m.paragraph_anchor("Destination" if kind == "move_forward" else "Before")
        op["position"] = "after" if kind == "move_forward" else "before"
    if kind == "insert_text":
        op.update(match="target", text="small ", position="before")
    if kind == "style_remove_bullet":
        op.update(bullet=False, paragraph_style={"alignment": "CENTER"}, text_style={"italic": True})
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")
    client, api = client_with(original, latest, latest, revisions=["r3"])
    apply(client, plan, tmp_path)
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r2"}
    _, before, target, second, destination, following, *_ = latest["tabs"][0]["documentTab"]["body"]["content"][3:]
    start, end = target["startIndex"], target["endIndex"]
    if kind in {"delete_paragraphs", "replace_paragraphs"}:
        expected = [("deleteContentRange", start, second["endIndex"])]
    elif kind.startswith("move_"):
        expected = [("deleteContentRange", start, end)]
    else:
        expected = []
    if kind in {"insert_paragraphs", "replace_paragraphs", "move_forward", "move_backward"}:
        if kind == "insert_paragraphs":
            insert_at = second["startIndex"]
        elif kind == "replace_paragraphs":
            insert_at = start
        elif kind == "move_forward":
            assert destination["endIndex"] == following["startIndex"]
            insert_at = following["startIndex"] - (end - start)
        else:
            insert_at = before["startIndex"]
        insert_end = insert_at + (end - start if kind.startswith("move_") else 7)
        expected += [("insertText", insert_at), ("deleteParagraphBullets", insert_at, insert_end),
                     ("updateParagraphStyle", insert_at, insert_end), ("updateTextStyle", insert_at, insert_end)]
    elif kind == "insert_text":
        expected = [("insertText", start + 3)]
    elif kind == "style_remove_bullet":
        expected = [("deleteParagraphBullets", start, end), ("updateParagraphStyle", start, end),
                    ("updateTextStyle", start, end - 1)]
    assert request_positions(body["requests"]) == expected
    assert_requests_match_strict(tmp_path, plan, latest, api, latest)


def test_scoped_style_table_rows_targets_only_live_cells_in_selected_row(tmp_path):
    blocks = concurrent_doc()["tabs"][0]["documentTab"]["body"]["content"]
    target = table([["Unchanged", "Header"], ["😀 edited", "Right"]])
    target["table"]["tableRows"][1]["tableCells"][0]["content"].append(paragraph("Second line"))
    blocks[4] = target
    original = document(blocks)
    latest = document([*blocks[:2], paragraph("External 😀"), *blocks[2:]], revision="r2")
    anchor = {"kind": "table", "fingerprint": m.get_normalized_outline(original)[4]["fingerprint"]}
    op = m.style_table_rows(anchor, [1], operation_id="row", cell_style={"contentAlignment": "MIDDLE"},
                            text_style={"bold": True}, alignment="CENTER")
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")
    client, api = client_with(original, latest, latest, revisions=["r3"])
    apply(client, plan, tmp_path)
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r2"}
    live_table = latest["tabs"][0]["documentTab"]["body"]["content"][5]
    expected = []
    for col, cell in enumerate(live_table["table"]["tableRows"][1]["tableCells"]):
        expected.append(("updateTableCellStyle", live_table["startIndex"], 1, col))
        for para in cell["content"]:
            expected.extend([(kind, para["startIndex"], para["endIndex"])
                             for kind in ("updateTextStyle", "updateParagraphStyle")])
    assert request_positions(body["requests"]) == expected
    assert_requests_match_strict(tmp_path, plan, latest, api, latest)


def test_explicit_strict_does_not_accept_outside_concurrent_change(tmp_path):
    fresh = concurrent_doc(intro="Changed", revision="r2")
    client, api = client_with(fresh)
    with pytest.raises(DocsEditError, match="review again"):
        apply(client, concurrent_plan(concurrency="strict"), tmp_path)
    api.batchUpdate.assert_not_called()
    assert "concurrency" not in concurrent_plan(concurrency="strict").to_dict()
    assert concurrent_plan().digest != concurrent_plan(concurrency="strict").digest


def test_function_and_client_plan_default_to_scoped():
    original = document()
    operations = [insert_op()]
    explicit = m.plan_mutations(original, operations=operations, concurrency="scoped")
    assert explicit.to_dict()["concurrency"] == "scoped"
    assert m.plan_mutations(original, operations=operations) == explicit
    client, api = client_with(original)
    assert client.plan_mutations("doc1", operations=operations) == explicit
    api.batchUpdate.assert_not_called()


def test_legacy_strict_plan_digest_apply_and_verify_are_unchanged(tmp_path):
    original = document()
    payload = m.plan_mutations(original, operations=[insert_op()], concurrency="strict").to_dict()
    assert "concurrency" not in payload and "style_context" not in payload
    assert payload["digest"] == "a6b1a5ff9b67838a17f4c8c082170a6f538d41e5d2f80127e5eb925dcf6fc9fa"
    path = tmp_path / "legacy-plan.json"
    path.write_text(json.dumps(payload))
    loaded = m.DocsMutationPlan.from_dict(json.loads(path.read_text()))
    blocks = [paragraph("Title", style="HEADING_1"), paragraph("Comment", style="HEADING_2"),
              paragraph("😀 finding", bullet=True), paragraph("Analysis"), paragraph("")]
    after = document(blocks, revision="r2")
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, loaded, tmp_path)
    assert receipt["verified"], receipt
    assert api.batchUpdate.call_args.kwargs["body"]["writeControl"] == {"requiredRevisionId": "r1"}
    blocks[-1] = paragraph("Outside edit")
    reader, read_api = client_with(after, document(blocks, revision="r3"))
    assert reader.verify_mutation_plan(loaded, receipt=receipt)["verified"]
    assert not reader.verify_mutation_plan(loaded, receipt=receipt)["verified"]
    read_api.batchUpdate.assert_not_called()


@pytest.mark.parametrize("change", ["target", "neighbor", "section", "named_style", "ambiguous"])
def test_scoped_conflict_after_preflight_stops_before_write(tmp_path, change):
    original = concurrent_doc()
    latest = concurrent_doc(target="Someone else's edit" if change == "target" else "Original", revision="r2")
    tab = latest["tabs"][0]["documentTab"]
    if change == "named_style":
        tab["namedStyles"] = {"styles": [{"namedStyleType": "NORMAL_TEXT", "textStyle": {"bold": True}}]}
    body = tab["body"]["content"]
    if change == "neighbor":
        body[3]["paragraph"]["elements"][0]["textRun"]["content"] = "Changed neighbor\n"
    elif change == "section":
        body[2]["paragraph"]["elements"][0]["textRun"]["content"] = "Changed heading\n"
    elif change == "ambiguous":
        body[6:6] = deepcopy(body[3:6])
    client, api = client_with(original, latest)
    receipt = apply(client, concurrent_plan(original), tmp_path)
    assert not receipt["ok"] and receipt["write_status"] == "not_started"
    api.batchUpdate.assert_not_called()


def test_scoped_preflight_rejects_conflicting_target_without_receipt(tmp_path):
    fresh = concurrent_doc(target="Other edit", revision="r2")
    client, api = client_with(fresh)
    with pytest.raises(DocsEditError):
        apply(client, concurrent_plan(), tmp_path)
    api.batchUpdate.assert_not_called()
    assert not (tmp_path / "receipt.json").exists()


def test_scoped_revision_race_is_rejected_without_retry(tmp_path):
    class StaleRevision(Exception):
        resp = Mock(status=400)

    original = concurrent_doc()
    client, api = client_with(original, original)
    api.batchUpdate.return_value.execute.side_effect = StaleRevision("private error")
    receipt = apply(client, concurrent_plan(), tmp_path)
    assert receipt["write_status"] == "rejected" and not receipt["verified"]
    assert receipt["stages"][0]["required_revision_id"] == "r1"
    api.batchUpdate.return_value.execute.assert_called_once_with(num_retries=0)
    assert "private error" not in json.dumps(receipt)


def test_scoped_readback_rejects_changed_target_even_when_revision_moves(tmp_path):
    original = concurrent_doc()
    after = concurrent_doc(target="Another replacement", revision="r3")
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, concurrent_plan(), tmp_path)
    assert not receipt["verified"] and receipt["write_status"] == "partial"
    assert receipt["stages"][0]["readback_revision_id"] == "r3"
    api.batchUpdate.assert_called_once()


def test_scoped_refreshes_and_reindexes_each_operation(tmp_path):
    original = concurrent_doc()
    ops = concurrent_plan().to_dict()["operations"] + [
        m.replace_text(m.paragraph_anchor("Notes"), "Notes", "Summary", operation_id="notes")]
    plan = m.plan_mutations(original, operations=ops, concurrency="scoped")
    first = concurrent_doc(target="Replacement", revision="r2")
    latest = concurrent_doc(target="Replacement", extra=True, revision="r3")
    after = concurrent_doc(target="Replacement", extra=True, tail="Summary", revision="r4")
    client, api = client_with(original, original, first, latest, after, revisions=["r2", "r4"])
    receipt = apply(client, plan, tmp_path)
    assert receipt["verified"]
    assert [e["required_revision_id"] for e in receipt["stages"]] == ["r1", "r3"]
    assert receipt["stages"][1]["outside_before_write"] == ["body"]
    assert api.batchUpdate.call_args.kwargs["body"]["requests"][0]["insertText"]["location"]["index"] == (
        latest["tabs"][0]["documentTab"]["body"]["content"][-1]["startIndex"])


@pytest.mark.parametrize("shift_phase", ["values", "table"])
def test_scoped_table_reindexes_each_batch_after_external_insertion(tmp_path, shift_phase):
    original = concurrent_doc()
    op = m.insert_table_after_anchor(m.paragraph_anchor("Original"), [["Cell"]], operation_id="report",
                                     column_widths_pt=[120], header_rows=[0])
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")

    def with_table(*, content, revision, extra=False, styled=False):
        doc = concurrent_doc(revision=revision, extra=extra)
        blocks = doc["tabs"][0]["documentTab"]["body"]["content"]
        at = 6 if extra else 5
        block = table([[content]], styled=styled)
        if styled:
            block["table"]["tableStyle"]["tableColumnProperties"] = [
                {"widthType": "FIXED_WIDTH", "width": {"magnitude": 120, "unit": "PT"}}]
        blocks[at:at] = [paragraph(""), block]
        return document(blocks, revision=revision)

    shifted_at_creation = shift_phase == "table"
    latest = concurrent_doc(extra=True, revision="r2") if shifted_at_creation else original
    created = with_table(content="", revision="r3" if shifted_at_creation else "r2", extra=shifted_at_creation)
    before_values = created if shifted_at_creation else with_table(content="", revision="r3", extra=True)
    values = with_table(content="Cell", revision="r4", extra=True)
    styled = with_table(content="Cell", revision="r5", extra=True, styled=True)
    revisions = [created["revisionId"], "r4", "r5"]
    client, api = client_with(original, latest, created, before_values, values, values, styled, revisions=revisions)
    receipt = apply(client, plan, tmp_path)
    assert receipt["verified"], receipt.get("reason")
    assert [e["required_revision_id"] for e in receipt["stages"]] == [latest["revisionId"], "r3", "r4"]
    assert receipt["stages"][0 if shifted_at_creation else 1]["outside_before_write"] == ["body"]
    assert api.batchUpdate.call_count == 3
    create_body, values_body, styles_body = [call.kwargs["body"] for call in api.batchUpdate.call_args_list]
    assert request_positions(create_body["requests"]) == [
        ("insertTable", latest["tabs"][0]["documentTab"]["body"]["content"][6 if shifted_at_creation else 5]["startIndex"])]
    empty_table = before_values["tabs"][0]["documentTab"]["body"]["content"][7]
    empty_cell = empty_table["table"]["tableRows"][0]["tableCells"][0]["content"][0]
    assert request_positions(values_body["requests"]) == [("insertText", empty_cell["startIndex"])]
    blank, live_table = values["tabs"][0]["documentTab"]["body"]["content"][6:8]
    cell = live_table["table"]["tableRows"][0]["tableCells"][0]["content"][0]
    bounds = cell["startIndex"], cell["endIndex"]
    blank_bounds = blank["startIndex"], blank["endIndex"]
    assert request_positions(styles_body["requests"]) == [
        ("deleteParagraphBullets", *bounds), ("updateParagraphStyle", *bounds),
        ("updateTextStyle", *bounds), ("updateTableCellStyle", live_table["startIndex"], 0, 0),
        ("deleteParagraphBullets", *blank_bounds), ("updateParagraphStyle", *blank_bounds),
        ("updateTextStyle", *blank_bounds), ("updateTableColumnProperties", live_table["startIndex"]),
    ]
    if shifted_at_creation:
        assert_requests_match_strict(tmp_path, plan, latest, api, created, values, styled, replies=[
            {"writeControl": {"requiredRevisionId": revision}} for revision in revisions])


def test_scoped_table_stops_if_intermediate_snapshot_could_include_collaborator_changes(tmp_path):
    original = concurrent_doc()
    op = m.insert_table_after_anchor(m.paragraph_anchor("Original"), [["Cell"]], operation_id="report")
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")
    blocks = original["tabs"][0]["documentTab"]["body"]["content"]
    after = document([*blocks[:5], paragraph(""), table([[""]]), *blocks[5:]], revision="r3")
    client, api = client_with(original, original, after, revisions=["r2"])
    receipt = apply(client, plan, tmp_path)
    assert receipt["write_status"] == "partial" and not receipt["verified"]
    assert "intermediate table readback" in receipt["reason"]
    api.batchUpdate.assert_called_once()


def test_scoped_image_insert_verifies_new_object_and_outside_edit(tmp_path):
    from PIL import Image

    path = tmp_path / "chart.png"
    Image.new("RGB", (10, 10)).save(path)
    original = concurrent_doc()
    op = m.insert_image_after_anchor(m.paragraph_anchor("Original"), path,
                                     width_pt=30, height_pt=20, operation_id="image")
    plan = m.plan_mutations(original, operations=[op], concurrency="scoped")
    edited = concurrent_doc(extra=True, revision="r2")
    blocks = edited["tabs"][0]["documentTab"]["body"]["content"]
    image = paragraph("")
    image["paragraph"]["elements"].insert(0, {"inlineObjectElement": {"inlineObjectId": "image1"}})
    size = {"width": {"magnitude": 30, "unit": "PT"}, "height": {"magnitude": 20, "unit": "PT"}}
    objects = {"image1": {"inlineObjectProperties": {"embeddedObject": {"size": size}}}}
    after = document([*blocks[:6], image, *blocks[6:]], revision="r3", images=objects)
    client, api = client_with(original, edited, after)
    replies = [{"writeControl": {"requiredRevisionId": "r3"},
                "replies": [{"insertInlineImage": {"objectId": "image1"}}]}]
    api.batchUpdate.return_value.execute.side_effect = replies
    stager = Mock()
    stager.stage.return_value = "https://example.test/chart.png"
    receipt = apply(client, plan, tmp_path, image_stager=stager)
    assert receipt["verified"], receipt.get("reason")
    assert receipt["objects"] == {"image": "image1"} and receipt["outside_scope_changes"] == ["body"]
    body = api.batchUpdate.call_args.kwargs["body"]
    assert body["writeControl"] == {"requiredRevisionId": "r2"}
    start = blocks[6]["startIndex"]
    assert request_positions(body["requests"]) == [
        ("insertText", start), ("deleteParagraphBullets", start, start + 1),
        ("updateParagraphStyle", start, start + 1), ("insertInlineImage", start),
    ]
    stager.cleanup.assert_called_once()
    assert_requests_match_strict(tmp_path, plan, edited, api, after, replies=replies, image_stager=stager)


def scoped_structural_doc(kind, *, result=False, change=None, extra=False, revision="r1"):
    text = "New" if result else "Conflicting text" if change == "target" else "Old"
    if kind in {"paragraph", "bullet"}:
        middle = [paragraph(text, bullet=kind == "bullet")]
    elif kind == "cell":
        middle = [table([[text, "Keep"]])]
    elif kind == "table":
        middle = [] if result else [table([[text]])]
    elif kind == "image":
        middle = [] if result else [standalone_image()]
        if change == "target":
            middle[0]["paragraph"]["elements"][0]["inlineObjectElement"]["inlineObjectId"] = "other"
    else:
        middle = [paragraph("", bold=True), paragraph("")]
        if not result:
            middle.insert(1, paragraph("New content" if change == "target" else ""))
    blocks = concurrent_doc(extra=extra)["tabs"][0]["documentTab"]["body"]["content"]
    index = 5 if extra else 4
    if change == "neighbor":
        blocks[index + 1] = paragraph("Changed neighbor")
    blocks[index:index + 1] = middle
    return document(blocks, revision=revision)


def scoped_structural_plan(kind, doc):
    fingerprint = m.get_normalized_outline(doc)[4]["fingerprint"]
    options = {"operation_id": "edit"}
    if kind in {"paragraph", "bullet", "cell"}:
        anchor = m.table_cell_anchor(fingerprint, 0, 0) if kind == "cell" else m.paragraph_anchor("Old")
        edit = m.replace_text(anchor, "Old", "New", **options)
    elif kind == "table":
        edit = m.delete_table(fingerprint, **options)
    elif kind == "image":
        edit = m.delete_image_paragraph("image1", **options)
    else:
        edit = m.delete_empty_paragraph(m.paragraph_anchor("Before"), m.paragraph_anchor("After"),
                                        index=1, **options)
    return m.plan_mutations(doc, operations=[edit], concurrency="scoped")


@pytest.mark.parametrize("kind", ["paragraph", "cell", "bullet", "table", "image", "empty"])
@pytest.mark.parametrize("change", [None, "target", "neighbor"])
def test_scoped_structural_operations_allow_only_outside_edits(tmp_path, kind, change):
    original = scoped_structural_doc(kind)
    plan = scoped_structural_plan(kind, original)
    if kind == "empty":
        assert plan.preview()["summary"][0]["guarded_range"] == [3, 8]
    latest = scoped_structural_doc(kind, extra=True, change=change, revision="r2")
    after = scoped_structural_doc(kind, result=True, extra=True, revision="r3")
    client, api = client_with(original, latest, after, revisions=["r3"])
    receipt = apply(client, plan, tmp_path)
    if change:
        assert receipt["write_status"] == "not_started" and not receipt["verified"]
        api.batchUpdate.assert_not_called()
    else:
        assert receipt["verified"], receipt.get("reason")
        assert receipt["outside_scope_changes"] == ["body"]
        body = api.batchUpdate.call_args.kwargs["body"]
        assert body["writeControl"] == {"requiredRevisionId": "r2"}
        blocks = latest["tabs"][0]["documentTab"]["body"]["content"]
        if kind in {"table", "image", "empty"}:
            block = blocks[6 if kind == "empty" else 5]
            assert body["requests"] == [{"deleteContentRange": {"range": {
                "tabId": "t.0", "startIndex": block["startIndex"], "endIndex": block["endIndex"]}}}]
        else:
            target = blocks[5]
            if kind == "cell":
                target = target["table"]["tableRows"][0]["tableCells"][0]["content"][0]
            start, end = target["startIndex"], target["endIndex"]
            assert request_positions(body["requests"]) == [
                ("insertText", start), ("updateTextStyle", start, start + 3),
                ("deleteContentRange", start + 3, end + 2),
            ]
        assert_requests_match_strict(tmp_path, plan, latest, api, after)


@pytest.mark.parametrize("change", [None, "target", "neighbor"])
def test_scoped_second_cell_resolves_revised_table_and_latest_indexes(tmp_path, change):
    def make_doc(first, second, revision, *, extra=False, border="After"):
        blocks = concurrent_doc(extra=extra)["tabs"][0]["documentTab"]["body"]["content"]
        index = 5 if extra else 4
        blocks[index:index + 2] = [table([[first, second]]), paragraph(border)]
        return document(blocks, revision=revision)

    original = make_doc("A", "B", "r1")
    fingerprint = m.get_normalized_outline(original)[4]["fingerprint"]
    plan = m.plan_mutations(original, concurrency="scoped", operations=[
        m.replace_text(m.table_cell_anchor(fingerprint, 0, 0), "A", "First 😀", operation_id="first"),
        m.replace_text(m.table_cell_anchor(fingerprint, 0, 1), "B", "Second", operation_id="second"),
    ])
    first = make_doc("First 😀", "B", "r2")
    assert m.get_normalized_outline(first)[4]["fingerprint"] != fingerprint
    latest = make_doc("First 😀", "Someone else" if change == "target" else "B", "r3", extra=True,
                      border="Changed neighbor" if change == "neighbor" else "After")
    after = make_doc("First 😀", "Second", "r4", extra=True)
    client, api = client_with(original, original, first, latest, after, revisions=["r2", "r4"])
    receipt = apply(client, plan, tmp_path)
    if change:
        assert not receipt["verified"] and receipt["write_status"] == "partial"
        api.batchUpdate.assert_called_once()
    else:
        assert receipt["verified"], receipt.get("reason")
        assert api.batchUpdate.call_count == 2
        body = api.batchUpdate.call_args.kwargs["body"]
        assert body["writeControl"] == {"requiredRevisionId": "r3"}
        cell = latest["tabs"][0]["documentTab"]["body"]["content"][5]["table"]["tableRows"][0]["tableCells"][1]
        start = cell["content"][0]["startIndex"]
        assert request_positions(body["requests"]) == [
            ("insertText", start), ("updateTextStyle", start, start + 6), ("deleteContentRange", start + 6, start + 7),
        ]


def test_inline_insert_and_overlapping_match_rejection():
    p = plan_for([{"id": "inline", "operation": "insert_text", "anchor": m.paragraph_anchor("Title"),
                   "text": " addition"}]).to_dict()
    requests = m._compile(p["stages"][0], document(), "t.0", "write")
    assert requests == [{"insertText": {"location": {"tabId": "t.0", "index": 6}, "text": " addition"}}]
    d = document([paragraph("aaa"), paragraph("")])
    with pytest.raises(DocsEditError, match="one single-line"):
        plan_for([m.replace_text(m.paragraph_anchor("aaa"), "aa", "b", operation_id="x")], d)


def test_style_only_does_not_recreate_existing_bullets():
    d = document([paragraph("Title", bullet=True), paragraph("")])
    p = plan_for([{"id": "bold", "operation": "style_paragraph", "anchor": m.paragraph_anchor("Title"),
                   "text_style": {"bold": True}}], d).to_dict()
    assert not any("deleteParagraphBullets" in r or "createParagraphBullets" in r
                   for r in m._compile(p["stages"][0], d, "t.0", "write"))


def test_empty_bullets_and_unsupported_move_are_rejected():
    with pytest.raises(DocsEditError, match="Empty bullet"):
        plan_for([m.insert_bullets_after_anchor(m.paragraph_anchor("Title"), [""], operation_id="empty")])
    d = document([paragraph("Title"), paragraph("Analysis", bullet=True), paragraph("")])
    with pytest.raises(DocsEditError, match="non-bullet"):
        plan_for([m.move_paragraph_block(m.paragraph_anchor("Analysis"), m.paragraph_anchor("Analysis"),
                                         m.paragraph_anchor("Title"), operation_id="move", position="before")], d)


def test_missing_image_receipt_cannot_verify(tmp_path):
    from PIL import Image
    path = tmp_path / "image.jpg"
    Image.new("RGB", (4, 4)).save(path)
    plan = plan_for([m.insert_image_after_anchor(m.paragraph_anchor("Title"), path, width_pt=5, height_pt=5, operation_id="i")])
    client, _ = client_with(document())
    assert not client.verify_mutation_plan(plan)["verified"]


def test_complete_report_example_offline(tmp_path):
    import importlib.util
    from pathlib import Path
    from PIL import Image
    root = Path(__file__).resolve().parents[1]
    spec = importlib.util.spec_from_file_location("report_example", root / "examples/docs_report_mutations.py")
    example = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(example)
    config = json.loads((root / "examples/docs_report_config.json").read_text())
    image_path = tmp_path / "chart.png"
    Image.new("RGB", (20, 10)).save(image_path)
    config["chart"]["path"] = str(image_path)
    blocks, images = [], {}

    def image_block(oid, width=40, height=20):
        block = paragraph("")
        block["paragraph"]["elements"].insert(0, {"inlineObjectElement": {"inlineObjectId": oid}})
        images[oid] = {"inlineObjectProperties": {"embeddedObject": {"size": {
            "width": {"magnitude": width, "unit": "PT"}, "height": {"magnitude": height, "unit": "PT"}},
            "imageProperties": {"contentUri": "https://example.test/temporary-read-url"}}}}
        return block

    for i, item in enumerate(config["image_comments"]):
        blocks.extend([paragraph(item["heading"]["text"], style="HEADING_2"), image_block(f"old-{i}")])
    blocks.extend([paragraph("NEWS", style="HEADING_2"), paragraph("Analysis"), paragraph("")])
    original = document(blocks, images=images)
    plan = plan_for(example.report_operations(original, config, tab_id="t.0"), original)
    snapshots, replies = [], []
    for i, item in enumerate(config["image_comments"]):
        at = 4 * i + 2
        blocks[at:at] = [paragraph(item["title"], style="HEADING_3"), paragraph(item["bullets"][0], bullet=True)]
        revision = f"r{len(snapshots) + 2}"
        snapshots.append(document(blocks, images=images, revision=revision))
        replies.append({"writeControl": {"requiredRevisionId": revision}})
    blocks.insert(13, image_block("new-chart", 360, 180))
    snapshots.append(document(blocks, images=images, revision="r5"))
    replies.append({"writeControl": {"requiredRevisionId": "r5"}, "replies": [{"insertInlineImage": {"objectId": "new-chart"}}]})
    blocks[14:14] = [paragraph(""), table([[""] * 6 for _ in range(6)])]
    snapshots.append(document(blocks, images=images, revision="r6"))
    blocks[15] = table(config["table_values"])
    snapshots.append(document(blocks, images=images, revision="r7"))
    blocks[15] = table(config["table_values"], styled=True)
    blocks[15]["table"]["tableStyle"] = {"tableColumnProperties": [
        {"widthType": "FIXED_WIDTH", "width": {"magnitude": w, "unit": "PT"}} for w in config["column_widths_pt"]]}
    snapshots.append(document(blocks, images=images, revision="r8"))
    replies.extend({"writeControl": {"requiredRevisionId": f"r{r}"}} for r in (6, 7, 8))
    client, api = client_with(original, original, *snapshots)
    api.batchUpdate.return_value.execute.side_effect = replies
    stager = Mock()
    stager.stage.return_value = "https://example.test/chart.png"
    result = apply(client, plan, tmp_path, image_stager=stager)
    assert result["ok"], result
    assert len(result["operations"]) == 5 and len(result["stages"]) == 7
    verify_client, _ = client_with(snapshots[-1])
    assert verify_client.verify_mutation_plan(plan, receipt=result)["verified"]
    assert m.get_normalized_outline(snapshots[-1])[-2]["text"] == "Analysis\n"


def test_expiring_image_content_url_is_not_a_content_change():
    d = document()
    block = paragraph("")
    block["paragraph"]["elements"].insert(0, {"inlineObjectElement": {"inlineObjectId": "i"}})
    d = document([block, paragraph("")], images={"i": {"inlineObjectProperties": {
        "embeddedObject": {"imageProperties": {"contentUri": "url-one"}}}}})
    before = m.get_normalized_outline(d)
    d["tabs"][0]["documentTab"]["inlineObjects"]["i"]["inlineObjectProperties"]["embeddedObject"]["imageProperties"]["contentUri"] = "url-two"
    assert before == m.get_normalized_outline(d)


def test_api_read_errors_never_expose_body():
    client, api = client_with()
    api.get.return_value.execute.side_effect = RuntimeError("secret token PRIVATE BODY")
    with pytest.raises(DocsEditError) as caught:
        client.plan_mutations("doc1", operations=[insert_op()], concurrency="strict")
    assert "secret" not in str(caught.value) and "PRIVATE" not in str(caught.value)


def test_table_conflict_stops_after_creation(tmp_path):
    plan = plan_for([m.insert_table_after_anchor(m.paragraph_anchor("Title"), [["a", "b"]], operation_id="table")])
    first = document([paragraph("Title", style="HEADING_1"), paragraph(""), table([["", ""]]),
                      paragraph("Analysis"), paragraph("")], revision="changed-by-collaborator")
    client, api = client_with(document(), document(), first, revisions=["r2"])
    result = apply(client, plan, tmp_path)
    assert result["write_status"] == "partial" and not result["ok"]
    assert api.batchUpdate.call_count == 1


def test_style_heading_does_not_send_readonly_heading_id():
    d = document()
    d["tabs"][0]["documentTab"]["body"]["content"][0]["paragraph"]["paragraphStyle"]["headingId"] = "h.123"
    p = plan_for([{"id": "style", "operation": "style_paragraph", "anchor": m.paragraph_anchor("Title"),
                   "paragraph_style": {"alignment": "CENTER"}}], d).to_dict()
    requests = m._compile(p["stages"][0], d, "t.0", "write")
    assert requests == [{"updateParagraphStyle": {"range": {"tabId": "t.0", "startIndex": 1, "endIndex": 7},
                                                  "paragraphStyle": {"alignment": "CENTER"}, "fields": "alignment"}}]


@pytest.mark.parametrize("enabled", [True, False])
def test_body_page_break_is_scoped_and_checked_in_readback(enabled):
    d = document()
    plan = plan_for([{"id": "pagination", "operation": "style_paragraph",
                     "anchor": m.paragraph_anchor("Title"),
                     "paragraph_style": {"pageBreakBefore": enabled}}], d).to_dict()
    requests = m._compile(plan["stages"][0], d, "t.0", "write")
    assert requests == [{"updateParagraphStyle": {
        "range": {"tabId": "t.0", "startIndex": 1, "endIndex": 7},
        "paragraphStyle": {"pageBreakBefore": enabled}, "fields": "pageBreakBefore"}}]
    block = d["tabs"][0]["documentTab"]["body"]["content"][0]
    block["paragraph"]["paragraphStyle"]["pageBreakBefore"] = enabled
    assert m._node_matches(plan["after"][0], m.get_normalized_outline(d)[0], {})
    block["paragraph"]["paragraphStyle"]["pageBreakBefore"] = not enabled
    assert not m._node_matches(plan["after"][0], m.get_normalized_outline(d)[0], {})


@pytest.mark.parametrize("value", ["true", 1, None])
def test_body_page_break_rejects_non_boolean(value):
    with pytest.raises(DocsEditError, match="pageBreakBefore must be a boolean"):
        plan_for([{"id": "pagination", "operation": "style_paragraph",
                  "anchor": m.paragraph_anchor("Title"),
                  "paragraph_style": {"pageBreakBefore": value}}])
