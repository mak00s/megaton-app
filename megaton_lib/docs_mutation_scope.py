"""Relocate approved mutation windows without rebasing their contents."""
from dataclasses import dataclass

from . import docs_mutations as mutations
from .docs_client import DocsEditError, _has_suggestions, _select


def style_context(document, tab):
    body = tab["documentTab"]
    return mutations._digest([document.get("documentStyle"), document.get("namedStyles"),
                              body.get("documentStyle"), body.get("namedStyles")])


def _span(stage):
    first, last = stage["range"]
    kind = stage["operation"]
    if kind.startswith("insert_") and "at" in stage:
        first = last = stage["at"]
    if kind == "move_paragraphs":
        first, last = min(first, stage["destination"]), max(last, stage["destination"])
    return first, last


def window(stage, *, after=False):
    first, last = _span(stage)
    start = max(0, first - 1)
    stop = min(len(stage["before"]), last + 1)
    if "guard_range" in stage:
        start, stop = stage["guard_range"]
    if after:
        stop += len(stage["after"]) - len(stage["before"])
    return start, stop


def _section(nodes, start):
    headings = []
    for node in nodes[:start]:
        style = node.get("paragraph_style", {})
        name = style.get("namedStyleType", "")
        if name.startswith("HEADING_"):
            headings = [h for h in headings if h[0] < name]
            headings.append((name, style.get("headingId"), node.get("text")))
    return headings


def _matches(expected, actual, objects):
    return len(expected) == len(actual) and all(
        mutations._node_matches(e, a, objects) for e, a in zip(expected, actual))


def _same_section(expected, actual):
    return len(expected) == len(actual) and all(
        kind == live_kind and text == live_text and (heading_id is None or heading_id == live_id)
        for (kind, heading_id, text), (live_kind, live_id, live_text) in zip(expected, actual))


def _locate(expected, span, actual, objects):
    first, last = span
    width = last - first
    if width < 1:
        raise DocsEditError("Mutation scope has no stable boundary; plan and review again.")
    section = _section(expected, first)
    candidates = [start for start in range(len(actual) - width + 1)
                  if (first != 0 or start == 0)
                  and (last != len(expected) or start + width == len(actual))
                  and _matches(expected[first:last], actual[start:start + width], objects)
                  and _same_section(section, _section(actual, start))]
    if len(candidates) != 1:
        raise DocsEditError("Reviewed scope or its boundary changed or is ambiguous; plan and review again.")
    return candidates[0], candidates[0] + width


def _signature(stage):
    before = window(stage)
    after = window(stage, after=True)
    relative = {k: stage[k] - before[0] for k in ("index", "at", "destination") if k in stage}
    relative["range"] = [i - before[0] for i in stage["range"]]
    metadata = {k: v for k, v in stage.items() if k not in
                {"before", "after", "anchor_before", "anchor_after", "guard_range", *relative}}
    return (metadata, relative, stage["before"][slice(*before)], stage["after"][slice(*after)],
            _section(stage["before"], before[0]), before[0] == 0, before[1] == len(stage["before"]))


def _outside(nodes, spans):
    remaining = []
    cursor = 0
    for first, last in spans:
        if first < cursor:
            raise DocsEditError("Reviewed scopes overlap or changed order; inspect the document.")
        remaining.append(nodes[cursor:first])
        cursor = last
    return [*remaining, nodes[cursor:]]


@dataclass(frozen=True)
class Snapshot:
    document: dict
    nodes: list
    outside_context: str
    other_tabs: dict


@dataclass(frozen=True)
class Batch:
    stage: dict
    expected: list
    before: Snapshot
    before_span: tuple[int, int]
    result_span: tuple[int, int]
    outside_before_write: list[str]


def _snapshot(document, plan, *, writable=False):
    if document.get("documentId") != plan["document_id"] or (writable and not document.get("revisionId")):
        raise DocsEditError("Expected the reviewed document and a current writable revision.")
    tab_id = plan["tab_id"]
    tab = _select(document, tab_id)
    if _has_suggestions(tab) or style_context(document, tab) != plan["style_context"]:
        raise DocsEditError("Document styles or suggestions changed; plan and review again.")
    return Snapshot(document, mutations._nodes(tab), mutations._context(document, tab),
                    mutations._other_tabs(document, tab_id))


def _outside_changes(expected, actual, spans, live_spans, objects):
    body_matches = all(_matches(before, after, objects) for before, after in
                       zip(_outside(expected.nodes, spans), _outside(actual.nodes, live_spans)))
    return [kind for kind, changed in (
        ("body", not body_matches),
        ("document_context", expected.outside_context != actual.outside_context),
        ("other_tabs", expected.other_tabs != actual.other_tabs),
    ) if changed]


def _approved(plan, nodes):
    return Snapshot({}, nodes, plan["context"], plan["other_tabs"])


def preflight(document, plan):
    _snapshot(document, plan, writable=True)
    rebuilt = mutations.plan_mutations(document, operations=plan["operations"],
                                      tab_id=plan["tab_id"], concurrency="scoped").to_dict()
    if (rebuilt["assets"] != plan["assets"] or
            [_signature(s) for s in rebuilt["stages"]] != [_signature(s) for s in plan["stages"]]):
        raise DocsEditError("Reviewed scope or asset changed; plan and review again.")


def _final_windows(plan):
    flags = [False] * len(plan["before"])
    for stage in plan["stages"]:
        first, last = window(stage)
        start, end = window(stage, after=True)
        flags[first:last] = [True] * (end - start)
    spans = []
    for i, changed in enumerate(flags):
        if changed:
            if spans and spans[-1][1] == i:
                spans[-1] = (spans[-1][0], i + 1)
            else:
                spans.append((i, i + 1))
    return spans


def verify(document, plan, objects):
    live = _snapshot(document, plan)
    spans = _final_windows(plan)
    relocated = [_locate(plan["after"], span, live.nodes, objects) for span in spans]
    return _outside_changes(_approved(plan, plan["after"]), live, spans, relocated, objects)


def _check_anchor(nodes, anchor, position):
    parent = anchor
    while parent:
        if parent.get("operation_id"):
            return
        parent = parent.get("within_heading")
    if mutations._find(nodes, anchor) != position:
        raise DocsEditError("Reviewed anchor no longer resolves to the same scope.")


def _check_target(nodes, operation, stage, index, live_span):
    """Resolve the original selector against the live, already matched window."""
    anchor = operation["anchor"]
    if anchor.get("kind") == "table_cell" and "cell" in stage:
        source = stage["before"][stage["index"]].get("cell_source")
        candidates = nodes
        if source is not None:
            candidates = list(nodes)
            candidates[index] = {**nodes[index], "cell_source": source}
        resolved, coordinates, _ = mutations._cell_target(candidates, anchor)
        if resolved != index or coordinates != tuple(stage["cell"]):
            raise DocsEditError("Reviewed table cell no longer resolves to the same scope.")
    elif stage["operation"] == "delete_empty_paragraph":
        original = {n["fingerprint"]: n["raw"] for n in nodes}
        candidates = list(nodes)
        reviewed = stage["before"][slice(*window(stage))]
        for live_index, expected in zip(range(*live_span), reviewed):
            if "operation_id" in expected:
                candidates[live_index] = {**nodes[live_index], "operation_id": expected["operation_id"]}
        resolved, boundaries = mutations._empty_target(candidates, anchor, original)
        if resolved != index or boundaries != live_span:
            raise DocsEditError("Reviewed empty paragraph no longer resolves to the same scope.")
    else:
        _check_anchor(nodes, anchor, index)


def prepare(document, plan, stage, operation, phase, objects, intermediate):
    live = _snapshot(document, plan, writable=True)
    initial = phase == stage["phases"][0]
    if initial:
        baseline, span = _approved(plan, stage["before"]), window(stage)
    else:
        baseline, span = intermediate
    live_span = _locate(baseline.nodes, span, live.nodes, objects)
    outside = _outside_changes(baseline, live, [span], [live_span], objects)
    shift = live_span[0] - window(stage)[0]
    rebased = {**stage, "planned_index": stage["index"]}
    for key in ("at", "destination", "index"):
        if key in stage:
            rebased[key] += shift
    rebased["range"] = [i + shift for i in stage["range"]]
    if initial:
        _check_target(live.nodes, operation, stage, rebased["index"], live_span)
        if "last" in operation:
            _check_anchor(live.nodes, operation["last"], rebased["range"][1] - 1)
        if stage["operation"] == "move_paragraphs":
            destination = rebased["destination"] - (operation.get("position", "after") == "after")
            _check_anchor(live.nodes, operation["destination"], destination)
    after_span = window(stage, after=True)
    approved_result = stage["after"][slice(*after_span)]
    expected = mutations._expected(live.nodes[:live_span[0]]) + approved_result + mutations._expected(live.nodes[live_span[1]:])
    result_span = live_span[0], live_span[0] + len(approved_result)
    return Batch(rebased, expected, live, live_span, result_span, outside)


def readback(document, plan, stage, phase, batch, revision, objects):
    live = _snapshot(document, plan, writable=True)
    expected = batch.expected
    if not revision:
        raise DocsEditError("Missing post-write revision; inspect before continuing.")
    if phase != stage["phases"][-1]:
        if live.document["revisionId"] != revision:
            raise DocsEditError("Revision changed before intermediate table readback; inspect before continuing.")
        expected = mutations._table_intermediate_expected(live.nodes, expected, batch.stage["at"], phase)
    live_span = _locate(expected, batch.result_span, live.nodes, objects)
    outside = _outside_changes(batch.before, live, [batch.before_span], [live_span], objects)
    return (live, live_span), outside
