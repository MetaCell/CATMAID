"""Place NeuroGlass review items on the project's treenodes by position, and label them (NGLASS-2386).

Each review item is one or two points in project space (nm). The coordinates are converted to
the same 32-bit floats CATMAID uses to store treenode positions. A point matches when exactly one
treenode has that stored position. The command reports skipped rows and labels the matched nodes
in the same transaction as the lookup.
"""
import json
from typing import NamedTuple

from django.db import connection, transaction
from django.http import JsonResponse
from django.views.decorators.http import require_POST

from catmaid.control.authentication import PermissionError, requires_user_role
from catmaid.error import ClientError
from catmaid.models import UserRole
from catmaid.review_items import REVIEW_ITEM_LABEL, label_treenodes

MAX_ROWS = 500
FLOAT32_MAX = 3.4028234663852886e38
MERGE_ERROR, SPLIT_ERROR, OTHER = "merge_error", "split_error", "other"
POINT_COUNTS = {MERGE_ERROR: (1,), SPLIT_ERROR: (2,), OTHER: (1, 2)}

# Use the treenode_edge GiST index to narrow the search and then compare the node coordinates.
# Two nodes at the same stored position are enough to report ambiguity.
NODES_AT_POSITION = """
    SELECT p.idx, t.id, t.skeleton_id, t.parent_id,
           parent.location_x, parent.location_y, parent.location_z
    FROM unnest(%(idx)s::int[], %(x)s::real[], %(y)s::real[], %(z)s::real[]) AS p(idx, x, y, z)
    CROSS JOIN LATERAL (
        SELECT t.id, t.skeleton_id, t.parent_id
        FROM treenode_edge e
        JOIN treenode t ON t.id = e.id AND t.project_id = e.project_id
        WHERE e.project_id = %(project)s
          AND e.edge &&& ST_MakePoint(p.x, p.y, p.z)
          AND t.location_x = p.x
          AND t.location_y = p.y
          AND t.location_z = p.z
        LIMIT 2
    ) t
    LEFT JOIN treenode parent ON parent.id = t.parent_id AND parent.project_id = %(project)s
"""


class LocatedNode(NamedTuple):
    id: int
    skeleton_id: int
    parent_id: int | None
    parent_x: float | None
    parent_y: float | None
    parent_z: float | None


def nodes_at_positions(project_id: int, positions: list[tuple[float, float, float]]):
    """Return up to two matches with their parents at each stored position."""
    found = [[] for _ in positions]
    with connection.cursor() as cursor:
        cursor.execute(NODES_AT_POSITION, {
            "project": project_id, "idx": list(range(len(positions))),
            "x": [x for x, _, _ in positions], "y": [y for _, y, _ in positions], "z": [z for _, _, z in positions],
        })
        for index, *node in cursor.fetchall():
            found[index].append(LocatedNode(*node))
    return found


def skip_reason(record: dict, nodes: list[list[LocatedNode]]) -> str | None:
    """Why a row cannot be placed, given the candidates of each of its points; None when it can."""
    for point, candidates in zip(record["points"], nodes):
        if not candidates:
            return "no_node_at_position"
        if len(candidates) > 1:
            return "ambiguous_position"
        if point.get("anchor") is not None and int(point["anchor"]) != candidates[0].id:
            return "anchor_mismatch"
    if record["kind"] == MERGE_ERROR and nodes[0][0].parent_id is None:
        return "merge_node_is_root"
    if record["kind"] == SPLIT_ERROR and len({candidates[0].skeleton_id for candidates in nodes}) == 1:
        return "split_same_skeleton"
    return None


def parse_rows(body):
    try:
        rows = json.loads(body)["rows"]
    except (KeyError, TypeError, ValueError) as error:
        raise ClientError("Expected a JSON body with review item rows") from error
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
        raise ClientError(f"Expected 1 to {MAX_ROWS} review item rows")
    lines = set()
    for row in rows:
        if not isinstance(row, dict):
            raise ClientError("Expected a review item row")
        line, kind, points = row.get("line"), row.get("kind"), row.get("points")
        if type(line) is not int or line < 2 or line in lines:
            raise ClientError("Each row needs a unique CSV line number")
        lines.add(line)
        if not isinstance(kind, str) or not isinstance(points, list) or len(points) not in POINT_COUNTS.get(kind, ()):
            raise ClientError(f"Invalid kind or point count for row {line}")
        for point in points:
            if not isinstance(point, dict) or any(
                type(value := point.get(axis)) not in (int, float) or not -FLOAT32_MAX <= value <= FLOAT32_MAX
                for axis in ("x", "y", "z")
            ):
                raise ClientError(f"Invalid coordinates for row {line}")
            anchor = point.get("anchor")
            if anchor is not None and (type(anchor) is not int or not 0 < anchor < 2**63):
                raise ClientError(f"Invalid anchor for row {line}")
    return rows


@require_POST
@requires_user_role(UserRole.Annotate)
def resolve_review_items(request, project_id):
    """Resolve a batch of normalized positions and tag the matched nodes."""
    project_id = int(project_id)
    claims = getattr(request, "neuroglass_identity", {})
    if (not getattr(request, "_is_token_authenticated", False)
            or claims.get("review_item_import") is not True or claims.get("project") != project_id):
        raise PermissionError("A NeuroGlass review import grant for this project is required")
    records = parse_rows(request.body)
    with transaction.atomic():
        positions = [(point["x"], point["y"], point["z"]) for record in records for point in record["points"]]
        candidates = iter(nodes_at_positions(project_id, positions))
        resolved, skipped = [], []
        for record in records:
            nodes = [next(candidates) for _ in record["points"]]
            reason = skip_reason(record, nodes)
            if reason:
                skipped.append({"line": record["line"], "reason": reason})
                continue
            points = [{"role": role, "x": point["x"], "y": point["y"], "z": point["z"], "anchor_id": found[0].id}
                      for role, point, found in zip(("a", "b"), record["points"], nodes)]
            if record["kind"] == MERGE_ERROR:
                child = nodes[0][0]
                points[0]["role"] = "b"
                points.insert(0, {
                    "role": "a", "anchor_id": child.parent_id,
                    "x": child.parent_x, "y": child.parent_y, "z": child.parent_z,
                })
            resolved.append({"line": record["line"], "points": points})
        anchors = [point["anchor_id"] for record in resolved for point in record["points"]]
        labelled, already = label_treenodes(project_id, REVIEW_ITEM_LABEL, anchors, request.user)
    return JsonResponse({"resolved": resolved, "skipped": skipped, "labelled": labelled, "already": already})
