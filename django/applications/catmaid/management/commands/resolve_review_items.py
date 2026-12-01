"""Place NeuroGlass review items on the project's treenodes by position, and label them (NGLASS-2386).

Each review item is one or two points in project space (nm). The coordinates are converted to
the same 32-bit floats CATMAID uses to store treenode positions. A point matches when exactly one
treenode has that stored position. The command reports skipped rows and labels the matched nodes
in the same transaction as the lookup.
"""
import gzip
import json
from pathlib import Path
from typing import NamedTuple

from django.core.management.base import BaseCommand, CommandError
from django.db import connection, transaction

from catmaid.models import User
from catmaid.review_items import label_treenodes

BATCH = 1_000
MAX_REPORTED = 100
MERGE_ERROR, SPLIT_ERROR = "merge_error", "split_error"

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
        for start in range(0, len(positions), BATCH):
            batch = positions[start:start + BATCH]
            cursor.execute(NODES_AT_POSITION, {
                "project": project_id, "idx": list(range(start, start + len(batch))),
                "x": [x for x, _, _ in batch], "y": [y for _, y, _ in batch], "z": [z for _, _, z in batch],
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


class Command(BaseCommand):
    help = ("Match review-item points to treenodes at CATMAID's stored precision (positions in nm, one JSON "
            "row per line, gzipped) and label the matches. Rows that cannot be placed are skipped and "
            "reported. If none can be placed, the command fails before labelling any nodes.")

    def add_arguments(self, parser):
        parser.add_argument("--project-id", type=int, required=True)
        parser.add_argument("--label", required=True)
        parser.add_argument("--points", type=Path, required=True)
        parser.add_argument("--resolved", type=Path, required=True)
        parser.add_argument("--result", type=Path, required=True)
        parser.add_argument("--user-id", type=int, help="Owner of new label links; defaults to the first superuser")

    def handle(self, *args, **options):
        project_id, result_path = options["project_id"], options["result"]
        user = (User.objects.get(pk=options["user_id"]) if options["user_id"]
                else User.objects.filter(is_superuser=True).order_by("pk").first())
        if user is None:
            raise CommandError("No user to own the labels; pass --user-id")
        with gzip.open(options["points"], "rt") as handle:
            records = [json.loads(line) for line in handle if line.strip()]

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
                points = [{**point, "anchor_id": found[0].id}
                          for point, found in zip(record["points"], nodes)]
                if record["kind"] == MERGE_ERROR:
                    child = nodes[0][0]
                    points[0]["role"] = "b"
                    points.insert(0, {
                        "role": "a", "anchor_id": child.parent_id,
                        "x": child.parent_x, "y": child.parent_y, "z": child.parent_z,
                    })
                resolved.append({**record, "points": points})
            report = {"resolved": len(resolved), "skipped": skipped[:MAX_REPORTED], "skipped_count": len(skipped)}
            if not resolved:
                result_path.write_text(json.dumps({
                    "outcome": "failed", "category": "review_items_unresolved", **report,
                    "message": f"None of the {len(records)} rows could be placed on a node of project {project_id}",
                }))
                raise CommandError(f"No review item could be placed; {len(skipped)} rows skipped, nothing labelled")
            anchors = [point["anchor_id"] for record in resolved for point in record["points"]]
            labelled, already = label_treenodes(project_id, options["label"], anchors, user)

        with gzip.open(options["resolved"], "wt") as handle:
            handle.writelines(json.dumps(record) + "\n" for record in resolved)
        result = {"outcome": "succeeded", **report, "labelled": labelled, "already": already}
        result_path.write_text(json.dumps(result))
        self.stdout.write(json.dumps(result))
