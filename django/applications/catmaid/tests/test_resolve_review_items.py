import json

from django.test import RequestFactory, TestCase
from django.urls import resolve
from guardian.shortcuts import assign_perm

from catmaid.control.authentication import PermissionError
from catmaid.error import ClientError
from catmaid.models import Project, Treenode, TreenodeClassInstance, User
from catmaid.tests.common import init_consistent_data

LABEL = "neuroglass:review-item"
PROJECT = 3


def point(x, y, z, anchor=None):
    return {"x": x, "y": y, "z": z, "anchor": anchor}


def row(line, kind, *points):
    return {"line": line, "kind": kind, "points": list(points)}


class ResolveReviewItemsApiTests(TestCase):
    """NGLASS-2386 (planning page, phase 2 model): review items arrive as positions in nm, and the
    import matches each point to a unique stored float32 position in the study's project. It labels
    the matched nodes in the same transaction. Rows that cannot be placed are skipped with a reason.
    If no rows resolve, the batch writes no labels. In fixture project 3, skeleton 1
    is the chain 7 (root, 3590,3240,0) → 11 (3600,3250,9) → 13 (3600,3250,18) → 15 (3590,3250,27)."""
    fixtures = ["catmaid_testdata"]

    def setUp(self):
        init_consistent_data()
        self.user = User.objects.create(username="review-item-resolver")
        for project in Project.objects.filter(pk__in=(1, PROJECT)):
            assign_perm("can_annotate", self.user, project)
            assign_perm("can_annotate_with_token", self.user, project)

    def resolve(self, rows, project_id=PROJECT, *, allowed=True, grant_project=None):
        url = f"/{project_id}/review-items/resolve"
        request = RequestFactory().post(url, {"rows": rows}, content_type="application/json")
        request.user = self.user
        if allowed:
            request.neuroglass_identity = {"review_item_import": True, "project": grant_project or project_id}
            request._is_token_authenticated = True
        match = resolve(url)
        response = match.func(request, **match.kwargs)
        self.assertEqual(200, response.status_code, "A valid batch returns a resolution report")
        self.result = json.loads(response.content)
        self.resolved = self.result["resolved"]
        return self.result

    def anchors(self):
        return [[each["anchor_id"] for each in record["points"]] for record in self.resolved]

    def skipped(self):
        return [(each["line"], each["reason"]) for each in self.result["skipped"]]

    def label_links(self):
        return TreenodeClassInstance.objects.filter(
            project_id=PROJECT, relation__relation_name="labeled_as",
            class_instance__name=LABEL,
        )

    def labelled_ids(self):
        return set(self.label_links().values_list("treenode_id", flat=True))

    def test_split_resolves_one_node_and_its_parent(self):
        result = self.resolve([row(2, "split_suggestion", point(3600.0, 3250.0, 9.0))])
        self.assertEqual([("a", 7, 3590), ("b", 11, 3600)], [
            (point["role"], point["anchor_id"], point["x"]) for point in self.resolved[0]["points"]
        ], "The edge includes the parent and the supplied node")
        self.assertEqual((1, []), (len(result["resolved"]), result["skipped"]),
                         "One row placed, none skipped")
        self.assertEqual({7, 11}, self.labelled_ids(), "Both ends of the edge are labelled and protected")

    def test_merge_and_other_preserve_the_supplied_nodes(self):
        first = point(3600, 3250, 9)
        second = point(1065, 3035, 0)
        self.resolve([row(2, "merge_suggestion", second, first),
                      row(3, "other", first),
                      row(4, "other", first, second)])
        self.assertEqual([[237, 11], [11], [11, 237]], self.anchors())
        self.assertEqual({11, 237}, self.labelled_ids())

    def test_invalid_kinds_and_point_counts_reject_the_batch(self):
        first = point(3600, 3250, 9)
        second = point(1065, 3035, 0)
        for invalid in (
            row(3, "merge_error", first),
            row(3, "split_error", first, second),
            row(3, "merge_suggestion", first),
            row(3, "split_suggestion", first, second),
            row(3, "other"),
            row(3, "other", first, second, first),
        ):
            with self.subTest(invalid=invalid):
                with self.assertRaisesMessage(ClientError, "Invalid kind or point count for row 3"):
                    self.resolve([row(2, "other", first), invalid])
        self.assertEqual(set(), self.labelled_ids())

    def test_float32_match_wins_with_two_nearby_nodes(self):
        Treenode.objects.filter(pk__in=[11, 13]).update(location_x=16_777_218, location_z=27)
        Treenode.objects.filter(pk=15).update(location_x=16_777_216)

        self.resolve([row(2, "split_suggestion", point(16_777_217.0, 3250.0, 27.0))])

        self.assertEqual([[13, 15]], self.anchors())
        self.assertEqual({13, 15}, self.labelled_ids())

    def test_nodes_at_same_stored_position_are_ambiguous(self):
        Treenode.objects.filter(pk=13).update(location_z=9)

        self.resolve([row(2, "split_suggestion", point(3600.0, 3250.0, 9.0, anchor=11)),
                      row(3, "split_suggestion", point(3590.0, 3250.0, 27.0))])

        self.assertEqual([(2, "ambiguous_position")], self.skipped())
        self.assertEqual([[13, 15]], self.anchors())
        self.assertEqual({13, 15}, self.labelled_ids())

    def test_nearby_node_at_different_position_is_skipped(self):
        self.resolve([row(2, "split_suggestion", point(3600.0, 3250.0, 10.0)),
                      row(3, "split_suggestion", point(3600.0, 3250.0, 9.0))])

        self.assertEqual([(2, "no_node_at_position")], self.skipped())
        self.assertEqual([[7, 11]], self.anchors())

    def test_given_anchor_must_match(self):
        self.resolve([row(2, "split_suggestion", point(3600.0, 3250.0, 9.0, anchor=13)),
                      row(3, "split_suggestion", point(3600.0, 3250.0, 18.0, anchor=13))])
        self.assertEqual([(2, "anchor_mismatch")], self.skipped(),
                         "The file says node 13 but the position holds node 11: the row is not trusted")
        self.assertEqual([[11, 13]], self.anchors(), "A matching anchor resolves the cut target and its parent")

    def test_split_suggestion_at_root_is_skipped(self):
        self.resolve([row(2, "split_suggestion", point(3590.0, 3240.0, 0.0)),
                       row(3, "split_suggestion", point(3600.0, 3250.0, 9.0))])
        self.assertEqual([(2, "split_node_is_root")], self.skipped(),
                         "A root has no parent edge to split")

    def test_merge_suggestion_on_one_skeleton_is_skipped(self):
        self.resolve([row(2, "merge_suggestion", point(3600.0, 3250.0, 9.0), point(3600.0, 3250.0, 18.0)),
                      row(3, "merge_suggestion", point(3600.0, 3250.0, 9.0), point(1065.0, 3035.0, 0.0))])
        self.assertEqual([(2, "merge_same_skeleton")], self.skipped(),
                         "Joining a skeleton to itself would make a loop")
        self.assertEqual([[11, 237]], self.anchors(), "Points on skeletons 1 and 235 can be joined")

    def test_nodes_of_another_project_are_ignored(self):
        self.resolve([row(2, "split_suggestion", point(3600.0, 3250.0, 9.0))], project_id=1)
        self.assertEqual([(2, "no_node_at_position")], self.skipped(),
                         "Node 11 is in project 3; the study's project 1 has no node there")

    def test_resolved_nodes_are_labelled_once(self):
        rows = [row(2, "merge_suggestion", point(3600.0, 3250.0, 9.0), point(1065.0, 3035.0, 0.0))]
        self.resolve(rows)
        result = self.resolve(rows)
        self.assertEqual({"resolved", "skipped"}, result.keys(), "Only placement results are part of the API response")
        self.assertEqual(2, self.label_links().count(), "A re-run adds no second label")
        self.assertEqual({11, 237}, self.labelled_ids(), "Both points' nodes carry the label")

    def test_nothing_resolved_is_reported_and_labels_nothing(self):
        self.resolve([row(2, "split_suggestion", point(3590.0, 3240.0, 0.0)),
                      row(3, "split_suggestion", point(9.0, 9.0, 9.0))])
        self.assertEqual([], self.resolved, "Even an empty batch result lets the worker continue to later batches")
        self.assertEqual([(2, "split_node_is_root"), (3, "no_node_at_position")], self.skipped(),
                         "Each row says why it was skipped")
        self.assertEqual(set(), self.labelled_ids(), "Nothing is protected for items that will not exist")

    def test_requires_an_import_grant_for_the_requested_project(self):
        rows = [row(2, "split_suggestion", point(3600.0, 3250.0, 9.0))]
        with self.assertRaises(PermissionError, msg="A normal session cannot set reserved tags"):
            self.resolve(rows, allowed=False)
        with self.assertRaises(PermissionError, msg="A grant for another project cannot set reserved tags here"):
            self.resolve(rows, grant_project=PROJECT + 1)
        self.assertEqual(set(), self.labelled_ids(), "Rejected requests never write tags")

    def test_bad_rows_are_rejected_before_labelling_the_batch(self):
        rows = [row(2, "split_suggestion", point(3600, 3250, 9)),
                row(3, "other", point(1e100, 1, 1))]
        with self.assertRaisesMessage(ClientError, "Invalid coordinates for row 3"):
            self.resolve(rows)
        self.assertEqual(set(), self.labelled_ids(), "An invalid batch cannot partly tag the project")
