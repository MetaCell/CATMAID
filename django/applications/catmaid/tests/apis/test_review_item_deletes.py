import json
from io import StringIO

from guardian.shortcuts import assign_perm

from catmaid.control import annotation
from catmaid.models import ClassInstanceClassInstance, Treenode
from catmaid.state import make_nocheck_state
from catmaid.tests.review_item_helpers import label_nodes

from .common import CatmaidApiTestCase, CatmaidApiTransactionTestCase


SWC = "1 0 0 0 0 1 -1\n2 0 1 0 0 1 1\n"


class ReviewItemDeleteTests(CatmaidApiTestCase):
    """NGLASS-2386 (spec 8.4): deleting a node a review item points at needs the viewer's
    confirmation, from any client."""

    def setUp(self):
        super().setUp()
        self.fake_authentication()
        label_nodes(self.test_project_id, [349])

    def delete_node(self, treenode_id, **extra):
        return self.client.post(f"/{self.test_project_id}/treenode/delete",
                                {"treenode_id": treenode_id, "state": make_nocheck_state(), **extra})

    def test_labelled_node_is_refused_with_its_id(self):
        response = self.delete_node(349)
        body = json.loads(response.content.decode())
        self.assertEqual((409, "ReviewItemNodesProtected", [349]), (response.status_code, body["type"], body["meta"]["treenode_ids"]),
                         "The viewer turns this into a confirmation")
        self.assertTrue(Treenode.objects.filter(pk=349).exists(), "Nothing is deleted")

    def test_task_link_blocks_delete_before_review_item_confirmation(self):
        treenode_id = 2437  # The only treenode of fixture skeleton 2433.
        neuron_id = ClassInstanceClassInstance.objects.get(
            project_id=self.test_project_id, class_instance_a_id=2433,
            relation__relation_name="model_of",
        ).class_instance_b_id
        task_label = (
            "neuroglass:study:00000000-0000-0000-0000-000000000001"
            ":task:00000000-0000-0000-0000-000000000002"
        )
        annotation._annotate_entities(
            self.test_project_id, [neuron_id], {task_label: {"user_id": self.test_user_id}},
        )
        label_nodes(self.test_project_id, [treenode_id])

        response = self.delete_node(treenode_id)
        self.assertEqual(409, response.status_code)
        self.assertEqual("TaskSkeletonDeletionConflict", response.json()["type"])
        self.assertTrue(Treenode.objects.filter(pk=treenode_id).exists())

    def test_confirmed_delete_goes_through(self):
        self.assertEqual(200, self.delete_node(349, confirm_review_items="true").status_code, "The user confirmed")
        self.assertFalse(Treenode.objects.filter(pk=349).exists(), "The node is gone")

    def test_batch_delete_checks_review_item_confirmation_before_deleting_any_node(self):
        created = self.client.post(f"/{self.test_project_id}/treenodes/create-batch", {
            "parent_id": 349, "state": make_nocheck_state(),
            "nodes": json.dumps([[1, 2, 3, -1], [4, 5, 6, 0]]),
        })
        self.assertEqual(200, created.status_code, created.content)
        nodes = created.json()["treenode_ids"]
        label_nodes(self.test_project_id, [nodes[-1]])
        url = f"/{self.test_project_id}/treenodes/delete-batch"
        params = {"treenode_ids": nodes, "state": make_nocheck_state()}

        response = self.client.post(url, params)

        self.assertEqual(409, response.status_code, response.content)
        self.assertEqual("ReviewItemNodesProtected", response.json()["type"], "Use the ordinary review-item conflict")
        self.assertEqual([nodes[-1]], response.json()["meta"]["treenode_ids"], "Only the tagged leaf needs protection")
        self.assertEqual(2, Treenode.objects.filter(pk__in=nodes).count(), "The whole batch stays intact")
        confirmed = self.client.post(url, {**params, "confirm_review_items": "true"})
        self.assertEqual(200, confirmed.status_code, confirmed.content)
        self.assertFalse(Treenode.objects.filter(pk__in=nodes).exists(), "The confirmed request deletes both nodes")

    def test_unlabelled_nodes_are_unaffected(self):
        self.assertEqual(200, self.delete_node(13).status_code, "Other nodes delete as before")


class ReviewItemNeuronDeleteTests(CatmaidApiTransactionTestCase):
    """NGLASS-2386 (spec 8.4): deleting a neuron or skeleton, or replacing it on import, would
    remove every node of it, so any labelled node needs the same confirmation. CATMAID runs these
    deletes in their own transaction, hence a transaction test case."""

    def setUp(self):
        super().setUp()
        self.fake_authentication()
        label_nodes(self.test_project_id, [349])

    def test_neuron_and_skeleton_deletes_are_refused_when_any_node_is_labelled(self):
        self.assertEqual(409, self.client.post(f"/{self.test_project_id}/neuron/2/delete").status_code, "Neuron 2 models skeleton 1")
        self.assertEqual(409, self.client.post(f"/{self.test_project_id}/skeletons/1/delete").status_code, "Same skeleton by its ID")
        self.assertTrue(Treenode.objects.filter(skeleton_id=1).exists(), "Nothing is deleted")

    def test_confirmed_skeleton_delete_goes_through(self):
        response = self.client.post(f"/{self.test_project_id}/skeletons/1/delete", {"confirm_review_items": "true"})
        self.assertEqual(200, response.status_code, "The user confirmed")
        self.assertFalse(Treenode.objects.filter(skeleton_id=1).exists(), "The skeleton is gone")

    def test_replacing_a_labelled_skeleton_by_import_is_refused(self):
        assign_perm("can_import", self.test_user, self.test_project)
        response = self.client.post(f"/{self.test_project_id}/skeletons/import",
                                    {"file.swc": StringIO(SWC), "name": "replacement", "neuron_id": 2, "force": True})
        self.assertEqual(409, response.status_code, "Replacing neuron 2's skeleton 1 would delete labelled node 349")
        self.assertTrue(Treenode.objects.filter(pk=349).exists(), "The old skeleton is untouched")

    def test_replacing_a_labelled_skeleton_by_its_id_is_refused(self):
        assign_perm("can_import", self.test_user, self.test_project)
        response = self.client.post(f"/{self.test_project_id}/skeletons/import",
                                    {"file.swc": StringIO(SWC), "name": "replacement", "skeleton_id": 1, "force": True})
        self.assertEqual(409, response.status_code, "Replacing skeleton 1 by ID would delete labelled node 349")
        self.assertTrue(Treenode.objects.filter(pk=349).exists(), "The old skeleton is untouched")
