# -*- coding: utf-8 -*-

import json
from unittest import mock

from django.core.serializers.json import DjangoJSONEncoder

from catmaid.control.annotation import _annotate_entities
from catmaid.control.common import get_class_to_id_map
from catmaid.models import (ClassInstance, ClassInstanceClassInstance, Log,
        SkeletonSummary, Treenode, User)
from catmaid.state import make_nocheck_state

from .common import CatmaidApiTestCase


# The only leaf of skeleton 1, which models neuron 2.
PARENT_ID = 349


class TreenodeBatchApiTests(CatmaidApiTestCase):

    def create_batch(self, nodes, **params):
        return self.client.post(f'/{self.test_project_id}/treenodes/create-batch', {
            'nodes': json.dumps(nodes),
            'state': make_nocheck_state(),
            **params,
        })

    def counts(self):
        """The number of treenodes, skeletons and neurons."""
        class_map = get_class_to_id_map(self.test_project_id)
        class_instances = ClassInstance.objects.filter(project=self.test_project_id)
        return (
            Treenode.objects.count(),
            class_instances.filter(class_column=class_map['skeleton']).count(),
            class_instances.filter(class_column=class_map['neuron']).count(),
        )

    def neuron_of(self, skeleton_id):
        return ClassInstanceClassInstance.objects.get(
                class_instance_a=skeleton_id,
                relation__relation_name='model_of').class_instance_b_id

    def lock_for_another_user(self, neuron_id):
        _annotate_entities(self.test_project_id, [neuron_id], {
            'locked': {'user_id': User.objects.get(username='admin').id},
        })

    def test_create_batch_new_skeleton(self):
        self.fake_authentication()
        treenodes, skeletons, neurons = self.counts()

        response = self.create_batch(
                [[1, 2, 3, -1], [4, 6, 3, 0, 2.5, 4], [4, 6, 15, 1]])

        self.assertStatus(response)
        result = response.json()
        ids = result['treenode_ids']
        self.assertEqual(3, len(ids))
        self.assertEqual((treenodes + 3, skeletons + 1, neurons + 1), self.counts())
        nodes = Treenode.objects.in_bulk(ids)
        self.assertEqual([None, ids[0], ids[1]], [nodes[i].parent_id for i in ids])
        self.assertEqual([(1, 2, 3), (4, 6, 3), (4, 6, 15)],
                [(nodes[i].location_x, nodes[i].location_y, nodes[i].location_z) for i in ids])
        # Rows without radius and confidence get 0, as treenode/create does.
        self.assertEqual([(0, 0), (2.5, 4), (0, 0)],
                [(nodes[i].radius, nodes[i].confidence) for i in ids])
        self.assertEqual({result['skeleton_id']}, {node.skeleton_id for node in nodes.values()})

        self.assertTrue(result['created_neuron'])
        self.assertEqual(self.neuron_of(result['skeleton_id']), result['neuron_id'])
        self.assertIsNone(result['parent_edition_time'])
        neuron_log = Log.objects.get(project=self.test_project_id,
                operation_type='create_neuron',
                freetext=f"Create neuron {result['neuron_id']} and skeleton {result['skeleton_id']}")
        self.assertEqual((1, 2, 3), (neuron_log.location.x, neuron_log.location.y,
                neuron_log.location.z))

        # The summary trigger saw every node and joined each to its parent.
        summary = SkeletonSummary.objects.get(skeleton_id=result['skeleton_id'])
        self.assertEqual(3, summary.num_nodes)
        self.assertAlmostEqual(5 + 12, summary.cable_length, places=3)

    def test_create_batch_appends_under_parent(self):
        self.fake_authentication()
        parent = Treenode.objects.get(pk=PARENT_ID)
        num_nodes = SkeletonSummary.objects.get(skeleton_id=parent.skeleton_id).num_nodes
        treenodes, skeletons, neurons = self.counts()

        response = self.create_batch([[1, 2, 3, -1], [4, 5, 6, 0]], parent_id=PARENT_ID)

        self.assertStatus(response)
        result = response.json()
        first, second = result['treenode_ids']
        self.assertTreenodeHasProperties(first, PARENT_ID, parent.skeleton_id)
        self.assertTreenodeHasProperties(second, first, parent.skeleton_id)
        self.assertEqual(parent.skeleton_id, result['skeleton_id'])
        self.assertEqual(self.neuron_of(parent.skeleton_id), result['neuron_id'])
        self.assertFalse(result['created_neuron'])
        self.assertEqual(DjangoJSONEncoder().default(parent.edition_time),
                result['parent_edition_time'])
        self.assertEqual((treenodes + 2, skeletons, neurons), self.counts())
        self.assertEqual(num_nodes + 2,
                SkeletonSummary.objects.get(skeleton_id=parent.skeleton_id).num_nodes)

    def test_create_batch_tree(self):
        self.fake_authentication()

        response = self.create_batch(
                [[0, 0, 0, -1], [1, 0, 0, 0], [0, 1, 0, 0], [0, 2, 0, 2]])

        self.assertStatus(response)
        ids = response.json()['treenode_ids']
        parents = dict(Treenode.objects.filter(id__in=ids).values_list('id', 'parent_id'))
        self.assertEqual([None, ids[0], ids[0], ids[2]], [parents[i] for i in ids])

    def test_create_batch_rejects_forward_parent_index(self):
        self.fake_authentication()
        before = self.counts()

        for nodes in ([[0, 0, 0, -1], [1, 0, 0, 1]],
                      [[0, 0, 0, -1], [1, 0, 0, 2], [2, 0, 0, 0]]):
            with self.subTest(nodes=nodes):
                response = self.create_batch(nodes)

                self.assertStatus(response, code=400)
                self.assertEqual(before, self.counts())

    def test_create_batch_rejects_two_roots_without_parent(self):
        self.fake_authentication()
        before = self.counts()

        response = self.create_batch([[0, 0, 0, -1], [1, 0, 0, 0], [2, 0, 0, -1]])

        self.assertStatus(response, code=400)
        self.assertEqual(before, self.counts())

    def test_create_batch_rejects_stale_parent_state(self):
        self.fake_authentication()
        parent = Treenode.objects.get(pk=PARENT_ID)
        before = self.counts()

        stale_state = {'parent': [PARENT_ID, '2000-01-01T00:00:00Z']}
        response = self.create_batch([[1, 2, 3, -1]], parent_id=PARENT_ID,
                state=json.dumps(stale_state))

        self.assertStatus(response, code=400)
        self.assertEqual('StateMatchingError', response.json()['type'])
        self.assertEqual(before, self.counts())

        # The parent's current edition time passes the same check.
        current_state = {'parent': [PARENT_ID,
                DjangoJSONEncoder().default(parent.edition_time)]}
        response = self.create_batch([[1, 2, 3, -1]], parent_id=PARENT_ID,
                state=json.dumps(current_state))

        self.assertStatus(response)

    def test_create_batch_is_atomic(self):
        self.fake_authentication()
        before = self.counts()

        # JSON.stringify sends NaN and infinities as null.
        for value in (float('nan'), float('-inf'), None):
            with self.subTest(value=value):
                response = self.create_batch(
                        [[0, 0, 0, -1], [value, 0, 0, 0], [2, 0, 0, 1]])

                self.assertStatus(response, code=400)
                self.assertEqual(before, self.counts())

    def test_create_batch_rejects_more_than_the_limit(self):
        self.fake_authentication()
        before = self.counts()

        with mock.patch('catmaid.control.treenode.MAX_BATCH_NODES', 2):
            response = self.create_batch([[0, 0, 0, -1], [1, 0, 0, 0], [2, 0, 0, 1]])
            self.assertStatus(response, code=400)
            self.assertEqual(before, self.counts())

            response = self.create_batch([[0, 0, 0, -1], [1, 0, 0, 0]])
            self.assertStatus(response)

    def test_create_batch_refuses_a_parent_the_user_cannot_edit(self):
        self.fake_authentication()
        parent = Treenode.objects.get(pk=PARENT_ID)
        self.lock_for_another_user(self.neuron_of(parent.skeleton_id))
        before = self.counts()

        response = self.create_batch([[1, 2, 3, -1]], parent_id=PARENT_ID)

        self.assertStatus(response, code=403)
        self.assertEqual('PermissionError', response.json()['type'])
        self.assertEqual(before, self.counts())

    def test_create_batch_refuses_a_neuron_the_user_cannot_edit(self):
        self.fake_authentication()
        neuron_id = self.neuron_of(Treenode.objects.get(pk=PARENT_ID).skeleton_id)
        self.lock_for_another_user(neuron_id)
        before = self.counts()

        response = self.create_batch([[1, 2, 3, -1]], useneuron=neuron_id)

        # The skeleton created before the neuron's edit check is rolled back.
        self.assertStatus(response, code=403)
        self.assertEqual('PermissionError', response.json()['type'])
        self.assertEqual(before, self.counts())
