# -*- coding: utf-8 -*-

import json
from unittest import mock
import uuid

from django.core.serializers.json import DjangoJSONEncoder

from catmaid.control.annotation import _annotate_entities
from catmaid.control.common import get_class_to_id_map
from catmaid.models import (ClassInstance, ClassInstanceClassInstance, Log,
        Sampler, SamplerDomain, SamplerDomainType, SamplerState,
        SkeletonSummary, Treenode, TreenodeConnector, User)
from catmaid.state import (check_state, lock_nodes, make_nocheck_state,
        validate_state)

from .common import CatmaidApiTestCase


# The only leaf of skeleton 1, which models neuron 2.
PARENT_ID = 349

# The last treenodes of skeleton 1, a chain that hangs from treenode 343.
SKELETON_1_TAIL = [345, 347, 349]

# A connector of the test project.
CONNECTOR_ID = 432


class TreenodeBatchApiTests(CatmaidApiTestCase):

    def create_batch(self, nodes, **params):
        return self.client.post(f'/{self.test_project_id}/treenodes/create-batch', {
            'nodes': json.dumps(nodes),
            'state': make_nocheck_state(),
            **params,
        })

    def delete_batch(self, treenode_ids, state=None, method='post'):
        """Send treenode IDs the way the NeuroGlass viewer does."""
        send = getattr(self.client, method)
        return send(f'/{self.test_project_id}/treenodes/delete-batch', {
            **{f'treenode_ids[{index}]': treenode_id
                    for index, treenode_id in enumerate(treenode_ids)},
            'state': state or make_nocheck_state(),
        })

    def new_skeleton(self, **params):
        """Create a skeleton of three treenodes. Returns the create-batch result."""
        response = self.create_batch([[1, 2, 3, -1], [4, 6, 3, 0], [4, 6, 15, 1]],
                **params)
        self.assertStatus(response)
        return response.json()

    def append_chain(self):
        """Append a chain of three treenodes under PARENT_ID. Returns their IDs."""
        return self.new_skeleton(parent_id=PARENT_ID)['treenode_ids']

    def state_of(self, treenode_ids):
        """The multinode state of treenodes, read from the database."""
        return json.dumps([[treenode_id, DjangoJSONEncoder().default(edition_time)]
                for treenode_id, edition_time in Treenode.objects.filter(
                        id__in=treenode_ids).values_list('id', 'edition_time')])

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

    def test_create_batch_fills_missing_trailing_fields(self):
        self.fake_authentication()

        response = self.create_batch([[0, 0, 0, -1], [1, 0, 0, 0, 2.5]])

        self.assertStatus(response)
        ids = response.json()['treenode_ids']
        nodes = Treenode.objects.in_bulk(ids)
        self.assertEqual([(0, 0), (2.5, 0)],
                [(nodes[i].radius, nodes[i].confidence) for i in ids])

    def test_create_batch_rejects_rows_of_the_wrong_length(self):
        self.fake_authentication()
        before = self.counts()

        for row in ([1, 0, 0], [1, 0, 0, 0, 2.5, 4, 1]):
            with self.subTest(row=row):
                response = self.create_batch([[0, 0, 0, -1], row])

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

    def test_delete_batch_removes_appended_chain(self):
        self.fake_authentication()
        parent = Treenode.objects.get(pk=PARENT_ID)
        summary = SkeletonSummary.objects.get(skeleton_id=parent.skeleton_id)
        before = self.counts()
        chain = self.append_chain()

        response = self.delete_batch(chain)

        self.assertStatus(response)
        self.assertEqual({
            'deleted_treenode_ids': chain,
            'skeleton_id': parent.skeleton_id,
            'deleted_skeleton': False,
            'deleted_neuron': False,
            'parent_id': PARENT_ID,
            'parent_edition_time': DjangoJSONEncoder().default(parent.edition_time),
        }, response.json())
        self.assertEqual(before, self.counts())
        self.assertTrue(Treenode.objects.filter(pk=PARENT_ID).exists())
        # The summary trigger subtracted every deleted node and its edge.
        after = SkeletonSummary.objects.get(skeleton_id=parent.skeleton_id)
        self.assertEqual(summary.num_nodes, after.num_nodes)
        self.assertAlmostEqual(summary.cable_length, after.cable_length, places=3)

    def test_delete_batch_removes_new_skeleton_and_neuron(self):
        self.fake_authentication()
        before = self.counts()
        created = self.new_skeleton()

        response = self.delete_batch(created['treenode_ids'])

        self.assertStatus(response)
        self.assertEqual({
            'deleted_treenode_ids': created['treenode_ids'],
            'skeleton_id': created['skeleton_id'],
            'deleted_skeleton': True,
            'deleted_neuron': True,
            'parent_id': None,
            'parent_edition_time': None,
        }, response.json())
        self.assertEqual(before, self.counts())
        self.assertFalse(ClassInstance.objects.filter(pk=created['neuron_id']).exists())
        self.assertFalse(SkeletonSummary.objects.filter(
                skeleton_id=created['skeleton_id']).exists())
        self.assertTrue(Log.objects.filter(project=self.test_project_id,
                operation_type='remove_neuron',
                freetext=f"Deleted neuron {created['neuron_id']} and skeleton(s) "
                        f"{created['skeleton_id']}.").exists())

    def test_delete_batch_keeps_a_neuron_with_another_skeleton(self):
        self.fake_authentication()
        kept = self.new_skeleton()
        deleted = self.new_skeleton(useneuron=kept['neuron_id'])

        response = self.delete_batch(deleted['treenode_ids'])

        self.assertStatus(response)
        self.assertTrue(response.json()['deleted_skeleton'])
        self.assertFalse(response.json()['deleted_neuron'])
        self.assertFalse(ClassInstance.objects.filter(pk=deleted['skeleton_id']).exists())
        self.assertEqual(kept['neuron_id'], self.neuron_of(kept['skeleton_id']))

    def test_delete_batch_hanging_from_several_treenodes_names_no_parent(self):
        self.fake_authentication()

        # Two leaves of skeleton 2411, under treenodes 2417 and 2415.
        response = self.delete_batch([2419, 2423])

        self.assertStatus(response)
        self.assertIsNone(response.json()['parent_id'])
        self.assertIsNone(response.json()['parent_edition_time'])
        self.assertFalse(Treenode.objects.filter(id__in=[2419, 2423]).exists())

    def test_delete_batch_refuses_a_child_outside_the_batch(self):
        self.fake_authentication()
        chain = self.append_chain()
        response = self.client.post(f'/{self.test_project_id}/treenode/create', {
            'x': 5, 'y': 6, 'z': 15, 'parent_id': chain[-1],
            'state': make_nocheck_state(),
        })
        self.assertStatus(response)
        child_id = response.json()['treenode_id']
        before = self.counts()

        response = self.delete_batch(chain)

        self.assertStatus(response, code=409)
        self.assertEqual({'code': 'batch_delete_has_children'}, response.json()['meta'])
        self.assertEqual(before, self.counts())
        self.assertEqual(4, Treenode.objects.filter(id__in=chain + [child_id]).count())

    def test_delete_batch_refuses_stale_state(self):
        self.fake_authentication()
        # Treenodes created in this test transaction keep its timestamp when
        # edited, so use fixture treenodes, whose edition times are older.
        old_state = self.state_of(SKELETON_1_TAIL)
        self.assertStatus(self.client.post(f'/{self.test_project_id}/node/update', {
            't[0][0]': SKELETON_1_TAIL[1], 't[0][1]': 1, 't[0][2]': 2, 't[0][3]': 3,
            'state': make_nocheck_state(),
        }))
        before = self.counts()

        response = self.delete_batch(SKELETON_1_TAIL, state=old_state)

        self.assertStatus(response, code=400)
        self.assertEqual('StateMatchingError', response.json()['type'])
        self.assertEqual(before, self.counts())

        # The current state passes the same check.
        response = self.delete_batch(SKELETON_1_TAIL,
                state=self.state_of(SKELETON_1_TAIL))

        self.assertStatus(response)

    def test_delete_batch_checks_a_large_state(self):
        self.fake_authentication()
        before = self.counts()
        response = self.create_batch([[index, 0, 0, index - 1] for index in range(3000)])
        self.assertStatus(response)
        treenode_ids = response.json()['treenode_ids']

        # One check of this many treenodes would exceed PostgreSQL's stack depth.
        response = self.delete_batch(treenode_ids, state=self.state_of(treenode_ids))

        self.assertStatus(response)
        self.assertEqual(before, self.counts())
        self.assertFalse(Treenode.objects.filter(id__in=treenode_ids).exists())

    def test_delete_batch_reports_a_stale_node_in_a_later_chunk(self):
        self.fake_authentication()
        # Treenodes created in this test transaction keep its timestamp when
        # edited, so use fixture treenodes, whose edition times are older.
        old_state = self.state_of(SKELETON_1_TAIL)
        self.assertStatus(self.client.post(f'/{self.test_project_id}/node/update', {
            't[0][0]': SKELETON_1_TAIL[2], 't[0][1]': 1, 't[0][2]': 2, 't[0][3]': 3,
            'state': make_nocheck_state(),
        }))
        before = self.counts()

        with mock.patch('catmaid.control.treenode.STATE_CHECK_CHUNK_SIZE', 2), \
                mock.patch('catmaid.state.validate_state',
                        wraps=validate_state) as checked_chunks:
            response = self.delete_batch(SKELETON_1_TAIL[::-1], state=old_state)

        self.assertStatus(response, code=400)
        self.assertEqual('StateMatchingError', response.json()['type'])
        self.assertEqual(before, self.counts())
        # The chunks hold ascending IDs. The first passed, and the second held
        # the moved treenode.
        self.assertEqual([SKELETON_1_TAIL[:2], SKELETON_1_TAIL[2:]],
                [check.args[0] for check in checked_chunks.call_args_list])

    def test_delete_batch_locks_each_chunk_before_checking_it(self):
        self.fake_authentication()
        calls = mock.Mock()

        with mock.patch('catmaid.control.treenode.STATE_CHECK_CHUNK_SIZE', 2), \
                mock.patch('catmaid.state.lock_nodes', wraps=lock_nodes) as lock, \
                mock.patch('catmaid.state.check_state', wraps=check_state) as check:
            calls.attach_mock(lock, 'lock')
            calls.attach_mock(check, 'check')
            response = self.delete_batch(SKELETON_1_TAIL,
                    state=self.state_of(SKELETON_1_TAIL))

        self.assertStatus(response)
        # An edit between a chunk's check and its lock would go unnoticed.
        self.assertEqual(['lock', 'check', 'lock', 'check'],
                [name for name, _, _ in calls.mock_calls])

    def test_delete_batch_refuses_a_state_for_a_treenode_outside_the_batch(self):
        self.fake_authentication()
        chain = self.append_chain()
        before = self.counts()

        response = self.delete_batch(chain[1:], state=self.state_of(chain))

        self.assertStatus(response, code=400)
        self.assertIn(f"Couldn't find node in state: {chain[0]}",
                response.json()['error'])
        self.assertEqual(before, self.counts())

    def test_delete_batch_refuses_partial_skeleton_with_root(self):
        self.fake_authentication()
        created = self.new_skeleton()
        before = self.counts()

        response = self.delete_batch(created['treenode_ids'][:2])

        self.assertStatus(response, code=409)
        self.assertEqual({'code': 'batch_delete_partial_skeleton'}, response.json()['meta'])
        self.assertEqual(before, self.counts())

    def test_delete_batch_refuses_linked_nodes(self):
        self.fake_authentication()
        chain = self.append_chain()
        self.assertStatus(self.client.post(f'/{self.test_project_id}/link/create', {
            'from_id': chain[1], 'to_id': CONNECTOR_ID, 'link_type': 'postsynaptic_to',
            'state': make_nocheck_state(),
        }))
        before = self.counts()

        response = self.delete_batch(chain)

        self.assertStatus(response, code=409)
        self.assertEqual({'code': 'batch_delete_has_links'}, response.json()['meta'])
        self.assertEqual(before, self.counts())
        self.assertTrue(TreenodeConnector.objects.filter(treenode=chain[1]).exists())

    def test_delete_batch_refuses_sampler_nodes(self):
        self.fake_authentication()
        chain = self.append_chain()
        sampler = Sampler.objects.create(user=self.test_user, project=self.test_project,
                skeleton_id=Treenode.objects.get(pk=PARENT_ID).skeleton_id,
                interval_length=1000, interval_error=250,
                sampler_state=SamplerState.objects.create(name='open', description=''))
        SamplerDomain.objects.create(user=self.test_user, project=self.test_project,
                sampler=sampler, start_node_id=chain[0],
                domain_type=SamplerDomainType.objects.create(name='regular', description=''))
        before = self.counts()

        response = self.delete_batch(chain)

        self.assertStatus(response, code=400)
        self.assertEqual(before, self.counts())

    def test_delete_batch_protects_task_skeleton(self):
        self.fake_authentication()
        created = self.new_skeleton()
        task_annotation = f'neuroglass:study:{uuid.uuid4()}:task:{uuid.uuid4()}'
        _annotate_entities(self.test_project_id, [created['neuron_id']],
                {task_annotation: {'user_id': self.test_user_id}})
        before = self.counts()

        response = self.delete_batch(created['treenode_ids'])

        self.assertStatus(response, code=409)
        self.assertEqual({'code': 'task_skeleton_final_node'}, response.json()['meta'])
        self.assertEqual(before, self.counts())

    def test_delete_batch_refuses_nodes_the_user_cannot_edit(self):
        self.fake_authentication()
        before = self.counts()

        # User test0 created the last treenodes of skeleton 2364.
        response = self.delete_batch([2376, 2378])

        self.assertStatus(response, code=403)
        self.assertEqual('PermissionError', response.json()['type'])
        self.assertEqual(before, self.counts())

    def test_delete_batch_refuses_a_neuron_the_user_cannot_edit(self):
        self.fake_authentication()
        chain = self.append_chain()
        self.lock_for_another_user(self.neuron_of(
                Treenode.objects.get(pk=PARENT_ID).skeleton_id))
        before = self.counts()

        response = self.delete_batch(chain)

        self.assertStatus(response, code=403)
        self.assertEqual('PermissionError', response.json()['type'])
        self.assertEqual(before, self.counts())

    def test_delete_batch_rejects_malformed_batches(self):
        self.fake_authentication()
        chain = self.append_chain()
        before = self.counts()

        # No IDs, a repeated ID, an unknown ID, and treenodes of two skeletons.
        for treenode_ids in ([], [chain[2], chain[2]], [chain[2], 999999999],
                             [chain[2], 2419]):
            with self.subTest(treenode_ids=treenode_ids):
                response = self.delete_batch(treenode_ids)

                self.assertStatus(response, code=400)
                self.assertEqual(before, self.counts())

    def test_delete_batch_rejects_more_than_the_limit(self):
        self.fake_authentication()
        chain = self.append_chain()
        before = self.counts()

        with mock.patch('catmaid.control.treenode.MAX_BATCH_NODES', 2):
            response = self.delete_batch(chain)
            self.assertStatus(response, code=400)
            self.assertEqual(before, self.counts())

            response = self.delete_batch(chain[1:])
            self.assertStatus(response)

    def test_delete_batch_refuses_get(self):
        self.fake_authentication()
        chain = self.append_chain()
        before = self.counts()

        response = self.delete_batch(chain, method='get')

        self.assertStatus(response, code=405)
        self.assertEqual(before, self.counts())
