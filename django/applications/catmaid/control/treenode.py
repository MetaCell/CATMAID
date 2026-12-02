# -*- coding: utf-8 -*-

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
import itertools
import json
import math
import networkx as nx
import re
from typing import Any, DefaultDict, Dict, List, Union

from django.core.exceptions import ImproperlyConfigured
from django.db import connection, transaction
from django.http import HttpRequest, JsonResponse
from django.shortcuts import get_object_or_404

from rest_framework.decorators import api_view

from catmaid import state
from catmaid.error import ClientError
from catmaid.locks import lock_skeleton_topology, skeleton_edit_lock_timeout
from catmaid.review_items import guard_review_item_nodes, review_items_confirmed
from catmaid.models import UserRole, Treenode, ClassInstance, \
        TreenodeConnector, Location, SamplerInterval
from catmaid.control.authentication import requires_user_role, \
        can_edit_class_instance_or_fail, can_edit_or_fail, can_edit_all_or_fail
from catmaid.control.common import (get_relation_to_id_map,
        get_class_to_id_map, insert_into_log, _create_relation,
        get_request_bool, get_request_list)
from catmaid.control.neuron import _delete_if_empty
from catmaid.control.node import _fetch_location, _fetch_locations
from catmaid.control.link import create_connector_link
from catmaid.neuroglass_tasks import protect_task_annotations_on_delete
from catmaid.util import Point3D, is_collinear


# The most treenodes one batch request can create or delete.
MAX_BATCH_NODES = 10000

# The most treenodes whose state one query checks. CATMAID's multinode state
# check joins one query per treenode with INTERSECT, which exceeds PostgreSQL's
# default stack depth at a few thousand treenodes.
STATE_CHECK_CHUNK_SIZE = 1000

# The defaults of the optional trailing fields of a create-batch row, after
# [x, y, z, parent_index]: radius and confidence. A new field goes at the end,
# with a default, so that existing rows stay valid.
BATCH_NODE_DEFAULTS = [0, 0]

# The largest magnitude of a PostgreSQL real, the type of treenode coordinates
# and radii.
MAX_REAL = 3.4028234663852886e38


def can_edit_treenode_or_fail(user, project_id, treenode_id) -> bool:
    """ Tests if a user has permissions to edit the neuron which the skeleton of
    the treenode models. Will return true or throw an exception. Cannot return false. """
    info = _treenode_info(project_id, treenode_id)
    return can_edit_class_instance_or_fail(user, info['neuron_id'], 'neuron')


def can_edit_skeleton_or_fail(user, project_id, skeleton_id, model_of_relation_id) -> bool:
    """Test if a user has permission to edit a neuron modeled by a skeleton. Will return true
       or throw an exception. Cannot return false."""
    cursor = connection.cursor()
    cursor.execute("""
        SELECT
            ci2.id as neuron_id
        FROM
            class_instance ci,
            class_instance ci2,
            class_instance_class_instance cici
        WHERE ci.project_id = %s
          AND ci.id = %s
          AND ci.id = cici.class_instance_a
          AND ci2.id = cici.class_instance_b
          AND cici.relation_id = %s
        """, (project_id, skeleton_id, model_of_relation_id))
    if cursor.rowcount == 0:
        raise ValueError('No neuron modeled by skeleton %s' % skeleton_id)
    neuron_id = cursor.fetchone()[0]
    return can_edit_class_instance_or_fail(user, neuron_id, 'neuron')


@requires_user_role(UserRole.Annotate)
def create_treenode(request:HttpRequest, project_id=None) -> JsonResponse:
    """
    Add a new treenode to the database
    ----------------------------------

    1. Add new treenode for a given skeleton id. Parent should not be empty.
       return: new treenode id
       If the parent's skeleton has a single node and belongs to the
       'Isolated synaptic terminals' group, then reassign ownership
       of the skeleton and the neuron to the user. The treenode remains
       property of the original user who created it.

    2. Add new treenode (root) and create a new skeleton (maybe for a given
       neuron) return: new treenode id and skeleton id.

    If a neuron id is given, use that one to create the skeleton as a model of
    it.
    """

    params = {}
    float_values = {
            'x': 0,
            'y': 0,
            'z': 0,
            'radius': 0}
    int_values = {
            'confidence': 0,
            'useneuron': -1,
            'parent_id': -1}
    string_values:Dict = {}
    for p in float_values.keys():
        params[p] = float(request.POST.get(p, float_values[p]))
    for p in int_values.keys():
        params[p] = int(request.POST.get(p, int_values[p]))
    for p in string_values.keys():
        params[p] = request.POST.get(p, string_values[p])

    # Get optional initial links to connectors, expect each entry to be a list
    # of connector ID, relation ID and confidence.
    links = get_request_list(request.POST, 'links', [], map_fn=int)

    # Make sure the back-end is in the expected state if the node should have a
    # parent and will therefore become part of another skeleton.
    parent_id = int(params['parent_id'])
    has_parent = parent_id and parent_id != -1
    if has_parent:
        state.validate_state(parent_id, request.POST.get('state'),
                parent_edittime=has_parent, lock=True)

    new_treenode = _create_treenode(project_id, request.user, request.user,
            params['x'], params['y'], params['z'], params['radius'],
            params['confidence'], params['useneuron'], params['parent_id'],
            neuron_name=request.POST.get('neuron_name', None))

    # Create all initial links
    if links:
        created_links = create_connector_link(project_id, request.user.id,
                new_treenode.treenode_id, new_treenode.skeleton_id, links)
    else:
        created_links = []

    return JsonResponse({
        'treenode_id': new_treenode.treenode_id,
        'skeleton_id': new_treenode.skeleton_id,
        'edition_time': new_treenode.edition_time,
        'parent_edition_time': new_treenode.parent_edition_time,
        'created_links': created_links
    })


@dataclass(frozen=True)
class BatchNode:
    """A treenode to create in a batch. Its parent is the batch node at
    parent_index, or for -1 the batch's parent treenode, if there is one."""
    x: float
    y: float
    z: float
    parent_index: int
    radius: float
    confidence: int


@api_view(['POST'])
@requires_user_role(UserRole.Annotate)
@transaction.atomic
def create_treenodes_batch(request:HttpRequest, project_id=None) -> JsonResponse:
    """Create a batch of treenodes in one transaction, as a new skeleton or
    under one existing treenode.

    Either every node is created or none is. Without a parent ID, the first
    node, and only it, has parent index -1 and becomes the root of a new
    skeleton. Like treenode/create, the skeleton models the neuron passed as
    useneuron, or else a new neuron. With a parent ID, every node with parent
    index -1 becomes a child of that treenode. Appending needs the parent's
    state and permission to edit its neuron. Returns the new treenode IDs in
    request order. Lock acquisition timeouts return a retryable 409 with
    meta.code "edit_lock_timeout".
    ---
    parameters:
      - name: nodes
        description: >
          A JSON list of 1 to 10000 nodes, each [x, y, z, parent_index,
          radius, confidence]. Radius and confidence are optional trailing
          fields that default to 0. A parent index is the index of an earlier
          node, or -1.
        type: string
        required: true
        paramType: form
      - name: parent_id
        description: The treenode to append the batch under, or -1 for a new skeleton.
        type: integer
        required: false
        defaultValue: -1
        paramType: form
      - name: useneuron
        description: The neuron a new skeleton models, or -1 for a new neuron.
        type: integer
        required: false
        defaultValue: -1
        paramType: form
      - name: neuron_name
        description: The name of a new neuron, in which {n} counts up past existing names.
        type: string
        required: false
        paramType: form
      - name: state
        description: >
          Required with a parent ID: {"parent": [parent_id, edition_time]}, or
          {"nocheck": true} to skip the check.
        type: string
        required: false
        paramType: form
    type:
      skeleton_id:
        type: integer
        required: true
      neuron_id:
        type: integer
        required: true
      created_neuron:
        type: boolean
        description: Whether a new neuron was created.
        required: true
      treenode_ids:
        type: array
        items:
          type: integer
        description: The new treenode IDs, in request order.
        required: true
      edition_time:
        type: string
        description: The edition time of the new treenodes.
        required: true
      parent_edition_time:
        type: string
        description: The parent's edition time, or null for a new skeleton.
        required: true
    """
    project_id = int(project_id)
    nodes = _parse_treenode_batch(request.POST.get('nodes'))
    parent_id = int(request.POST.get('parent_id', -1))
    cursor = connection.cursor()

    if parent_id == -1:
        if any(node.parent_index == -1 for node in nodes[1:]):
            raise ValueError('A new skeleton has one root: only the first node '
                    'can have parent index -1')
        skeleton, neuron_id, created_neuron = _create_skeleton_and_neuron(
                request.user, project_id, int(request.POST.get('useneuron', -1)),
                request.POST.get('neuron_name'))
        skeleton_id = skeleton.id
        parent_edition_time = None
    else:
        skeleton_id, neuron_id, parent_edition_time = _lock_batch_parent(
                request.user, project_id, parent_id, request.POST.get('state'),
                cursor)
        created_neuron = False

    treenode_ids, edition_time = _insert_treenode_batch(cursor, project_id,
            request.user.id, skeleton_id, parent_id, nodes)

    if created_neuron:
        root = nodes[0]
        insert_into_log(project_id, request.user.id, 'create_neuron',
                (root.x, root.y, root.z),
                f'Create neuron {neuron_id} and skeleton {skeleton_id}')

    return JsonResponse({
        'skeleton_id': skeleton_id,
        'neuron_id': neuron_id,
        'created_neuron': created_neuron,
        'treenode_ids': treenode_ids,
        'edition_time': edition_time,
        'parent_edition_time': parent_edition_time,
    })


def _parse_treenode_batch(nodes_json) -> list[BatchNode]:
    """Parse a JSON list of [x, y, z, parent_index, radius, confidence]
    rows, whose trailing fields after parent_index are optional."""
    if not nodes_json:
        raise ValueError('The nodes parameter is required')
    try:
        rows = json.loads(nodes_json)
    except json.JSONDecodeError as error:
        raise ValueError(f'The nodes parameter is not valid JSON: {error}') from error
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_BATCH_NODES:
        raise ValueError(f'Expected a list of 1 to {MAX_BATCH_NODES} nodes')
    return [_parse_batch_node(index, row) for index, row in enumerate(rows)]


def _parse_batch_node(index: int, row) -> BatchNode:
    if not isinstance(row, list) or not 4 <= len(row) <= 4 + len(BATCH_NODE_DEFAULTS):
        raise ValueError(f'Node {index} is not [x, y, z, parent_index, radius, '
                'confidence], where radius and confidence are optional')
    x, y, z, parent_index, radius, confidence = \
            row + BATCH_NODE_DEFAULTS[len(row) - 4:]
    # The range check also refuses NaN and infinities.
    if any(type(value) not in (int, float) or not -MAX_REAL <= value <= MAX_REAL
            for value in (x, y, z, radius)):
        raise ValueError(f'Node {index} needs finite coordinates and radius')
    if type(parent_index) is not int or not -1 <= parent_index < index:
        raise ValueError(f'Node {index} needs parent index -1 or the index of '
                'an earlier node')
    if type(confidence) is not int or not 0 <= confidence <= 5:
        raise ValueError(f'Node {index} needs a confidence from 0 to 5')
    return BatchNode(float(x), float(y), float(z), parent_index, float(radius),
            confidence)


def _lock_batch_parent(user, project_id: int, parent_id: int, parent_state,
        cursor) -> tuple[int, int, datetime]:
    """Lock the parent of a batch, after its skeleton's topology, and check its
    state and the user's permission to edit its neuron. Returns the skeleton
    ID, the neuron ID and the parent's edition time."""
    skeleton_id = Treenode.objects.filter(id=parent_id, project_id=project_id) \
            .values_list('skeleton_id', flat=True).first()
    if skeleton_id is None:
        raise ValueError(f'Parent treenode {parent_id} does not exist')
    # Reroot, split, join and deletion lock a skeleton's topology before its
    # treenodes. Take the locks in the same order.
    lock_skeleton_topology(project_id, [skeleton_id])
    with skeleton_edit_lock_timeout(cursor):
        state.validate_state(parent_id, parent_state, parent_edittime=True,
                lock=True, cursor=cursor)

    parent = _treenode_info(project_id, parent_id)
    if parent['skeleton_id'] != skeleton_id:
        raise ValueError('The parent treenode changed skeletons during the '
                'batch, please retry')
    can_edit_class_instance_or_fail(user, parent['neuron_id'], 'neuron')
    parent_edition_time = Treenode.objects.values_list('edition_time',
            flat=True).get(pk=parent_id)
    return skeleton_id, parent['neuron_id'], parent_edition_time


def _insert_treenode_batch(cursor, project_id: int, user_id: int,
        skeleton_id: int, parent_id: int,
        nodes: list[BatchNode]) -> tuple[list[int], datetime]:
    """Insert the nodes of a batch with one statement, so that the statement
    trigger that updates the skeleton summary and the edges runs once and
    finds every parent. Returns the new treenode IDs in request order and
    their edition time."""
    # Take the IDs first, so that every row can name its parent.
    cursor.execute("""
        SELECT nextval('location_id_seq') FROM generate_series(1, %s)
    """, (len(nodes),))
    treenode_ids = sorted(row[0] for row in cursor.fetchall())
    root_parent_id = None if parent_id == -1 else parent_id
    parent_ids = [root_parent_id if node.parent_index == -1
            else treenode_ids[node.parent_index] for node in nodes]

    # Communicate the editor to the trigger that updates the skeleton summary.
    cursor.execute("SET LOCAL catmaid.user_id=%(user_id)s", {
        'user_id': user_id,
    })
    cursor.execute("""
        INSERT INTO treenode (id, project_id, user_id, editor_id, skeleton_id,
            parent_id, location_x, location_y, location_z, radius, confidence)
        SELECT node.id, %(project_id)s, %(user_id)s, %(user_id)s,
            %(skeleton_id)s, node.parent_id, node.x, node.y, node.z,
            node.radius, node.confidence
        FROM UNNEST(%(ids)s::bigint[], %(parent_ids)s::bigint[],
            %(xs)s::real[], %(ys)s::real[], %(zs)s::real[], %(radii)s::real[],
            %(confidences)s::smallint[])
            AS node(id, parent_id, x, y, z, radius, confidence)
        RETURNING edition_time
    """, {
        'project_id': project_id,
        'user_id': user_id,
        'skeleton_id': skeleton_id,
        'ids': treenode_ids,
        'parent_ids': parent_ids,
        'xs': [node.x for node in nodes],
        'ys': [node.y for node in nodes],
        'zs': [node.z for node in nodes],
        'radii': [node.radius for node in nodes],
        'confidences': [node.confidence for node in nodes],
    })
    # Every row gets the same edition time: the transaction's start.
    return treenode_ids, cursor.fetchone()[0]


@requires_user_role(UserRole.Annotate)
def insert_treenode(request:HttpRequest, project_id=None) -> JsonResponse:
    """
    Create a new treenode between two existing nodes. Its creator and
    creation_date information will be set to information of child node. No node
    will be created, if the node on the edge between the given child and parent
    node.
    """
    # Use creation time, if part of parameter set
    params:Dict[str, float] = {}
    float_values = {
        'x': 0,
        'y': 0,
        'z': 0,
        'radius': 0
    }
    int_values = {
        'confidence': 0,
        'parent_id': -1,
        'child_id': -1
    }
    for p in float_values.keys():
        params[p] = float(request.POST.get(p, float_values[p]))
    for p in int_values.keys():
        params[p] = int(request.POST.get(p, int_values[p]))

    # If siblings should be taken over, all children of the parent node will be
    # come children of the inserted node. This requires extra state
    # information: the child state for the paren.
    takeover_child_ids = get_request_list(request.POST,
            'takeover_child_ids', None, int)

    # Get optional initial links to connectors, expect each entry to be a list
    # of connector ID and relation ID.
    try:
        links = get_request_list(request.POST, 'links', [], int)
    except Exception as e:
        raise ValueError(f"Couldn't parse list parameter: {e}")

    # Make sure the back-end is in the expected state if the node should have a
    # parent and will therefore become part of another skeleton.
    parent_id = params.get('parent_id')
    child_id = params.get('child_id')
    if parent_id not in (-1, None):
        s = request.POST.get('state')
        # Testing egular edge insertion is assumed if a child ID is provided
        partial_child_checks = [] if child_id in (-1, None) else [child_id]
        if takeover_child_ids:
            partial_child_checks.extend(takeover_child_ids)
        state.validate_state(parent_id, s, node=True,
                children=partial_child_checks or False, lock=True),

    # Find child and parent of new treenode
    child = Treenode.objects.get(pk=params['child_id'])
    parent = Treenode.objects.get(pk=params['parent_id'])

    # Make sure both nodes are actually child and parent
    if not child.parent == parent:
        raise ValueError('The provided nodes need to be child and parent')

    # Make sure the requested location for the new node is on the edge between
    # both existing nodes if the user has no edit permissions on the neuron.
    try:
        can_edit_treenode_or_fail(request.user, project_id, parent.id)
        user, time = request.user, None
    except:
        child_loc = Point3D(child.location_x, child.location_y, child.location_z)
        parent_loc = Point3D(parent.location_x, parent.location_y, parent.location_z)
        new_node_loc = Point3D(params['x'], params['y'], params['z'])
        if not is_collinear(child_loc, parent_loc, new_node_loc, True, 0.001):
            raise ValueError('New node location has to be between child and parent')

        # Use creator and creation time for neighboring node that was created last.
        if child.creation_time < parent.creation_time:
            user, time = parent.user, parent.creation_time
        else:
            user, time = child.user, child.creation_time

    # Create new treenode
    new_treenode = _create_treenode(project_id,
            user, request.user, params['x'], params['y'], params['z'],
            params['radius'], params['confidence'], -1, params['parent_id'], time)

    # Update parent of child to new treenode, do this in raw SQL to also get the
    # updated edition time Update also takeover children
    cursor = connection.cursor()
    paramlist = [new_treenode.treenode_id, child.id]
    if takeover_child_ids:
        paramlist.extend(takeover_child_ids)
        child_template = ",".join(("%s",) * (len(takeover_child_ids) + 1))
    else:
        child_template = "%s"

    cursor.execute(f"""
        UPDATE treenode SET parent_id = %s
         WHERE id IN ({child_template})
     RETURNING id, edition_time
    """, paramlist)
    result = cursor.fetchall()
    if not result or (len(paramlist) - 1) != len(result):
        raise ValueError("Couldn't update parent of inserted node's child: " + child.id)
    child_edition_times = [[k,v] for k,v in result]

    # Create all initial links
    if links:
        created_links = create_connector_link(project_id, request.user.id,
                new_treenode.treenode_id, new_treenode.skeleton_id, links)
    else:
        created_links = []

    return JsonResponse({
        'treenode_id': new_treenode.treenode_id,
        'skeleton_id': new_treenode.skeleton_id,
        'edition_time': new_treenode.edition_time,
        'parent_edition_time': new_treenode.parent_edition_time,
        'child_edition_times': child_edition_times,
        'created_links': created_links
    })

class NewTreenode(object):
    """Represent a newly created treenode and all the information that is
    returned to the client
    """
    def __init__(self, treenode_id, edition_time, skeleton_id,
            parent_edition_time):
        self.treenode_id = treenode_id
        self.edition_time = edition_time
        self.skeleton_id = skeleton_id
        self.parent_edition_time = parent_edition_time

def _create_treenode(project_id, creator, editor, x, y, z, radius, confidence,
                     neuron_id, parent_id, creation_time=None, neuron_name=None) -> NewTreenode:

    def insert_new_treenode(parent_id=None, skeleton_id=None):
        """ If the parent_id is not None and the skeleton_id of the parent does
        not match with the skeleton.id, then the database will throw an error
        given that the skeleton_id, being defined as foreign key in the
        treenode table, will not meet the being-foreign requirement.
        """
        new_treenode = Treenode()
        new_treenode.user = creator
        new_treenode.editor = editor
        new_treenode.project_id = project_id
        if creation_time:
            new_treenode.creation_time = creation_time
        new_treenode.location_x = float(x)
        new_treenode.location_y = float(y)
        new_treenode.location_z = float(z)
        new_radius = int(radius if (radius and not math.isnan(radius)) else 0)
        new_treenode.radius = new_radius
        new_treenode.skeleton_id = skeleton_id
        new_confidence = int(confidence if not math.isnan(confidence) and (confidence or confidence == 0) else 5)
        new_treenode.confidence = new_confidence
        if parent_id:
            new_treenode.parent_id = parent_id
        new_treenode.save()
        return new_treenode

    response_on_error = ''
    try:
        if -1 != int(parent_id):  # A root node and parent node exist
            # Select the parent treenode for update to prevent race condition
            # updates to its skeleton ID while this node is being created.
            cursor = connection.cursor()
            cursor.execute('''
                SELECT t.skeleton_id, t.edition_time FROM treenode t
                WHERE t.id = %s FOR NO KEY UPDATE OF t
                ''', (parent_id,))

            if cursor.rowcount != 1:
                raise ValueError('Parent treenode %s does not exist' % parent_id)

            parent_node = cursor.fetchone()
            parent_skeleton_id = parent_node[0]
            parent_edition_time = parent_node[1]

            # Raise an Exception if the user doesn't have permission to edit
            # the neuron the skeleton of the treenode is modeling.
            relation_map = get_relation_to_id_map(project_id)
            can_edit_skeleton_or_fail(editor, project_id, parent_skeleton_id,
                                      relation_map['model_of'])

            response_on_error = 'Could not insert new treenode!'
            new_treenode = insert_new_treenode(parent_id, parent_skeleton_id)

            return NewTreenode(new_treenode.id, new_treenode.edition_time,
                               parent_skeleton_id, parent_edition_time)
        else:
            # No parent node: We must create a new root node, which needs a
            # skeleton and a neuron to belong to. Callers creating a root pass
            # the acting user as both creator and editor.
            response_on_error = 'Could not create a skeleton and neuron for ' \
                                'the new treenode!'
            new_skeleton, neuron_id, created_neuron = _create_skeleton_and_neuron(
                    editor, project_id, neuron_id, neuron_name)

            response_on_error = 'Failed to insert instance of treenode.'
            new_treenode = insert_new_treenode(None, new_skeleton.id)

            if created_neuron:
                response_on_error = 'Failed to write to logs.'
                new_location = (new_treenode.location_x, new_treenode.location_y,
                                new_treenode.location_z)
                insert_into_log(project_id, creator.id, 'create_neuron',
                                new_location, 'Create neuron %d and skeleton '
                                '%d' % (neuron_id, new_skeleton.id))

            return NewTreenode(new_treenode.id, new_treenode.edition_time,
                               new_skeleton.id, None)

    except Exception as e:
        import traceback
        raise ValueError("%s: %s %s" % (response_on_error, str(e),
                                       str(traceback.format_exc())))


def _create_skeleton_and_neuron(user, project_id, useneuron: int,
        neuron_name: str | None) -> tuple[ClassInstance, int, bool]:
    """Create a skeleton that models the neuron <useneuron>, or a new neuron if
    <useneuron> is -1 or doesn't exist. A new neuron is named <neuron_name>,
    whose {nX} patterns count up past existing neurons, or 'neuron <id>'.
    Returns the skeleton, the neuron ID and whether the neuron is new.
    """
    relation_map = get_relation_to_id_map(project_id, ('model_of',))
    class_map = get_class_to_id_map(project_id, ('skeleton', 'neuron'))

    new_skeleton = ClassInstance()
    new_skeleton.user = user
    new_skeleton.project_id = project_id
    new_skeleton.class_column_id = class_map['skeleton']
    new_skeleton.name = 'skeleton'
    new_skeleton.save()
    new_skeleton.name = 'skeleton %d' % new_skeleton.id
    new_skeleton.save()

    if -1 != useneuron:
        # Check that the neuron to use exists
        if 0 == ClassInstance.objects.filter(pk=useneuron).count():
            useneuron = -1

    if -1 != useneuron:
        # Raise an Exception if the user doesn't have permission to
        # edit the existing neuron.
        can_edit_class_instance_or_fail(user, useneuron, 'neuron')

        # A neuron already exists, so we use it
        _create_relation(user, project_id, relation_map['model_of'],
                new_skeleton.id, useneuron)
        return new_skeleton, useneuron, False

    # A neuron does not exist, therefore we put the new skeleton
    # into a new neuron.
    new_neuron = ClassInstance()
    new_neuron.user = user
    new_neuron.project_id = project_id
    new_neuron.class_column_id = class_map['neuron']
    if neuron_name:
        # Create a regular expression to find allowed patterns. The
        # first group is the whole {nX} part, while the second group
        # is X only.
        counting_pattern = re.compile(r"(\{n(\d+)\})")
        # Look for patterns, replace all {n} with {n1} to normalize.
        neuron_name = neuron_name.replace("{n}", "{n1}")

        if counting_pattern.search(neuron_name):
            # Find starting values for each substitution.
            counts = [int(m.groups()[1]) for m in counting_pattern.finditer(neuron_name)]
            # Find existing matching neurons in database.
            name_match = counting_pattern.sub(r"(\d+)", neuron_name)
            name_pattern = re.compile(name_match)
            matching_neurons = ClassInstance.objects.filter(
                    project_id=project_id,
                    class_column_id=class_map['neuron'],
                    name__regex=name_match).order_by('name')

            # Increment substitution values based on existing neurons.
            for n in matching_neurons:
                for i, (count, g) in enumerate(zip(counts, name_pattern.search(n.name).groups())): # type: ignore
                    if count == int(g):
                        counts[i] = count + 1

            # Substitute values.
            count_ind = 0
            m = counting_pattern.search(neuron_name)
            while m:
                neuron_name = m.string[:m.start()] + str(counts[count_ind]) + m.string[m.end():]
                count_ind = count_ind + 1
                m = counting_pattern.search(neuron_name)

        new_neuron.name = neuron_name
    else:
        new_neuron.name = 'neuron'
        new_neuron.save()
        new_neuron.name = 'neuron %d' % new_neuron.id

    new_neuron.save()

    _create_relation(user, project_id, relation_map['model_of'],
            new_skeleton.id, new_neuron.id)
    return new_skeleton, new_neuron.id, True


@requires_user_role(UserRole.Annotate)
def update_parent(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    treenode_id = int(treenode_id)
    parent_id = int(request.POST.get('parent_id', -1))

    can_edit_treenode_or_fail(request.user, project_id, treenode_id)

    # Make sure the back-end is in the expected state
    state.validate_state(treenode_id, request.POST.get('state'),
            neighborhood=True, lock=True)

    child = get_object_or_404(Treenode, pk=treenode_id, project_id=project_id)
    parent = get_object_or_404(Treenode, pk=parent_id, project_id=project_id)

    if child.skeleton_id != parent.skeleton_id:
        raise ValueError("Child node %s is in skeleton %s but parent node %s is in skeleton %s!", \
                        treenode_id, child.skeleton_id, parent_id, parent.skeleton_id)

    child.parent_id = parent_id
    child.save()

    return JsonResponse({
        'success': True,
        'node_id': child.id,
        'parent_id': child.parent_id,
        'skeleton_id': child.skeleton_id
    })

def update_node_radii(node_ids, radii, cursor=None) -> Dict:
    """Update radius of a list of nodes, returns old radii.

    Both lists/tupples and single values can be supplied.
    """
    # Make sure we deal with lists
    type_nodes = type(node_ids)
    if type_nodes not in (list, tuple):
        node_ids = (node_ids,)
    # If only one a single radius value is available, use it for every input
    # node ID.
    type_radii = type(radii)
    if type_radii not in (list, tuple):
        radii = len(node_ids) * (radii,)

    if len(node_ids) != len(radii):
        raise ValueError("Number of treenode doesn't match number of radii")

    invalid_radii = [r for r in radii if math.isnan(r)]
    if invalid_radii:
        raise ValueError("Some radii where not numbers: " +
                ", ".join(invalid_radii))

    # Make sure we have a database cursor
    cursor = cursor or connection.cursor()

    # Create a list of the form [(node id, radius), ...]
    node_radii = "(" + "),(".join(map(lambda pair: f"{pair[0]},{pair[1]}",
            zip(node_ids, radii))) + ")"

    cursor.execute(f'''
        UPDATE treenode t SET radius = target.new_radius
        FROM (SELECT x.id, x.radius AS old_radius, y.new_radius
              FROM treenode x
              INNER JOIN (VALUES {node_radii}) y(id, new_radius)
              ON x.id=y.id FOR NO KEY UPDATE) target
        WHERE t.id = target.id
        RETURNING t.id, target.old_radius, target.new_radius,
                      t.edition_time, t.skeleton_id;
    ''')

    updated_rows = cursor.fetchall()
    if len(node_ids) != len(updated_rows):
        missing_ids = frozenset(node_ids) - frozenset([r[0] for r in updated_rows])
        raise ValueError('Coudn\'t find treenodes ' +
                         ','.join([str(ni) for ni in missing_ids]))
    return {r[0]: {
        'old': r[1],
        'new': float(r[2]),
        'edition_time': r[3],
        'skeleton_id': r[4]
    } for r in updated_rows}

@requires_user_role(UserRole.Annotate)
def update_radii(request:HttpRequest, project_id=None) -> JsonResponse:
    """Update the radius of one or more nodes"""
    treenode_ids = [int(v) for k,v in request.POST.items() \
        if k.startswith('treenode_ids[')]
    radii = [float(v) for k,v in request.POST.items() \
        if k.startswith('treenode_radii[')]
    # Make sure the back-end is in the expected state
    cursor = connection.cursor()
    state.validate_state(treenode_ids, request.POST.get('state'),
            multinode=True, lock=True, cursor=cursor)

    updated_nodes = update_node_radii(treenode_ids, radii, cursor)

    return JsonResponse({
        'success': True,
        'updated_nodes': updated_nodes
    })

@requires_user_role(UserRole.Annotate)
def update_radius(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    treenode_id = int(treenode_id)
    radius = float(request.POST.get('radius', -1))
    if math.isnan(radius):
        raise ValueError("Radius '%s' is not a number!" % request.POST.get('radius'))
    option = int(request.POST.get('option', 0))
    cursor = connection.cursor()
    # Make sure the back-end is in the expected state
    state.validate_state(treenode_id, request.POST.get('state'),
            node=True, lock=True, cursor=cursor)

    def create_update_response(updated_nodes, radius) -> JsonResponse:
        return JsonResponse({
            'success': True,
            'updated_nodes': updated_nodes,
            'new_radius': radius
        })

    if 0 == option:
        # Task assignment can change edit permission while the node lock waits.
        can_edit_treenode_or_fail(request.user, project_id, treenode_id)
        # Update radius only for the passed in treenode and return the old
        # radius.
        old_radii = update_node_radii(treenode_id, radius, cursor)
        return create_update_response(old_radii, radius)

    cursor.execute('''
    SELECT id, parent_id, radius
    FROM treenode
    WHERE skeleton_id = (SELECT t.skeleton_id FROM treenode t WHERE id = %s)
    ''' % treenode_id)

    if 1 == option:
        # Update radius from treenode_id to next branch or end node (included)
        children:DefaultDict[Any, List] = defaultdict(list)
        for row in cursor.fetchall():
            children[row[1]].append(row[0])

        include = [treenode_id]
        c = children[treenode_id]
        while 1 == len(c):
            child = c[0]
            include.append(child)
            c = children[child]

        old_radii = update_node_radii(include, radius, cursor)
        return create_update_response(old_radii, radius)

    if 2 == option:
        # Update radius from treenode_id to prev branch node or root (excluded)
        parents = {}
        children = defaultdict(list)
        for row in cursor.fetchall():
            parents[row[0]] = row[1]
            children[row[1]].append(row[0])

        include = [treenode_id]
        parent = parents[treenode_id]
        while parent and parents[parent] and 1 == len(children[parent]):
            include.append(parent)
            parent = parents[parent]

        old_radii = update_node_radii(include, radius, cursor)
        return create_update_response(old_radii, radius)

    if 3 == option:
        # Update radius from treenode_id to prev node with radius (excluded)
        parents = {}
        for row in cursor.fetchall():
            if row[2] < 0 or row[0] == treenode_id: # DB default radius is 0 but is initialized to -1 elsewhere
                parents[row[0]] = row[1]

        include = [treenode_id]
        parent = parents[treenode_id]
        while parent in parents:
            include.append(parent)
            parent = parents[parent]

        old_radii = update_node_radii(include, radius, cursor)
        return create_update_response(old_radii, radius)

    if 4 == option:
        # Update radius from treenode_id to root (included)
        parents = {row[0]: row[1] for row in cursor.fetchall()}

        include = [treenode_id]
        parent = parents[treenode_id]
        while parent:
            include.append(parent)
            parent = parents[parent]

        old_radii = update_node_radii(include, radius, cursor)
        return create_update_response(old_radii, radius)

    if 5 == option:
        # Update radius of all nodes (in a single query)
        skeleton_id = Treenode.objects.get(pk=treenode_id).skeleton_id
        include = list(Treenode.objects.filter(skeleton_id=skeleton_id) \
                .values_list('id', flat=True))

        old_radii = update_node_radii(include, radius, cursor)
        return create_update_response(old_radii, radius)


@requires_user_role(UserRole.Annotate)
@transaction.atomic
def delete_treenode(request:HttpRequest, project_id=None) -> JsonResponse:
    """ Deletes a treenode. If the skeleton has a single node, deletes the
    skeleton and its neuron. Returns the parent_id, if any."""
    treenode_id = int(request.POST.get('treenode_id', -1))
    # Raise an exception if the user doesn't have permission to edit the
    # treenode.
    can_edit_or_fail(request.user, treenode_id, 'treenode')

    # Reroot locks the skeleton before any treenode rows. Deletion can also
    # change those parent links, so it must take the locks in the same order.
    skeleton_id = Treenode.objects.values_list('skeleton_id', flat=True).get(
            id=treenode_id, project_id=project_id)
    lock_skeleton_topology(project_id, [skeleton_id])
    if not Treenode.objects.filter(id=treenode_id, project_id=project_id, skeleton_id=skeleton_id).exists():
        raise ValueError('The treenode changed skeletons during deletion, please retry')

    # Raise an Exception if the user doesn't have permission to edit the neuron
    # the skeleton of the treenode is modeling.
    can_edit_treenode_or_fail(request.user, project_id, treenode_id)
    # Bound the treenode lock wait as well as the later neuron lock wait.
    cursor = connection.cursor()
    with skeleton_edit_lock_timeout(cursor):
        state.validate_state(treenode_id, request.POST.get('state'), lock=True,
                neighborhood=True, cursor=cursor)

    treenode = Treenode.objects.get(pk=treenode_id)
    parent_id = treenode.parent_id

    # Get information about linked connectors
    links = list(TreenodeConnector.objects.filter(project_id=project_id,
            treenode_id=treenode_id).values_list('id', 'relation_id',
            'connector_id', 'confidence'))

    # Prevent deletion if node is referenced from sampler or sampler domain. The
    # deletion would fail regardless, but this way we can provide a nicer error
    # message.
    cursor.execute("""
        SELECT
            EXISTS(
                SELECT 1 FROM catmaid_samplerinterval
                WHERE project_id = %(project_id)s AND
                    (start_node_id = %(treenode_id)s OR end_node_id = %(treenode_id)s)),
            EXISTS(
                SELECT 1 FROM catmaid_samplerdomain
                WHERE project_id = %(project_id)s AND
                    (start_node_id = %(treenode_id)s)),
            EXISTS(
                SELECT 1 FROM catmaid_samplerdomainend
                WHERE end_node_id = %(treenode_id)s)
    """, {
        'project_id': project_id,
        'treenode_id': treenode_id,
    })
    sampler_refs = cursor.fetchone()
    has_sampler_interval_refs = sampler_refs[0]
    has_sampler_domain_refs = sampler_refs[1] or sampler_refs[2]

    if has_sampler_interval_refs:
        raise ValueError("Can't delete node, it is used in at least one sampler interval")
    if has_sampler_domain_refs:
        raise ValueError("Can't delete node, it is used in at least one sampler domain")


    response_on_error = ''
    deleted_neuron = False
    neuron = None
    try:
        if not parent_id:
            # This treenode is root.
            response_on_error = 'Could not retrieve children for ' \
                'treenode #%s' % treenode_id
            n_children = Treenode.objects.filter(parent=treenode).count()
            response_on_error = "Could not delete root node"
            if n_children > 0:
                # TODO yes you can, the new root is the first of the children,
                # and other children become independent skeletons
                raise ValueError("You can't delete the root node when it "
                                "has children.")
            response_on_error = 'Could not delete skeleton.'
            # Extra check for errors, like having two root nodes.
            if Treenode.objects.filter(skeleton_id=treenode.skeleton_id).count() != 1:
                raise ValueError("Can't delete isolated node: erroneously, "
                        "its skeleton contains more than one treenode! "
                        "Check for multiple root nodes.")

            # Use the same neuron row lock as task annotation writers.
            with skeleton_edit_lock_timeout(cursor):
                neuron = ClassInstance.objects.select_for_update(of=('self',)).get(
                    project_id=project_id,
                    cici_via_b__relation__relation_name='model_of',
                    cici_via_b__class_instance_a_id=treenode.skeleton_id,
                )
            protect_task_annotations_on_delete(project_id, neuron.id)

        guard_review_item_nodes(project_id, confirmed=review_items_confirmed(request),
                treenode_ids=[treenode_id])

        if neuron is not None:
            children:List = []
            # The skeleton deletion also removes its final treenode and model link.
            ClassInstance.objects.filter(pk=treenode.skeleton_id).delete()

            # If the neuron modeled by the skeleton of the treenode is empty,
            # delete it.
            response_on_error = 'Could not delete neuron #%s' % neuron.id
            deleted_neuron = _delete_if_empty(neuron.id)

            if deleted_neuron:
                # Insert log entry for neuron deletion
                insert_into_log(project_id, request.user.id, 'remove_neuron',
                               (treenode.location_x, treenode.location_y, treenode.location_z),
                               'Deleted neuron %s and skeleton(s) %s.' % (neuron.id, treenode.skeleton_id))

        else:
            # Treenode is not root, it has a parent and perhaps children.
            # Reconnect all the children to the parent.
            response_on_error = 'Could not update parent id of children nodes'
            cursor.execute("""
                UPDATE treenode SET parent_id = %s
                WHERE project_id = %s AND parent_id = %s
                RETURNING id, edition_time
            """, (treenode.parent_id, project_id, treenode.id))
            # Children will be a list of two-element lists, just what we want to
            # return as child info.
            children = cursor.fetchall()

        # Remove treenode. Set the current user name in a transaction local
        # variable. This is done to communicate the current user to the trigger
        # that updates the skeleton summary table.
        response_on_error = 'Could not delete treenode.'
        cursor.execute("SET LOCAL catmaid.user_id=%(user_id)s", {
            'user_id': request.user.id,
        })
        Treenode.objects.filter(project_id=project_id, pk=treenode_id).delete()
        return JsonResponse({
            'x': treenode.location_x,
            'y': treenode.location_y,
            'z': treenode.location_z,
            'parent_id': parent_id,
            'children': children,
            'links': links,
            'radius': treenode.radius,
            'confidence': treenode.confidence,
            'skeleton_id': treenode.skeleton_id,
            'deleted_neuron': deleted_neuron,
            'success': "Removed treenode successfully."
        })

    except (ClientError, ImproperlyConfigured):
        raise
    except Exception as e:
        raise ValueError(response_on_error + ': ' + str(e))


class BatchDeleteHasChildren(ClientError):
    """A treenode outside a batch to delete has its parent in the batch."""
    status_code = 409
    meta = {"code": "batch_delete_has_children"}


class BatchDeleteHasLinks(ClientError):
    """A treenode in a batch to delete has connector links."""
    status_code = 409
    meta = {"code": "batch_delete_has_links"}


class BatchDeletePartialSkeleton(ClientError):
    """A batch to delete holds its skeleton's root but not all its treenodes."""
    status_code = 409
    meta = {"code": "batch_delete_partial_skeleton"}


@api_view(['POST'])
@requires_user_role(UserRole.Annotate)
@transaction.atomic
def delete_treenodes_batch(request:HttpRequest, project_id=None) -> JsonResponse:
    """Delete a batch of treenodes of one skeleton in one transaction.

    Either every treenode is deleted or none is. The batch is either a whole
    skeleton or treenodes that no remaining treenode hangs from. Deleting a
    whole skeleton also deletes its neuron if the neuron has no other skeleton.
    Refusals delete nothing and return 409 with meta.code
    "batch_delete_has_children" if a treenode outside the batch has its parent
    in it, "batch_delete_has_links" if a treenode in the batch has connector
    links, "batch_delete_partial_skeleton" if the batch holds the skeleton's
    root but not all of its treenodes, and "task_skeleton_final_node" if the
    batch is a whole skeleton whose neuron is linked to a NeuroGlass task. Lock
    acquisition timeouts return a retryable 409 with meta.code
    "edit_lock_timeout". As with treenode/delete, the user needs permission to
    edit the treenodes and their neuron, and treenodes that a sampler uses
    cannot be deleted. A batch that would delete a protected review-item node
    returns 409 ReviewItemNodesProtected unless confirm_review_items is true.
    ---
    parameters:
      - name: treenode_ids
        description: The 1 to 10000 treenodes to delete, all of one skeleton.
        type: array
        items:
          type: integer
        required: true
        paramType: form
      - name: state
        description: >
          The edition time of every treenode in the batch,
          [[treenode_id, edition_time], ...], or {"nocheck": true} to skip the
          check.
        type: string
        required: true
        paramType: form
      - name: confirm_review_items
        description: Confirm deletion of treenodes referenced by NeuroGlass review items.
        type: boolean
        paramType: form
    type:
      deleted_treenode_ids:
        type: array
        items:
          type: integer
        description: The deleted treenode IDs, in request order.
        required: true
      skeleton_id:
        type: integer
        required: true
      deleted_skeleton:
        type: boolean
        description: Whether the batch was the whole skeleton, which is deleted.
        required: true
      deleted_neuron:
        type: boolean
        description: Whether the skeleton's neuron was deleted with it.
        required: true
      parent_id:
        type: integer
        description: >
          The remaining treenode the batch hung from, or null for a whole
          skeleton or a batch that hung from several treenodes.
        required: true
      parent_edition_time:
        type: string
        description: The edition time of that treenode, or null.
        required: true
    """
    project_id = int(project_id)
    treenode_ids = get_request_list(request.POST, 'treenode_ids', map_fn=int)
    if not treenode_ids or len(treenode_ids) > MAX_BATCH_NODES:
        raise ValueError(f'Expected 1 to {MAX_BATCH_NODES} treenode IDs')
    if len(set(treenode_ids)) != len(treenode_ids):
        raise ValueError('The treenode IDs must be unique')
    cursor = connection.cursor()

    skeleton_id, parents = _lock_treenode_batch(project_id, treenode_ids,
            request.POST.get('state'), cursor)
    can_edit_all_or_fail(request.user, treenode_ids, 'treenode')
    # As treenode/delete does, also require permission to edit the neuron,
    # which another user may have locked.
    can_edit_treenode_or_fail(request.user, project_id, treenode_ids[0])
    deletes_skeleton = _check_treenode_batch_deletable(cursor, project_id,
            skeleton_id, parents)

    if deletes_skeleton:
        # As treenode/delete does for a skeleton's last treenode, take the
        # neuron row lock that task annotation writers take, and keep
        # skeletons that are linked to a task.
        with skeleton_edit_lock_timeout(cursor):
            neuron = ClassInstance.objects.select_for_update(of=('self',)).get(
                project_id=project_id,
                cici_via_b__relation__relation_name='model_of',
                cici_via_b__class_instance_a_id=skeleton_id,
            )
        protect_task_annotations_on_delete(project_id, neuron.id)
        root_id = next(node for node, parent in parents.items() if parent is None)
        root_location = Treenode.objects.values_list('location_x', 'location_y',
                'location_z').get(pk=root_id)
        parent_id = None
    else:
        # The remaining treenode the batch hung from, unless it hung from
        # several.
        hung_from = {parent for parent in parents.values() if parent not in parents}
        parent_id = hung_from.pop() if len(hung_from) == 1 else None
    guard_review_item_nodes(project_id, confirmed=review_items_confirmed(request),
            treenode_ids=treenode_ids)
    parent_edition_time = None
    if parent_id is not None:
        parent_edition_time = Treenode.objects.values_list('edition_time',
                flat=True).get(pk=parent_id)

    # Communicate the editor to the trigger that updates the skeleton summary.
    # One statement deletes the batch, so that the statement trigger updates
    # the summary and the edges once.
    cursor.execute("SET LOCAL catmaid.user_id=%(user_id)s", {
        'user_id': request.user.id,
    })
    cursor.execute("""
        DELETE FROM treenode
        WHERE project_id = %(project_id)s
        AND id = ANY(%(treenode_ids)s::bigint[])
    """, {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
    })

    deleted_neuron = False
    if deletes_skeleton:
        # Its treenodes are gone, so this deletes the skeleton, its model link
        # and its summary.
        ClassInstance.objects.filter(pk=skeleton_id).delete()
        deleted_neuron = _delete_if_empty(neuron.id)
        if deleted_neuron:
            insert_into_log(project_id, request.user.id, 'remove_neuron',
                    root_location,
                    f'Deleted neuron {neuron.id} and skeleton(s) {skeleton_id}.')

    return JsonResponse({
        'deleted_treenode_ids': treenode_ids,
        'skeleton_id': skeleton_id,
        'deleted_skeleton': deletes_skeleton,
        'deleted_neuron': deleted_neuron,
        'parent_id': parent_id,
        'parent_edition_time': parent_edition_time,
    })


def _treenode_batch_parents(cursor, project_id: int,
        treenode_ids: list[int]) -> tuple[int, dict[int, int | None]]:
    """Return the skeleton of a batch of treenodes and the parent ID of each.
    Every treenode must exist, and all must belong to one skeleton."""
    cursor.execute("""
        SELECT id, parent_id, skeleton_id
        FROM treenode
        WHERE project_id = %(project_id)s
        AND id = ANY(%(treenode_ids)s::bigint[])
    """, {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
    })
    rows = cursor.fetchall()
    if len(rows) != len(treenode_ids):
        raise ValueError('Some of the treenodes do not exist')
    skeleton_ids = {skeleton_id for _, _, skeleton_id in rows}
    if len(skeleton_ids) != 1:
        raise ValueError('The treenodes must all belong to one skeleton')
    return skeleton_ids.pop(), {treenode_id: parent_id
            for treenode_id, parent_id, _ in rows}


def _lock_treenode_batch(project_id: int, treenode_ids: list[int], batch_state,
        cursor) -> tuple[int, dict[int, int | None]]:
    """Lock a batch of treenodes, after their skeleton's topology, and check
    their state. Returns the skeleton ID and the parent ID of each treenode,
    read under the locks."""
    state_chunks = _treenode_batch_state_chunks(treenode_ids, batch_state)
    skeleton_id, _ = _treenode_batch_parents(cursor, project_id, treenode_ids)
    # Reroot, split, join and deletion lock a skeleton's topology before its
    # treenodes. Take the locks in the same order.
    lock_skeleton_topology(project_id, [skeleton_id])
    with skeleton_edit_lock_timeout(cursor):
        for chunk_ids, chunk_state in state_chunks:
            # Lock before checking, so that no edit lands between the check
            # and the lock. Moving a treenode doesn't lock the topology.
            state.lock_nodes(chunk_ids, cursor)
            state.validate_state(chunk_ids, chunk_state, multinode=True,
                    lock=False, cursor=cursor)

    locked_skeleton_id, parents = _treenode_batch_parents(cursor, project_id,
            treenode_ids)
    if locked_skeleton_id != skeleton_id:
        raise ValueError('The treenodes changed skeletons during the deletion, '
                'please retry')
    return skeleton_id, parents


def _treenode_batch_state_chunks(treenode_ids: list[int],
        batch_state) -> list[tuple[list[int], Any]]:
    """Split the multinode state of a batch of treenodes into chunks of at most
    STATE_CHECK_CHUNK_SIZE ascending treenode IDs, each with exactly the
    entries of its treenodes. Checking and locking the chunks in this order
    keeps one lock order. Any other state, such as {"nocheck": true}, stays
    whole and unparsed, for one check as before."""
    parsed_state = state.parse_state(batch_state)
    if not isinstance(parsed_state, list):
        return [(treenode_ids, batch_state)]

    ordered_ids = sorted(treenode_ids)
    chunks = [ordered_ids[start:start + STATE_CHECK_CHUNK_SIZE]
            for start in range(0, len(ordered_ids), STATE_CHECK_CHUNK_SIZE)]
    chunk_of = {treenode_id: index
            for index, chunk in enumerate(chunks) for treenode_id in chunk}
    chunk_states: list[list] = [[] for _ in chunks]
    for entry in parsed_state:
        # One check of the whole state would refuse this entry too.
        if entry[0] not in chunk_of:
            raise ValueError(f"Couldn't find node in state: {entry[0]}")
        chunk_states[chunk_of[entry[0]]].append(entry)
    return list(zip(chunks, chunk_states))


def _check_treenode_batch_deletable(cursor, project_id: int, skeleton_id: int,
        parents: dict[int, int | None]) -> bool:
    """Refuse to delete a batch of treenodes that holds its skeleton's root but
    not the whole skeleton, that a remaining treenode hangs from, that has
    connector links, or that a sampler uses. Returns whether the batch is the
    whole skeleton."""
    treenode_ids = list(parents)
    has_root = None in parents.values()
    if has_root and Treenode.objects.filter(project_id=project_id,
            skeleton_id=skeleton_id).count() != len(treenode_ids):
        raise BatchDeletePartialSkeleton('The batch holds the root of skeleton '
                f'{skeleton_id} but not all of its treenodes')

    cursor.execute("""
        SELECT id
        FROM treenode
        WHERE project_id = %(project_id)s
        AND parent_id = ANY(%(treenode_ids)s::bigint[])
    """, {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
    })
    if any(child_id not in parents for child_id, in cursor.fetchall()):
        raise BatchDeleteHasChildren('A treenode outside the batch has its '
                'parent in the batch')

    cursor.execute("""
        SELECT EXISTS(
            SELECT 1
            FROM treenode_connector
            WHERE project_id = %(project_id)s
            AND treenode_id = ANY(%(treenode_ids)s::bigint[]))
    """, {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
    })
    if cursor.fetchone()[0]:
        raise BatchDeleteHasLinks('A treenode in the batch has connector links')

    # As treenode/delete does, refuse treenodes that samplers use. Their
    # deferred foreign keys would only fail the deletion at commit.
    cursor.execute("""
        SELECT EXISTS(
            SELECT 1
            FROM catmaid_samplerinterval
            WHERE project_id = %(project_id)s
            AND (start_node_id = ANY(%(treenode_ids)s::bigint[])
                OR end_node_id = ANY(%(treenode_ids)s::bigint[])))
        OR EXISTS(
            SELECT 1
            FROM catmaid_samplerdomain
            WHERE project_id = %(project_id)s
            AND start_node_id = ANY(%(treenode_ids)s::bigint[]))
        OR EXISTS(
            SELECT 1
            FROM catmaid_samplerdomainend
            WHERE end_node_id = ANY(%(treenode_ids)s::bigint[]))
    """, {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
    })
    if cursor.fetchone()[0]:
        raise ValueError("Can't delete the batch, a sampler interval or domain "
                "uses at least one of its treenodes")

    return has_root


def _compact_detail_list(project_id, treenode_ids=None, label_ids=None,
        label_names=None, skeleton_ids=None):
    """
    Return a list with information on the passed in node IDs or on treenodes
    that match the optional label refrences. The result has the form:

    [ID, parent ID, x, y, z, confidence, radius, skeleton_id, edition_time, user_id]

    The returned edition time is an epoch number.
    """
    if not any((treenode_ids, label_ids, label_names, skeleton_ids)):
        raise ValueError("No treenode IDs, label IDs, label names or skeleton IDs provided")

    extra_joins = []
    extra_where = []

    if treenode_ids:
        extra_joins.append("""
            JOIN UNNEST(%(treenode_ids)s::bigint[]) query(id)
                ON t.id = query.id
        """)

    labeled_as = None
    if label_ids or label_names:

        relation_map = get_relation_to_id_map(project_id, ('labeled_as',))
        labeled_as = relation_map['labeled_as']

        if label_ids:
            extra_joins.append("""
                JOIN treenode_class_instance tci
                    ON tci.treenode_id = t.id
                JOIN UNNEST(%(label_ids)s::bigint[]) label(id)
                    ON label.id = tci.class_instance_id
            """)
            extra_where.append("""
                tci.relation_id = %(labeled_as)s
            """)

        if label_names:
            extra_joins.append("""
                JOIN treenode_class_instance tci
                    ON tci.treenode_id = t.id
                JOIN class_instance ci
                    ON ci.id = tci.class_instance_id
                JOIN UNNEST(%(label_names)s::text[]) label(name)
                    ON label.name = ci.name
            """)
            extra_where.append("""
                tci.relation_id = %(labeled_as)s
            """)

    if skeleton_ids:
        extra_joins.append("""
            JOIN UNNEST(%(skeleton_ids)s::bigint[]) skeleton(id)
                ON skeleton.id = t.skeleton_id
        """)

    cursor = connection.cursor()
    cursor.execute("""
        SELECT t.id, t.parent_id, t.location_x, t.location_y, t.location_z, t.confidence,
            t.radius, t.skeleton_id,
            date_part('EPOCH', t.edition_time), t.user_id
        FROM treenode t
        {extra_joins}
        WHERE t.project_id=%(project_id)s
        {extra_where}
    """.format(**{
        'extra_joins': '\n'.join(extra_joins),
        'extra_where': ('AND ' + ' AND\n'.join(extra_where)) if extra_where else '',
    }), {
        'project_id': project_id,
        'treenode_ids': treenode_ids,
        'labeled_as': labeled_as,
        'label_ids': label_ids,
        'label_names': label_names,
        'skeleton_ids': skeleton_ids
    })

    rows = cursor.fetchall()

    return rows

def _compact_detail(project_id, treenode_id):
    """
    Return a list with information on the passed in node. It has the form:

    [ID, parent ID, x, y, z, confidence, radius, skeleton_id, edition_time, user_id]

    The returned edition time is an epoch number.
    """
    cursor = connection.cursor()
    cursor.execute("""
        SELECT id, parent_id, location_x, location_y, location_z, confidence,
        radius, skeleton_id, date_part('EPOCH', edition_time), user_id
        FROM treenode
        WHERE id=%(treenode_id)s
        AND project_id=%(project_id)s
    """, {
        'project_id': project_id,
        'treenode_id': treenode_id
    })

    rows = cursor.fetchall()
    if len(rows) == 0:
        raise ValueError(f"Could not find treenode with ID {treenode_id}")
    if len(rows) > 1:
        raise ValueError(f"Found {len(rows)} treenodes with ID {treenode_id}, expected one")

    return rows[0]


def _treenode_info(project_id, treenode_id):
    c = connection.cursor()
    # (use raw SQL since we are returning values from several different models)
    c.execute("""
    SELECT
        treenode.skeleton_id,
        ci.name as skeleton_name,
        ci2.id as neuron_id,
        ci2.name as neuron_name
    FROM
        treenode,
        relation r,
        class_instance ci,
        class_instance ci2,
        class_instance_class_instance cici
    WHERE ci.project_id = %s
      AND treenode.id = %s
      AND treenode.skeleton_id = ci.id
      AND ci.id = cici.class_instance_a
      AND ci2.id = cici.class_instance_b
      AND cici.relation_id = r.id
      AND r.relation_name = 'model_of'
    """, (project_id, treenode_id))
    results = [
        dict(zip([col[0] for col in c.description], row))
        for row in c.fetchall()
    ]
    if len(results) > 1:
        raise ValueError('Found more than one skeleton and neuron for '
                        'treenode %s' % treenode_id)
    elif len(results) == 0:
        raise ValueError('No skeleton and neuron for treenode %s' % treenode_id)

    return results[0]


@api_view(['GET'])
@requires_user_role([UserRole.Annotate, UserRole.Browse])
def treenode_info(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    """Retrieve skeleton and neuron information about this treenode.
    ---
    type:
      skeleton_id:
        description: ID of the treenode's skeleton
        type: integer
        required: true
      skeleton_name:
        description: Name of the treenode's skeleton
        type: string
        required: true
      neuron_id:
        description: ID of the treenode's neuron
        type: integer
        required: true
      neuron_name:
        description: Name of the treenode's neuron
        type: string
        required: true
    """
    info = _treenode_info(int(project_id), int(treenode_id))
    return JsonResponse(info)


@api_view(['GET'])
@requires_user_role(UserRole.Browse)
def compact_detail(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    """
    Retrieve node information in a compact form. A list of the following form
    is returned:

    [ID, parent ID, x, y, z, confidence, radius, skeleton_id, edition_time, user_id]

    The returned edition time is an epoch number.
    """
    info = _compact_detail(int(project_id), int(treenode_id))
    return JsonResponse(info, safe=False)


@api_view(['POST'])
@requires_user_role(UserRole.Browse)
def compact_detail_list(request:HttpRequest, project_id=None) -> JsonResponse:
    """
    Retrieve node information in a compact form. A list of elements of the
    following form is returned:

    [ID, parent ID, x, y, z, confidence, radius, skeleton_id, edition_time, user_id]

    The returned edition time is an epoch number.
    ---
    parameters:
    - name: project_id
      description: Project to work in
      required: true
    - name: treenode_ids
      description: A list of treeonde IDs to return information on
      required: false
    - name: label_ids
      description: |
        A list of label IDs that must be linked to result treenodes. Alternative
        to explicit treenode IDs and label names.
      required: false
    - name: label_names
      description: |
        A list of label names that must be linked to result treenodes.
        Alternative to explicit treenode IDs and label IDs
      required: false
    - name: skeleton_ids
      description: |
        A list of skeleton IDs that result skeletons have to be part of.
      required: false
    """
    treenode_ids = get_request_list(request.POST, 'treenode_ids', None, int)
    label_ids = get_request_list(request.POST, 'label_ids', None, int)
    label_names = get_request_list(request.POST, 'label_names')
    skeleton_ids = get_request_list(request.POST, 'skeleton_ids', None, int)
    if not any((treenode_ids, label_ids, label_names, skeleton_ids)):
        raise ValueError("No treenode IDs, label IDs, label names or skeleton IDs provided")

    info = _compact_detail_list(int(project_id), treenode_ids, label_ids,
            label_names, skeleton_ids)

    return JsonResponse(info, safe=False)


@requires_user_role([UserRole.Annotate, UserRole.Browse])
def find_children(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    try:
        tnid = int(treenode_id)
        cursor = connection.cursor()
        cursor.execute('''
            SELECT id, location_x, location_y, location_z
            FROM treenode
            WHERE parent_id = %s
            ''', (tnid,))

        children = [[row] for row in cursor.fetchall()]
        return JsonResponse(children, safe=False)
    except Exception as e:
        raise ValueError('Could not obtain next branch node or leaf: ' + str(e))


@api_view(['POST'])
@requires_user_role(UserRole.Annotate)
def update_confidence(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    """Update confidence of edge between a node to either its parent or its
    connectors.

    The connection between a node and its parent or the connectors it is linked
    to can be rated with a confidence value in the range 1-5. If connector links
    should be updated, one can limit the affected connections to a specific
    connector. Returned is an object, mapping updated partners to their old
    confidences.
    ---
    parameters:
      - name: new_confidence
        description: New confidence, value in range 1-5
        type: integer
        required: true
      - name: to_connector
        description: Whether all linked connectors instead of parent should be updated
        type: boolean
        required: false
      - name: partner_ids
        description: Limit update to a set of connectors if to_connector is true
        type: array
        items: integer
        required: false
      - name: partner_confidences
        description: Set different confidences to connectors in <partner_ids>
        type: array
        items: integer
        required: false
    type:
        message:
            type: string
            required: true
        updated_partners:
            type: object
            required: true
    """
    tnid = int(treenode_id)
    cursor = connection.cursor()

    # Rerooting can change the edge and edit permissions while we wait.
    cursor.execute('SELECT id FROM treenode WHERE id = %s AND project_id = %s '
            'FOR NO KEY UPDATE', [tnid, project_id])
    can_edit_treenode_or_fail(request.user, project_id, tnid)
    state.validate_state(tnid, request.POST.get('state'),
            node=True, lock=False, cursor=cursor)

    to_connector = get_request_bool(request.POST, 'to_connector', False)
    partner_ids = get_request_list(request.POST, 'partner_ids', None, int)
    partner_confidences = get_request_list(request.POST, 'partner_confidences',
            None, int)

    new_confidence = int(request.POST.get('new_confidence', 0))

    # If partner confidences are specified, make sure there are exactly as many
    # as there are partners. Otherwise validate passed in confidence
    if partner_ids and partner_confidences:
        if len(partner_confidences) != len(partner_ids):
            raise ValueError("There have to be as many partner confidences as"
                             "there are partner IDs")
    else:
        if new_confidence < 1 or new_confidence > 5:
            raise ValueError('Confidence not in range 1-5 inclusive.')
        if partner_ids:
            # Prepare new confidences for connector query
            partner_confidences = (new_confidence,) * len(partner_ids)

    if to_connector:
        if partner_ids:
            partner_template = ",".join(("(%s,%s)",) * len(partner_ids))
            partner_data = [p for v in zip(partner_ids, partner_confidences) for p in v]
            cursor.execute(f'''
                UPDATE treenode_connector tc
                SET confidence = target.new_confidence
                FROM (SELECT x.id, x.confidence AS old_confidence,
                             new_values.confidence AS new_confidence
                      FROM treenode_connector x
                      JOIN (VALUES {partner_template}) new_values(cid, confidence)
                      ON x.connector_id = new_values.cid
                      WHERE x.treenode_id = %s) target
                WHERE tc.id = target.id
                RETURNING tc.connector_id, tc.edition_time, target.old_confidence
            ''', partner_data + [tnid])
        else:
            cursor.execute('''
                UPDATE treenode_connector tc
                SET confidence = %s
                FROM (SELECT x.id, x.confidence AS old_confidence
                      FROM treenode_connector x
                      WHERE treenode_id = %s) target
                WHERE tc.id = target.id
                RETURNING tc.connector_id, tc.edition_time, target.old_confidence
            ''', (new_confidence, tnid))
    else:
        cursor.execute('''
            UPDATE treenode t
            SET confidence = %s, editor_id = %s
            FROM (SELECT x.id, x.confidence AS old_confidence
                  FROM treenode x
                  WHERE id = %s) target
            WHERE t.id = target.id
            RETURNING t.parent_id, t.edition_time, target.old_confidence
        ''', (new_confidence, request.user.id, tnid))

    updated_partners = cursor.fetchall()
    if len(updated_partners) > 0:
        location = Location.objects.filter(id=tnid).values_list(
                'location_x', 'location_y', 'location_z')[0]
        insert_into_log(project_id, request.user.id, "change_confidence",
                location, "Changed to %s" % new_confidence)
        return JsonResponse({
            'message': 'success',
            'updated_partners': {
                r[0]: {
                    'edition_time': r[1],
                    'old_confidence': r[2]
                } for r in updated_partners
            }
        })

    # Else, signal error
    if to_connector:
        raise ValueError('Failed to update confidence between treenode %s and '
                'connector.' % tnid)
    else:
        raise ValueError('Failed to update confidence at treenode %s.' % tnid)

def _skeleton_as_graph(skeleton_id) -> nx.DiGraph:
    # Fetch all nodes of the skeleton
    cursor = connection.cursor()
    cursor.execute('''
        SELECT id, parent_id
        FROM treenode
        WHERE skeleton_id=%s''', [skeleton_id])
    # Create a directed graph of the skeleton
    graph = nx.DiGraph()
    for row in cursor.fetchall():
        # row[0]: id
        # row[1]: parent_id
        graph.add_node(row[0])
        if row[1]:
            # Create directional edge from parent to child
            graph.add_edge(row[1], row[0])
    return graph


def _find_first_interesting_node(sequence):
    """ Find the first node that:
    1. Has confidence lower than 5
    2. Has a tag
    3. Has any connector (e.g. receives/makes synapse, markes as abutting, ...)
    Otherwise return the last node.
    """
    if not sequence:
        raise ValueError('No nodes ahead!')

    if 1 == len(sequence):
        return sequence[0]

    cursor = connection.cursor()
    cursor.execute('''
    SELECT t.id, t.confidence, tc.relation_id, tci.relation_id
    FROM treenode t
         LEFT OUTER JOIN treenode_connector tc ON (tc.treenode_id = t.id)
         LEFT OUTER JOIN treenode_class_instance tci ON (tci.treenode_id = t.id)
    WHERE t.id IN (%s)
    ''' % ",".join(map(str, sequence)))

    nodes = {row[0]: row for row in cursor.fetchall()}
    for node_id in sequence:
        if node_id in nodes:
            props = nodes[node_id]
            # [1]: confidence
            # [2]: a treenode_connector.relation_id, e.g. presynaptic_to or postsynaptic_to
            # [3]: a treenode_class_instance.relation_id, e.g. labeled_as
            # 2 and 3 may be None
            if props[1] < 5 or props[2] or props[3]:
                return node_id
        else:
            raise ValueError('Nodes of this skeleton changed while inspecting them.')

    return sequence[-1]


@requires_user_role([UserRole.Annotate, UserRole.Browse])
def find_previous_branchnode_or_root(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    try:
        tnid = int(treenode_id)
        alt = 1 == int(request.POST['alt'])
        skid = Treenode.objects.get(pk=tnid).skeleton_id
        graph = _skeleton_as_graph(skid)
        # Travel upstream until finding a parent node with more than one child
        # or reaching the root node
        seq = [] # Does not include the starting node tnid
        while True:
            parents = list(graph.predecessors(tnid))
            if parents: # list of parents is not empty
                tnid = parents[0] # Can ony have one parent
                seq.append(tnid)
                if 1 != len(list(graph.successors(tnid))):
                    break # Found a branch node
            else:
                break # Found the root node

        if seq and alt:
            tnid = _find_first_interesting_node(seq)

        return JsonResponse(_fetch_location(project_id, tnid), safe=False)
    except Exception as e:
        raise ValueError('Could not obtain previous branch node or root:' + str(e))


@requires_user_role([UserRole.Annotate, UserRole.Browse])
def find_next_branchnode_or_end(request:HttpRequest, project_id=None, treenode_id=None) -> JsonResponse:
    try:
        tnid = int(treenode_id)
        skid = Treenode.objects.get(pk=tnid).skeleton_id
        graph = _skeleton_as_graph(skid)

        children = list(graph.successors(tnid))
        branches = []
        for child_node_id in children:
            # Travel downstream until finding a child node with more than one
            # child or reaching an end node
            seq = [child_node_id] # Does not include the starting node tnid
            branch_end = child_node_id
            while True:
                branch_children = list(graph.successors(branch_end))
                if 1 == len(branch_children):
                    branch_end = branch_children[0]
                    seq.append(branch_end)
                else:
                    break # Found an end node or a branch node

            branches.append([child_node_id,
                             _find_first_interesting_node(seq),
                             branch_end])

        # If more than one branch exists, sort based on downstream arbor size.
        if len(children) > 1:
            branches.sort(
                   key=lambda b: len(nx.algorithms.traversal.depth_first_search.dfs_successors(graph, b[0])),
                   reverse=True)

        # Leaf nodes will have no branches
        if len(children) > 0:
            # Create a dict of node ID -> node location
            node_ids_flat = list(itertools.chain.from_iterable(branches))
            node_locations = {row[0]: row for row in _fetch_locations(project_id, node_ids_flat)}

        branches = [[node_locations[node_id] for node_id in branch] for branch in branches]
        return JsonResponse(branches, safe=False)
    except Exception as e:
        raise ValueError('Could not obtain next branch node or leaf: ' + str(e))


def _importing_user(project_id, treenode_id):
    cursor = connection.cursor()
    cursor.execute("""
        SELECT t_origin_tx.user_id
        FROM (
            SELECT txid, edition_time
            FROM treenode__with_history th
            WHERE th.id = %(obj_id)s
            ORDER BY edition_time ASC
            LIMIT 1
        ) t_origin
        JOIN LATERAL (
            SELECT cti.user_id
            FROM catmaid_transaction_info cti
            WHERE cti.transaction_id = t_origin.txid
                -- Transaction ID wraparound match protection. A transaction
                -- ID is only unique together with a date.
                AND cti.execution_time = t_origin.edition_time
                AND label = 'skeletons.import'
            LIMIT 1
        ) t_origin_tx
            ON TRUE
    """, {
        'obj_id': treenode_id,
    })
    result = cursor.fetchone()
    return result[0] if result else None


@api_view(['GET'])
@requires_user_role([UserRole.Annotate, UserRole.Browse])
def importing_user(request:HttpRequest, project_id:int, treenode_id:int) -> JsonResponse:
    """Retrieve the user ID of the user who imported the passed in treenode. If
    this node wasn't imported, return None.
    ---
    type:
      importing_user:
        description: ID of the importer of this node
        type: integer
        required: true
    """
    importing_user_id = _importing_user(int(project_id), int(treenode_id))
    return JsonResponse({
        'importing_user_id': importing_user_id,
    })
