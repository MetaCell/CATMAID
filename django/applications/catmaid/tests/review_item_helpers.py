"""Shared set-up for NGLASS-2386 review-item tests: label nodes the way imports do."""
from catmaid.models import TreenodeClassInstance, User
from catmaid.review_items import label_treenodes

REVIEW_ITEM_LABEL = "neuroglass:review-item"


def _importer():
    return User.objects.filter(is_superuser=True).order_by("pk").first() or User.objects.create(
        username="review-item-importer", is_superuser=True)


def label_nodes(project_id, treenode_ids, label=REVIEW_ITEM_LABEL):
    label_treenodes(project_id, label, treenode_ids, _importer())


def add_plain_label(project_id, treenode_id, name):
    label_nodes(project_id, [treenode_id], label=name)


def has_label(project_id, treenode_id, name):
    return TreenodeClassInstance.objects.filter(project_id=project_id, treenode_id=treenode_id,
                                                class_instance__name=name).exists()
