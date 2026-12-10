"""Dialect-independent mutations for a recoverable graph write group."""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json

from .publication import _validate_ref, NodeRef, OWNER, build_manifest, read_manifest
from ..utils.exceptions import ValidationError

REV = "_semantica_materialized"
DEAD = "_semantica_deleted"
RESERVED = {OWNER, REV, DEAD}
MAX_STEPS = 10000
MAX_BYTES = 4 * 1024 * 1024


@dataclass(frozen=True)
class NodeChange:
    target: NodeRef | str | int
    properties: dict | None = None  # None means delete
    merge: bool = True
    detach: bool = True
    all_matches: bool = False


@dataclass(frozen=True)
class RelationshipChange:
    target: str | int
    properties: dict | None = None
    merge: bool = True


def check_props(props):
    if not isinstance(props, dict) or RESERVED.intersection(props):
        raise ValidationError(
            "Graph properties must be a dictionary without reserved fields"
        )
    if any(not isinstance(key, str) or not key for key in props):
        raise ValidationError("Graph property names must be nonempty strings")


def encode_plan(plan, *, public=True):
    try:
        result = json.dumps(
            plan, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        )
    except (TypeError, ValueError) as exc:
        raise ValidationError("Graph write plans must be JSON-serializable") from exc
    if len(result.encode()) > MAX_BYTES:
        error = "Graph write group exceeds its size budget"
        if public:
            raise ValidationError(error)
        raise ValueError(error)
    return result


def build_changes(
    nodes, links, node_changes, relationship_changes, *, allow_upsert=False
):
    """Freeze a write group. Creates and links precede patches and deletes."""
    nodes, links = tuple(nodes), tuple(links)
    node_changes, relationship_changes = tuple(node_changes), tuple(
        relationship_changes
    )
    graph = json.loads(build_manifest(nodes, links))
    for step in (*nodes, *links):
        check_props(step.properties)
    for edge in links:
        check_props(edge.match)
    for change in node_changes:
        if isinstance(change.target, NodeRef):
            _validate_ref(change.target)
        if change.all_matches and (
            not isinstance(change.target, NodeRef) or change.properties is not None
        ):
            raise ValidationError("A bulk selector is only supported for node deletion")
    for change in (*node_changes, *relationship_changes):
        if change.properties is not None:
            check_props(change.properties)
        if not isinstance(change.target, (NodeRef, str, int)) or isinstance(
            change.target, bool
        ):
            raise ValidationError("Invalid graph mutation target")
    if (
        len(nodes) + len(links) + len(node_changes) + len(relationship_changes)
        > MAX_STEPS
    ):
        raise ValidationError("Graph write group exceeds its step budget")
    if any(isinstance(change.target, NodeRef) for change in relationship_changes):
        raise ValidationError("A relationship change requires a relationship ID")
    return encode_plan(
        {
            "version": 2,
            "graph": graph,
            "allow_upsert": allow_upsert,
            "nodes": [asdict(change) for change in node_changes],
            "edges": [asdict(change) for change in relationship_changes],
        }
    )


def read_changes(payload):
    nodes, links = read_manifest(json.dumps(payload["graph"]))
    return (
        nodes,
        links,
        [
            NodeChange(
                **{
                    **change,
                    "target": (
                        NodeRef(**change["target"])
                        if isinstance(change["target"], dict)
                        else change["target"]
                    ),
                }
            )
            for change in payload["nodes"]
        ],
        [RelationshipChange(**change) for change in payload["edges"]],
    )
