"""Serializable append-only graph writes with a single publication boundary."""

import json
from dataclasses import asdict, dataclass, field
from uuid import uuid4

from ..utils.exceptions import ProcessingError, ValidationError
from .query_sanitize import sanitize_identifier

OWNER = "_semantica_publication"


class GraphPublicationPending(ProcessingError):
    """Publication has not been confirmed; reconcile by ID before resubmitting."""

    def __init__(self, batch_id):
        self.batch_id = batch_id
        super().__init__(f"Graph publication {batch_id!r} is awaiting recovery")


@dataclass(frozen=True, order=True)
class NodeRef:
    label: str
    key: str
    value: str


@dataclass(frozen=True)
class NewNode:
    ref: NodeRef
    properties: dict = field(default_factory=dict)
    immutable: bool = False


@dataclass(frozen=True)
class NewLink:
    source: NodeRef
    target: NodeRef
    kind: str
    properties: dict = field(default_factory=dict)
    match: dict = field(default_factory=dict)


def _encode(value):
    try:
        return json.dumps(
            value,
            sort_keys=True,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError) as exc:
        raise ValidationError(
            "Publication properties must be JSON-serializable"
        ) from exc


def _validate_ref(ref):
    if not isinstance(ref, NodeRef):
        raise ValidationError("A publication endpoint must be a NodeRef")
    sanitize_identifier(ref.label, "node label")
    sanitize_identifier(ref.key, "business key")
    if not isinstance(ref.value, str) or not ref.value:
        raise ValidationError("A graph business key must be a nonempty string")


def _validate_properties(props):
    if not isinstance(props, dict) or OWNER in props:
        raise ValidationError(
            f"Expected a property dictionary without reserved {OWNER}"
        )
    for key in props:
        sanitize_identifier(key, "property key")


def build_manifest(nodes, links):
    """Validate and freeze the intent before any durable write."""
    nodes, links = tuple(nodes), tuple(links)
    if len(nodes) + len(links) > 1000:
        raise ValidationError("A graph publication is limited to 1000 writes")
    for node in nodes:
        _validate_ref(node.ref)
        _validate_properties(node.properties)
    if len({node.ref for node in nodes}) != len(nodes):
        raise ValidationError("Duplicate node business key in publication")
    for link in links:
        _validate_ref(link.source)
        _validate_ref(link.target)
        sanitize_identifier(link.kind, "relationship type")
        _validate_properties(link.properties)
        _validate_properties(link.match)
        if any(
            not isinstance(value, (str, int, float, bool))
            for value in link.match.values()
        ):
            raise ValidationError(
                "Relationship identity properties must be non-null scalars"
            )
    # A consistent acquisition order prevents overlapping jobs from reserving
    # the same set of node/edge identities in opposite orders.
    nodes = sorted(nodes, key=lambda node: node.ref)
    links = sorted(
        links,
        key=lambda link: (link.source, link.target, link.kind, _encode(link.match)),
    )
    identities = {
        (link.source, link.target, link.kind, _encode(link.match)) for link in links
    }
    if len(identities) != len(links):
        raise ValidationError("Duplicate relationship identity in publication")
    manifest = _encode(
        {
            "version": 1,
            "nodes": [
                {
                    key: value
                    for key, value in asdict(node).items()
                    if key != "immutable" or value
                }
                for node in nodes
            ],
            "links": [asdict(link) for link in links],
        }
    )
    if len(manifest.encode()) > 1024 * 1024:
        raise ValidationError("A graph publication is limited to 1 MiB")
    return manifest


def read_manifest(manifest):
    payload = json.loads(manifest)
    if payload["version"] != 1:
        raise ProcessingError("Unsupported graph publication manifest version")
    nodes = [
        NewNode(NodeRef(**row["ref"]), row["properties"], row.get("immutable", False))
        for row in payload["nodes"]
    ]
    links = [
        NewLink(
            NodeRef(**row["source"]),
            NodeRef(**row["target"]),
            row["kind"],
            row["properties"],
            row["match"],
        )
        for row in payload["links"]
    ]
    return nodes, links


def publication_id(value):
    if value is None:
        return uuid4().hex
    if not isinstance(value, str) or not value or len(value.encode()) > 256:
        raise ValidationError("A graph publication ID must contain 1 to 256 bytes")
    return value
