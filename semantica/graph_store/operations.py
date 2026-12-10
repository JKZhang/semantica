"""Database-independent property-graph operations for application code."""

import hashlib
import json
from datetime import datetime, timezone
from functools import wraps
from numbers import Real

from ..utils.exceptions import ProcessingError, ValidationError
from .publication import build_manifest, publication_id
from .query_sanitize import sanitize_limit

_ALL = 2**63 - 1


def timestamp_key(value):
    """Compare ISO timestamps by instant; treat legacy naive values as UTC."""
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if hasattr(value, "to_native"):
        value = value.to_native()
    if isinstance(value, datetime):
        return (
            value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        ).timestamp()
    raise ValueError("Expected an ISO timestamp or datetime")


def _sort_value(value):
    if value is None:
        return (0, 0)
    if isinstance(value, Real):
        return (1, value)
    return (2, str(value))


def _node_vid(label, key, value):
    identity = json.dumps([label, key, value], ensure_ascii=False)
    return hashlib.sha256(identity.encode()).hexdigest()[:32]


def portable_operations(store):
    """Return a supported graph operations object without guessing on test doubles."""
    operations = getattr(store, "operations", None)
    if (
        isinstance(operations, GraphOperations)
        and operations.supports_business_operations
    ):
        return operations
    return None


def consistent_business_read(method):
    """Retry a pure business read against a single managed graph view."""

    @wraps(method)
    def guarded(self, *args, **kwargs):
        ops = portable_operations(self.graph_store)
        if ops is None:
            return method(self, *args, **kwargs)
        return ops.read_consistently(lambda: method(self, *args, **kwargs))

    return guarded


def _consistent_operation(method):
    @wraps(method)
    def guarded(self, *args, **kwargs):
        return self.read_consistently(lambda: method(self, *args, **kwargs))

    return guarded


class GraphOperations:
    """Structured graph operations; raw Cypher/nGQL stays in execute_query."""

    def __init__(self, store):
        self._store = store

    @property
    def supports_business_operations(self):
        return self._store.backend in {"neo4j", "nebula"}

    @property
    def _driver(self):
        return self._store._store_backend

    def publish_batch(self, *, nodes=(), links=(), batch_id=None):
        """Create an append-only batch, visible only if completely published.

        Reuse a batch ID only with the exact same manifest. A pending Nebula
        batch raises GraphPublicationPending with the durable ID for recovery.
        """
        if not self.supports_business_operations:
            raise NotImplementedError("Graph publications require Neo4j or NebulaGraph")
        batch_id = publication_id(batch_id)
        return self._driver.publish_batch(batch_id, build_manifest(nodes, links))

    def publish_changes(
        self,
        *,
        nodes=(),
        links=(),
        node_changes=(),
        relationship_changes=(),
        batch_id=None,
        allow_upsert=False,
    ):
        """Atomically publish a validated group of managed graph mutations."""
        from .mutation_plan import build_changes

        if not self.supports_business_operations:
            raise NotImplementedError("Graph publications require Neo4j or NebulaGraph")
        manifest = build_changes(
            nodes,
            links,
            node_changes,
            relationship_changes,
            allow_upsert=allow_upsert,
        )
        return self._driver.publish_changes(publication_id(batch_id), manifest)

    def read_consistently(self, reader):
        """Pin a single managed view across multiple read operations."""
        if self._store.backend == "nebula":
            return self._driver.read_consistently(reader)
        return reader()

    def reconcile_publications(self, *, batch_id=None, limit=20):
        """Retry a pending batch or a bounded set of due Nebula publications."""
        if self._store.backend == "nebula":
            return self._driver.reconcile_publications(
                publication_id(batch_id) if batch_id is not None else None,
                limit=sanitize_limit(limit),
            )
        return {}

    @_consistent_operation
    def find_nodes(
        self, label=None, equals=None, *, order_by=None, descending=False, limit=100
    ):
        """Find nodes using logical labels and property equality."""
        limit = sanitize_limit(limit)
        if not limit:
            return []
        if self._store.backend == "nebula":
            result = self._driver.find_nodes_native(
                label, equals, order_by, descending, limit
            )
            if result is not None:
                return result
        if (
            self._store.backend == "neo4j"
            and order_by
            and not any(value is None for value in (equals or {}).values())
        ):
            return self._driver.find_nodes_ordered(
                label, equals, order_by, descending, limit
            )
        nodes = self._store.get_nodes(
            labels=[label] if label is not None else None,
            properties=equals,
            limit=_ALL if order_by else limit,
        )
        if order_by:
            present = [n for n in nodes if n["properties"].get(order_by) is not None]
            absent = [n for n in nodes if n["properties"].get(order_by) is None]
            present.sort(
                key=lambda n: _sort_value(n["properties"][order_by]), reverse=descending
            )
            nodes = present + absent
        return nodes[:limit]

    @_consistent_operation
    def node_by_key(self, label, key, value):
        """Resolve a business key, including old graphs not keyed by VID."""
        if self._store.backend == "nebula" and isinstance(value, (str, int)):
            candidates = [_node_vid(label, key, value), value] if label else [value]
            for candidate in candidates:
                try:
                    node = self._store.get_node(candidate)
                except ValidationError:
                    continue
                if (
                    node
                    and (label is None or label in node["labels"])
                    and node["properties"].get(key) == value
                ):
                    return node
        matches = self.find_nodes(label, {key: value}, limit=2)
        if len(matches) > 1:
            raise ProcessingError(f"Ambiguous graph business key: {label}.{key}")
        return matches[0] if matches else None

    def put_node(self, label, key, value, properties):
        """Upsert a logical node on its application key, preserving other fields."""
        if not self.supports_business_operations:
            raise NotImplementedError(
                "Business-key writes require Neo4j or NebulaGraph"
            )
        if not isinstance(value, str) or not value:
            raise ValidationError("A graph business key must be a nonempty string")
        props = {"id": value, **properties, key: value}
        if self._store.backend == "neo4j":
            return self._driver.merge_node(label, key, value, props)
        return self._driver.put_logical_node(label, key, value, props)

    def link(self, source, target, kind, *, properties=None, match=None):
        """Merge one logical edge; plain create still allows parallel edges."""
        if not self.supports_business_operations:
            raise NotImplementedError(
                "Relationship merge requires Neo4j or NebulaGraph"
            )
        return self._driver.merge_relationship(
            source["id"], target["id"], kind, properties or {}, match or {}
        )

    def update_relationship(self, relationship_id, properties, *, merge=True):
        if not self.supports_business_operations:
            raise NotImplementedError(
                "Relationship update requires Neo4j or NebulaGraph"
            )
        return self._driver.update_relationship(
            relationship_id, properties, merge=merge
        )

    @_consistent_operation
    def related(self, node, kind=None, direction="both", *, limit=_ALL):
        """Return (neighbor, edge) pairs without relying on a query result shape."""
        edges = self._store.get_relationships(node["id"], kind, direction, limit=limit)
        target_ids = list(
            dict.fromkeys(
                (
                    e["end_node_id"]
                    if e["start_node_id"] == node["id"]
                    else e["start_node_id"]
                )
                for e in edges
            )
        )
        reader = getattr(self._driver, "get_nodes_by_id", None)
        nodes = (
            reader(target_ids)
            if reader
            else {i: self._store.get_node(i) for i in target_ids}
        )
        pairs = []
        for edge in edges:
            other = (
                edge["end_node_id"]
                if edge["start_node_id"] == node["id"]
                else edge["start_node_id"]
            )
            if nodes.get(other):
                pairs.append((nodes[other], edge))
        return pairs

    @staticmethod
    def weak_components(store, labels=None, *, max_vertices=100000, max_edges=500000):
        """Compute weak components within explicit vertex and edge budgets."""
        vertices = store.get_nodes(labels=labels, limit=max_vertices + 1)
        if len(vertices) > max_vertices:
            raise ProcessingError("Connected components exceeded its vertex budget")
        parent = {n["id"]: n["id"] for n in vertices}

        def find(v):
            while parent[v] != v:
                parent[v] = parent[parent[v]]
                v = parent[v]
            return v

        edges = store.get_relationships(limit=max_edges + 1)
        if len(edges) > max_edges:
            raise ProcessingError("Connected components exceeded its edge budget")
        for edge in edges:
            src, dst = edge["start_node_id"], edge["end_node_id"]
            if src in parent and dst in parent:
                parent[find(src)] = find(dst)
        groups = {}
        for node_id in sorted(parent):
            groups.setdefault(find(node_id), []).append(node_id)
        return [
            {"component": i, "nodes": nodes} for i, nodes in enumerate(groups.values())
        ]

    def reachable(self, root, **options):
        if self._store.backend == "nebula":
            yield from self.read_consistently(
                lambda: list(self._reachable(root, **options))
            )
        else:
            yield from self._reachable(root, **options)

    def _reachable(
        self, root, *, kinds=None, direction="both", depth=3, max_vertices=10000
    ):
        """Breadth-first search with deduplication and shortest hop counts."""
        depth = sanitize_limit(depth)
        if depth > 32:
            raise ValidationError("Portable traversal depth must not exceed 32")
        seen, frontier = {root["id"]}, [root]
        for hops in range(1, depth + 1):
            layer = []
            for node in frontier:
                for other, edge in self.related(node, direction=direction):
                    if other["id"] in seen or (
                        kinds is not None and edge["type"] not in kinds
                    ):
                        continue
                    seen.add(other["id"])
                    if len(seen) > max_vertices:
                        raise ProcessingError(
                            "Portable traversal exceeded its vertex budget"
                        )
                    layer.append(other)
                    yield other, hops
            if not layer:
                break
            frontier = layer

    def follow(self, root, **options):
        if self._store.backend == "nebula":
            yield from self.read_consistently(
                lambda: list(self._follow(root, **options))
            )
        else:
            yield from self._follow(root, **options)

    def _follow(self, root, *, kinds=None, direction="both", depth=3, max_paths=10000):
        """Enumerate bounded paths without repeating an edge in the same path."""
        depth = sanitize_limit(depth)
        if depth > 32:
            raise ValidationError("Portable traversal depth must not exceed 32")
        allowed = None if kinds is None else set(kinds)
        cache = {}
        queue = [([root], [])]
        count = 0
        for _ in range(depth):
            next_queue = []
            for nodes, edges in queue:
                tail = nodes[-1]
                if tail["id"] not in cache:
                    cache[tail["id"]] = self.related(tail, direction=direction)
                used = {edge["id"] for edge in edges}
                for node, edge in cache[tail["id"]]:
                    if edge["id"] in used or (
                        allowed is not None and edge["type"] not in allowed
                    ):
                        continue
                    count += 1
                    if count > max_paths:
                        raise ProcessingError(
                            "Portable traversal exceeded its path budget"
                        )
                    path = (nodes + [node], edges + [edge])
                    next_queue.append(path)
                    yield path
            if not next_queue:
                break
            queue = next_queue
