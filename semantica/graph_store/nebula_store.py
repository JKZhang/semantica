"""NebulaGraph 3.8 storage adapter for the Semantica property graph."""

import json
import re
import secrets
from collections import Counter
from threading import RLock
from time import monotonic, sleep
from uuid import uuid4

from ..utils.exceptions import ConfigurationError, ProcessingError, ValidationError
from .query_sanitize import sanitize_identifier, sanitize_limit

_NODE = "semantica_node"
_EDGE = "semantica_edge"
_DIRECTIONS = {"out": "", "in": " REVERSELY", "both": " BIDIRECT"}
_BATCH_SIZE = 200


def _json(value):
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValidationError(
            "NebulaGraph properties must be JSON-serializable"
        ) from exc


def _parameter(value):
    """Convert ordinary Python values to the SDK's Thrift value objects."""
    from nebula3.common.ttypes import NList, NMap, NullType, Value

    if value is None:
        return Value(nVal=NullType.__NULL__)
    if isinstance(value, bool):
        return Value(bVal=value)
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return Value(iVal=value)
    if isinstance(value, float):
        return Value(fVal=value)
    if isinstance(value, str):
        return Value(sVal=value.encode("utf-8"))
    if isinstance(value, (list, tuple)):
        return Value(lVal=NList(values=[_parameter(item) for item in value]))
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        return Value(
            mVal=NMap(kvs={k.encode("utf-8"): _parameter(v) for k, v in value.items()})
        )
    raise ValidationError(
        f"Unsupported nGQL parameter type or range: {type(value).__name__}"
    )


def _direction(direction):
    if direction not in _DIRECTIONS:
        raise ValidationError("Direction must be 'in', 'out', or 'both'")
    return _DIRECTIONS[direction]


def _chunks(items):
    for start in range(0, len(items), _BATCH_SIZE):
        yield items[start : start + _BATCH_SIZE]


class NebulaGraphStore:
    """Store dynamic labels/properties in a dedicated FIXED_STRING graph space.

    Native nGQL is available through execute_query; its records use the SDK's
    primitive vertex/edge representation instead of the CRUD result shape.
    """

    def __init__(
        self,
        host="localhost",
        port=9669,
        user="root",
        password=None,
        space="semantica",
        initialize_schema=True,
        timeout=30,
        **kwargs,
    ):
        self.host = host
        self.port = int(port)
        self.user = user
        self._password = password
        self.space = sanitize_identifier(space, "NebulaGraph space")
        self.initialize_schema = initialize_schema
        self.timeout = float(timeout)
        if not 0 < self.timeout < float("inf"):
            raise ValidationError("NebulaGraph timeout must be positive and finite")
        self._pool = None
        self._session = None
        self._vid_size = None
        self._lock = RLock()

    @staticmethod
    def _run(session, statement, parameters=None):
        try:
            if parameters:
                result = session.execute_parameter(
                    statement,
                    {
                        key.encode("utf-8"): _parameter(value)
                        for key, value in parameters.items()
                    },
                )
            else:
                result = session.execute(statement)
        except ValidationError:
            raise
        except Exception as exc:
            raise ProcessingError("NebulaGraph request failed") from exc
        if not result.is_succeeded():
            raise ProcessingError(f"NebulaGraph: {result.error_msg()}")
        return result

    def connect(self, **options):
        with self._lock:
            if self._session is not None:
                return True
            try:
                from nebula3.Config import Config
                from nebula3.gclient.net import ConnectionPool
            except ImportError as exc:
                raise ConfigurationError(
                    'NebulaGraph requires pip install "semantica[graph-nebula]"'
                ) from exc

            password = options.get("password", self._password)
            if password is None:
                raise ConfigurationError(
                    "Set GRAPH_STORE_NEBULA_PASSWORD or pass password"
                )
            config = Config()
            config.timeout = max(1, int(self.timeout * 1000))
            config.min_connection_pool_size = 1
            self._pool = ConnectionPool()
            try:
                if not self._pool.init([(self.host, self.port)], config):
                    raise ProcessingError(
                        "Could not initialize the NebulaGraph connection pool"
                    )
                self._session = self._pool.get_session(self.user, password)
                space_info = self._query(f"DESCRIBE SPACE `{self.space}`")[0]
                match = re.fullmatch(r"FIXED_STRING\((\d+)\)", space_info["Vid Type"])
                if not match or int(match[1]) < 32:
                    raise ConfigurationError(
                        "NebulaGraph requires a FIXED_STRING space (at least 32 bytes)"
                    )
                self._vid_size = int(match[1])
                self._query(f"USE `{self.space}`")
                if self.initialize_schema:
                    self._query(
                        f"CREATE TAG IF NOT EXISTS {_NODE} "
                        "(labels_json string NOT NULL, props_json string NOT NULL)"
                    )
                    self._query(
                        f"CREATE EDGE IF NOT EXISTS {_EDGE} "
                        "(kind string NOT NULL, props_json string NOT NULL)"
                    )
                self._wait_for_schema()
            except Exception as exc:
                self.close()
                if isinstance(exc, (ConfigurationError, ProcessingError)):
                    raise
                raise ProcessingError(
                    "Could not connect to the NebulaGraph space"
                ) from exc
            self._password = password
            return True

    def _wait_for_schema(self):
        deadline = monotonic() + self.timeout
        for statement, fields, probe in (
            (
                f"DESCRIBE TAG {_NODE}",
                {"labels_json", "props_json"},
                f"MATCH (n:{_NODE}) RETURN n LIMIT 1",
            ),
            (
                f"DESCRIBE EDGE {_EDGE}",
                {"kind", "props_json"},
                f"MATCH ()-[e:{_EDGE}]->() RETURN e LIMIT 1",
            ),
        ):
            while True:
                try:
                    schema = self._query(statement)
                    if not fields <= {
                        row["Field"] for row in schema if row["Type"] == "string"
                    }:
                        raise ConfigurationError(
                            f"Incompatible NebulaGraph schema: {statement}"
                        )
                    # DESCRIBE reads metadata before graphd's schema cache refreshes.
                    self._query(probe)
                except ProcessingError as exc:
                    missing = (
                        "not found",
                        "no schema",
                        "not exist",
                        "unknown tag",
                        "unknown edge",
                    )
                    if (
                        not self.initialize_schema
                        or not any(message in str(exc).lower() for message in missing)
                        or monotonic() >= deadline
                    ):
                        raise
                    sleep(min(0.5, max(0, deadline - monotonic())))
                else:
                    break

    def close(self):
        with self._lock:
            session, self._session = self._session, None
            pool, self._pool = self._pool, None
            try:
                if session is not None:
                    session.release()
            finally:
                if pool is not None:
                    pool.close()

    def _require_connection(self):
        if self._session is None:
            raise ProcessingError("Connect to NebulaGraph before using the store")

    def _query(self, statement, parameters=None):
        with self._lock:
            self._require_connection()
            return self._run(self._session, statement, parameters).as_primitive()

    def execute_query(self, query, parameters=None, **options):
        """Execute nGQL; raw USE statements cannot change the CRUD session."""
        with self._lock:
            self._require_connection()
            session = self._pool.get_session(self.user, self._password)
            try:
                self._run(session, f"USE `{self.space}`")
                result = self._run(session, query, parameters)
                return {
                    "records": result.as_primitive(),
                    "summary": {"latency_us": result.latency()},
                }
            finally:
                session.release()

    def _vid(self, value):
        if isinstance(value, int) and not isinstance(value, bool):
            value = str(value)
        if (
            not isinstance(value, str)
            or not value
            or any(ord(char) < 32 for char in value)
        ):
            raise ValidationError(
                "NebulaGraph IDs must be nonempty strings or integers "
                "without control characters"
            )
        self._require_connection()
        if len(value.encode("utf-8")) > self._vid_size:
            raise ValidationError(
                f"NebulaGraph ID exceeds the space's {self._vid_size}-byte VID limit"
            )
        return value

    def _ref(self, value):
        # 3.8 does not accept bound parameters in native nGQL VID positions.
        # Restrict controls in IDs and serialize the complete quoted literal.
        return _json(self._vid(value))

    @staticmethod
    def _node(vertex):
        props = vertex["tags"][_NODE]
        return {
            "id": vertex["vid"],
            "labels": json.loads(props["labels_json"]),
            "properties": json.loads(props["props_json"]),
        }

    @staticmethod
    def _relationship(edge):
        props = edge["props"]
        return {
            "id": _json([edge["src"], edge["dst"], edge["rank"]]),
            "start_node_id": edge["src"],
            "end_node_id": edge["dst"],
            "type": props["kind"],
            "properties": json.loads(props["props_json"]),
        }

    def create_node(self, labels, properties, **options):
        return self.create_nodes(
            [{"labels": labels, "properties": properties}], **options
        )[0]

    def create_nodes(self, nodes, **options):
        prepared = []
        for node in nodes:
            labels = node.get("labels", [])
            labels = [labels] if isinstance(labels, str) else list(labels)
            if not all(isinstance(label, str) for label in labels):
                raise ValidationError("NebulaGraph labels must be strings")
            props = dict(node.get("properties", {}))
            node_id = props.get("id")
            vid = self._vid(uuid4().hex if node_id is None else node_id)
            prepared.append((vid, _json(labels), _json(props)))
        for batch in _chunks(prepared):
            values, params = [], {}
            for i, (vid, labels, props) in enumerate(batch):
                values.append(f"{self._ref(vid)}:($l{i},$p{i})")
                params.update({f"l{i}": labels, f"p{i}": props})
            self._query(
                f"INSERT VERTEX {_NODE}(labels_json, props_json) VALUES "
                + ",".join(values),
                params,
            )
        return [
            {"id": vid, "labels": json.loads(labels), "properties": json.loads(props)}
            for vid, labels, props in prepared
        ]

    def _get_nodes_by_id(self, ids):
        vertices = {}
        for batch in _chunks(ids):
            refs = ",".join(self._ref(vid) for vid in batch)
            for row in self._query(f"FETCH PROP ON {_NODE} {refs} YIELD vertex AS n"):
                vertex = row["n"]
                if vertex is not None and _NODE in vertex["tags"]:
                    node = self._node(vertex)
                    vertices[node["id"]] = node
        return vertices

    def get_node(self, node_id, **options):
        vid = self._vid(node_id)
        return self._get_nodes_by_id([vid]).get(vid)

    def get_nodes(self, labels=None, properties=None, limit=100, **options):
        limit = sanitize_limit(limit)
        if not limit:
            return []
        query = f"MATCH (n:{_NODE}) RETURN n"
        if not labels and not properties:
            query += f" LIMIT {limit}"
        labels = [labels] if isinstance(labels, str) else labels
        matches = []
        for row in self._query(query):
            node = self._node(row["n"])
            if labels and not set(labels) <= set(node["labels"]):
                continue
            if properties and not all(
                key in node["properties"] and node["properties"][key] == value
                for key, value in properties.items()
            ):
                continue
            matches.append(node)
            if len(matches) == limit:
                break
        return matches

    def update_node(self, node_id, properties, merge=True, **options):
        with self._lock:
            node = self.get_node(node_id)
            if node is None:
                return {}
            props = {**node["properties"], **properties} if merge else dict(properties)
            self._query(
                f"UPDATE VERTEX ON {_NODE} {self._ref(node_id)} "
                "SET props_json = $props",
                {"props": _json(props)},
            )
            return {**node, "properties": props}

    def delete_node(self, node_id, detach=True, **options):
        with self._lock:
            if self.get_node(node_id) is None:
                return False
            if not detach and self._query(
                f"GO FROM {self._ref(node_id)} OVER * BIDIRECT "
                "YIELD edge AS e | LIMIT 1"
            ):
                raise ProcessingError(
                    "Cannot delete a node with relationships (detach=False)"
                )
            suffix = " WITH EDGE" if detach else ""
            self._query(f"DELETE VERTEX {self._ref(node_id)}{suffix}")
            return True

    def create_relationship(
        self, start_node_id, end_node_id, rel_type, properties=None, **options
    ):
        if not isinstance(rel_type, str) or not rel_type:
            raise ValidationError(
                "NebulaGraph relationship type must be a nonempty string"
            )
        src, dst = self._vid(start_node_id), self._vid(end_node_id)
        if set(self._get_nodes_by_id(list(dict.fromkeys((src, dst))))) != {src, dst}:
            raise ValidationError("NebulaGraph relationship endpoints must exist")
        rank = secrets.randbits(63)
        props = _json({} if properties is None else dict(properties))
        self._query(
            f"INSERT EDGE {_EDGE}(kind, props_json) "
            f"VALUES {self._ref(src)}->{self._ref(dst)}@{rank}:($kind,$props)",
            {"kind": rel_type, "props": props},
        )
        return self._relationship(
            {
                "src": src,
                "dst": dst,
                "rank": rank,
                "props": {"kind": rel_type, "props_json": props},
            }
        )

    def _incident(self, ids, rel_type, direction, limit=None):
        suffix = _direction(direction)
        params = {"kind": rel_type} if rel_type is not None else {}
        where = f" WHERE {_EDGE}.kind == $kind" if params else ""
        edges = {}
        for batch in _chunks(ids):
            refs = ",".join(self._ref(vid) for vid in batch)
            query = (
                f"GO FROM {refs} OVER {_EDGE}{suffix}{where} YIELD DISTINCT edge AS e"
            )
            if limit is not None:
                query += f" | LIMIT {limit}"
            for row in self._query(query, params):
                edge = self._relationship(row["e"])
                edges[edge["id"]] = edge
        return list(edges.values())

    def _all_edges(self, rel_type=None, limit=None):
        params = {"kind": rel_type} if rel_type is not None else {}
        where = " WHERE properties(e).kind == $kind" if params else ""
        query = f"MATCH ()-[e:{_EDGE}]->(){where} RETURN e"
        if limit is not None:
            query += f" LIMIT {limit}"
        return self._query(query, params)

    def get_relationships(
        self, node_id=None, rel_type=None, direction="both", limit=100, **options
    ):
        _direction(direction)
        limit = sanitize_limit(limit)
        if not limit:
            return []
        if node_id is not None:
            return self._incident([node_id], rel_type, direction, limit)
        return [
            self._relationship(row["e"]) for row in self._all_edges(rel_type, limit)
        ]

    def delete_relationship(self, rel_id, **options):
        try:
            data = json.loads(rel_id)
            if not isinstance(data, list) or len(data) != 3:
                raise ValueError
            src, dst, rank = data
            if type(rank) is not int or not 0 <= rank < 2**63:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ValidationError("Invalid NebulaGraph relationship ID") from exc
        ref = f"{self._ref(src)}->{self._ref(dst)}@{rank}"
        with self._lock:
            if not self._query(f"FETCH PROP ON {_EDGE} {ref} YIELD edge AS e"):
                return False
            self._query(f"DELETE EDGE {_EDGE} {ref}")
            return True

    def _walk(self, start, rel_type, direction, depth, target=None):
        """Visit one breadth-first layer at a time; keep path parents."""
        visited = {start: None}
        frontier = [start]
        for _ in range(sanitize_limit(depth)):
            if not frontier:
                break
            current, frontier = set(frontier), []
            for edge in self._incident(list(current), rel_type, direction):
                src, dst = edge["start_node_id"], edge["end_node_id"]
                for parent, child, forbidden in ((src, dst, "in"), (dst, src, "out")):
                    if (
                        direction != forbidden
                        and parent in current
                        and child not in visited
                    ):
                        visited[child] = (parent, edge)
                        if child == target:
                            return visited
                        frontier.append(child)
        return visited

    def get_neighbors(
        self, node_id, rel_type=None, direction="both", depth=1, **options
    ):
        _direction(direction)
        start = self._vid(node_id)
        visited = self._walk(start, rel_type, direction, depth)
        nodes = self._get_nodes_by_id(list(visited)[1:])
        return [nodes[vid] for vid in visited if vid in nodes]

    def shortest_path(
        self, start_node_id, end_node_id, rel_type=None, max_depth=10, **options
    ):
        start, end = self._vid(start_node_id), self._vid(end_node_id)
        if start == end:
            node = self.get_node(start)
            return {"length": 0, "nodes": [node], "relationships": []} if node else None
        visited = self._walk(start, rel_type, "both", max_depth, target=end)
        if end not in visited:
            return None
        path, edges = [end], []
        while visited[path[-1]] is not None:
            parent, edge = visited[path[-1]]
            path.append(parent)
            edges.append(edge)
        nodes = self._get_nodes_by_id(path)
        if len(nodes) != len(path):
            return None
        return {
            "length": len(edges),
            "nodes": [nodes[vid] for vid in reversed(path)],
            "relationships": list(reversed(edges)),
        }

    def get_stats(self):
        vertices = self._query(
            f"MATCH (n:{_NODE}) RETURN n.{_NODE}.labels_json AS labels"
        )
        edges = self._query(
            f"MATCH ()-[e:{_EDGE}]->() RETURN properties(e).kind AS kind"
        )
        return {
            "node_count": len(vertices),
            "relationship_count": len(edges),
            "label_counts": dict(
                Counter(
                    label
                    for node in vertices
                    for label in set(json.loads(node["labels"]))
                )
            ),
            "relationship_type_counts": dict(Counter(edge["kind"] for edge in edges)),
        }

    def degree_centrality(
        self, labels=None, rel_type=None, direction="both", **options
    ):
        _direction(direction)
        counts = Counter()
        for row in self._all_edges(rel_type):
            edge = row["e"]
            if direction != "in":
                counts[edge["src"]] += 1
            if direction != "out" and (direction == "in" or edge["src"] != edge["dst"]):
                counts[edge["dst"]] += 1
        nodes = self.get_nodes(labels=labels, limit=2**63 - 1)
        return sorted(
            (
                {"id": node["id"], "n": node, "degree": counts[node["id"]]}
                for node in nodes
            ),
            key=lambda row: row["degree"],
            reverse=True,
        )

    def create_index(self, label, property_name, index_type="btree", **options):
        raise NotImplementedError(
            "NebulaGraph cannot index dynamic properties inside the adapter's JSON; "
            "use native nGQL indexes on native schema fields"
        )
