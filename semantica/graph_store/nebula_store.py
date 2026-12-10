"""NebulaGraph 3.8 storage adapter for the Semantica property graph."""

import hashlib
import json
import logging
import re
import secrets
from collections import Counter, OrderedDict
from threading import Event, RLock, Thread, current_thread
from time import monotonic, sleep, time
from uuid import uuid4

from ..utils.exceptions import ConfigurationError, ProcessingError, ValidationError
from .mutation_plan import DEAD, REV, build_changes, check_props
from .nebula_mutations import NebulaMutations, consistent_read
from .publication import OWNER, GraphPublicationPending, read_manifest
from .query_sanitize import sanitize_identifier, sanitize_limit

_NODE = "semantica_node"
_EDGE = "semantica_edge"
_JOURNAL = "semantica_publication"
_LOG = logging.getLogger(__name__)
_DIRECTIONS = {"out": "", "in": " REVERSELY", "both": " BIDIRECT"}
_BATCH_SIZE = 200
_TEXT_FIELDS = {
    "id",
    "decision_id",
    "entity_id",
    "category",
    "policy_id",
    "version",
    "system_name",
    "timestamp",
    "updated_at",
    "created_at",
}
_PROJECTIONS = {field: f"sg_text_{field}" for field in _TEXT_FIELDS}
_INDEX_NAMES = {field: f"sg_lookup_{field}" for field in _TEXT_FIELDS}


def _index_value(value):
    return (
        hashlib.sha256(value.encode("utf-8")).hexdigest()
        if isinstance(value, str)
        else None
    )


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


class NebulaGraphStore(NebulaMutations):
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
        publication_retry_interval=5,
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
        self._projections = set()
        self._indexes = set()
        self._lock = RLock()
        self._retry_interval = float(publication_retry_interval)
        if not 0 <= self._retry_interval < float("inf"):
            raise ValidationError(
                "Publication retry interval must be finite and nonnegative"
            )
        self._publication_ready = False
        self._published = OrderedDict()
        self._worker = None
        self._worker_stop = None
        self._init_mutations()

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
                self._discover_projections()
                self._prepare_publications()
                self._prepare_mutations()
            except Exception as exc:
                self.close()
                if isinstance(exc, (ConfigurationError, ProcessingError)):
                    raise
                raise ProcessingError(
                    "Could not connect to the NebulaGraph space"
                ) from exc
            self._password = password
            if self._publication_ready and self._retry_interval:
                self._worker_stop = Event()
                self._worker = Thread(
                    target=self._publication_worker,
                    args=(self._worker_stop,),
                    name="semantica-graph-publications",
                    daemon=True,
                )
                self._worker.start()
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

    def _prepare_publications(self):
        if self.initialize_schema:
            self._query(
                f"CREATE TAG IF NOT EXISTS {_JOURNAL} "
                "(batch_id string NOT NULL, manifest string NOT NULL, "
                "digest fixed_string(64) NOT NULL, published bool NOT NULL, next_retry int NOT NULL)"
            )
            self._query(
                f"CREATE TAG INDEX IF NOT EXISTS sg_publication_due ON {_JOURNAL}(next_retry)"
            )
        else:
            tags = {row["Name"] for row in self._query("SHOW TAGS")}
            if _JOURNAL not in tags:
                return
        deadline = monotonic() + self.timeout
        while True:
            try:
                self._due_publications(1)
            except ProcessingError as exc:
                if monotonic() >= deadline or not any(
                    key in str(exc).lower()
                    for key in (
                        "not found",
                        "not exist",
                        "unknown tag",
                        "no schema",
                        "no valid index",
                    )
                ):
                    raise
                sleep(0.25)
            else:
                self._publication_ready = True
                return

    @staticmethod
    def _publication_vid(batch_id):
        return hashlib.sha256(
            ("semantica:publication:" + batch_id).encode()
        ).hexdigest()[:32]

    def _read_publications(self, vids):
        if not self._publication_ready:
            raise ProcessingError("NebulaGraph publication tag is not available")
        result = {}
        for batch in _chunks(sorted(set(vids))):
            refs = ",".join(self._ref(vid) for vid in batch)
            for row in self._query(
                f"FETCH PROP ON {_JOURNAL} {refs} YIELD "
                f"id(vertex) AS vid, properties(vertex).published AS published"
                # The reader does not fetch the potentially large manifests.
            ):
                result[row["vid"]] = row["published"]
        return result

    def _visible(self, records, published=None):
        records = list(records)
        owners = {r["properties"][OWNER] for r in records if OWNER in r["properties"]}
        if published is None:
            published = {}
        missing = owners - published.keys()
        if missing:
            with self._lock:
                for owner in missing:
                    if owner in self._published:
                        self._published.move_to_end(owner)
                        published[owner] = True
            missing -= published.keys()
            if missing:
                statuses = self._read_publications(missing)
                published.update(
                    {owner: statuses.get(owner, False) for owner in missing}
                )
                # Only a positive result is immutable. Never cache a pending
                # status across calls or across connections.
                with self._lock:
                    for owner in missing:
                        if published[owner]:
                            self._published[owner] = None
                    while len(self._published) > 4096:
                        self._published.popitem(last=False)
        visible = []
        for record in records:
            props = record["properties"]
            if OWNER not in props:
                clean = self._managed_base(record)
                if clean is not None:
                    visible.append(clean)
            elif published[props[OWNER]]:
                clean = self._managed_base(record)
                if clean is not None:
                    visible.append(clean)
        return visible

    def _visible_rows(self, query, params, column, convert, limit):
        if limit is None or limit >= 2**63 - 1:
            yield from self._visible(
                convert(row[column]) for row in self._query(query, params)
            )
            return
        offset, emitted, statuses = 0, 0, {}
        while emitted < limit:
            size = min(_BATCH_SIZE, max(limit - emitted, 64 if offset else 1))
            rows = self._query(f"{query} SKIP {offset} LIMIT {size}", params)
            for row in self._visible((convert(row[column]) for row in rows), statuses):
                emitted += 1
                yield row
                if emitted == limit:
                    return
            if len(rows) < size:
                break
            offset += size

    @staticmethod
    def _merge_rank(kind, match):
        identity = json.dumps([kind, match], sort_keys=True, allow_nan=False)
        return (1 << 62) | (
            int.from_bytes(hashlib.sha256(identity.encode()).digest()[:8], "big")
            & ((1 << 62) - 1)
        )

    def _publication_record(self, vid):
        rows = self._query(
            f"FETCH PROP ON {_JOURNAL} {self._ref(vid)} YIELD "
            "properties(vertex).batch_id AS batch_id, "
            "properties(vertex).manifest AS manifest, "
            "properties(vertex).digest AS digest, "
            "properties(vertex).published AS published, "
            "properties(vertex).next_retry AS next_retry"
        )
        return rows[0] if rows else None

    def _publication_endpoint(self, ref, owner):
        from .operations import _node_vid

        vid = _node_vid(ref.label, ref.key, ref.value)
        node = self._get_nodes_by_id([vid], raw=True).get(vid)
        if node and node["properties"].get(OWNER) == owner:
            return node
        matches = self.find_nodes_native(
            ref.label, {ref.key: ref.value}, None, False, 2
        )
        if matches is None:
            matches = self.get_nodes([ref.label], {ref.key: ref.value}, limit=2)
        if len(matches) != 1:
            raise ProcessingError(
                f"Publication endpoint missing or ambiguous: {ref.label}.{ref.key}"
            )
        return matches[0]

    def _stage_publication_node(self, node, owner):
        from .operations import _node_vid

        ref = node.ref
        vid = _node_vid(ref.label, ref.key, ref.value)
        props = {"id": ref.value, **node.properties, ref.key: ref.value}
        current = self._get_nodes_by_id([vid], raw=True).get(vid)
        if current is None:
            existing = self.find_nodes_native(
                ref.label, {ref.key: ref.value}, None, False, 2
            )
            if existing is None:
                existing = self.get_nodes([ref.label], {ref.key: ref.value}, limit=2)
            if len(existing) > 1:
                raise ProcessingError("Ambiguous publication node identity")
            if existing:
                current = existing[0]
            else:
                self._insert_nodes(
                    [{"labels": [ref.label], "properties": {**props, OWNER: owner}}],
                    [vid],
                    if_absent=True,
                    internal=True,
                )
                current = self._get_nodes_by_id([vid], raw=True).get(vid)
        if (
            current is None
            or ref.label not in current["labels"]
            or any(current["properties"].get(k) != v for k, v in props.items())
        ):
            raise ProcessingError("Publication cannot overwrite an existing node")
        if current["properties"].get(OWNER) != owner and not self._visible([current]):
            raise ProcessingError("Another publication has reserved the node")
        return current

    def _stage_publication_link(self, link, source, target, owner):
        src, dst = source["id"], target["id"]
        rank = self._merge_rank(link.kind, link.match)
        ref = self._edge_ref(_json([src, dst, rank]))
        payload = {**link.properties, **link.match}

        def read():
            rows = self._query(f"FETCH PROP ON {_EDGE} {ref} YIELD edge AS e")
            return self._relationship(rows[0]["e"]) if rows else None

        current = read()
        if current is None:
            matches = [
                edge
                for edge in self._incident([src], link.kind, "out", raw=True)
                if edge["end_node_id"] == dst
                and all(edge["properties"].get(k) == v for k, v in link.match.items())
            ]
            if len(matches) > 1:
                raise ProcessingError("Ambiguous publication link identity")
            current = matches[0] if matches else None
        if current is None or current["properties"].get(OWNER) == owner:
            # Replay both storage directions, even if FETCH already found
            # the outgoing direction after an earlier partition error.
            self._query(
                f"INSERT EDGE IF NOT EXISTS {_EDGE}(kind, props_json) "
                f"VALUES {ref}:($kind,$props)",
                {"kind": link.kind, "props": _json({**payload, OWNER: owner})},
            )
            current = read()
        if (
            current is None
            or current["type"] != link.kind
            or any(current["properties"].get(k) != v for k, v in payload.items())
        ):
            raise ProcessingError(
                "Publication cannot overwrite an existing relationship"
            )
        if current["properties"].get(OWNER) != owner:
            if not self._visible([current]):
                raise ProcessingError(
                    "Another publication has reserved the relationship"
                )
            return
        rows = self._query(
            f"GO FROM {self._ref(dst)} OVER {_EDGE} REVERSELY "
            f"WHERE src(edge) == $src AND rank(edge) == $rank YIELD edge AS e",
            {"src": src, "rank": rank},
        )
        if not any(self._relationship(row["e"]) == current for row in rows):
            raise ProcessingError(
                "Publication relationship is not readable in both directions"
            )

    def _register_publication(self, batch_id, manifest):
        if not self._publication_ready:
            raise ProcessingError(
                "Initialize the NebulaGraph publication schema before writing"
            )
        vid = self._publication_vid(batch_id)
        digest = hashlib.sha256(manifest.encode()).hexdigest()
        row = self._publication_record(vid)
        if row is None:
            try:
                self._query(
                    f"INSERT VERTEX IF NOT EXISTS {_JOURNAL}"
                    "(batch_id,manifest,digest,published,next_retry) "
                    f"VALUES {self._ref(vid)}:($id,$plan,$digest,false,$due)",
                    {
                        "id": batch_id,
                        "plan": manifest,
                        "digest": digest,
                        "due": int(time()) + 30,
                    },
                )
                row = self._publication_record(vid)
            except ProcessingError as exc:
                # A transport failure can occur after the server persisted
                # the request. Preserve the recovery ID for the caller.
                raise GraphPublicationPending(batch_id) from exc
        if row is None:
            raise GraphPublicationPending(batch_id)
        if row["batch_id"] != batch_id or row["digest"] != digest:
            raise ValidationError("Publication ID already has a different manifest")
        return vid, row

    def publish_batch(self, batch_id, manifest):
        if self._publication_ready:
            vid = self._publication_vid(batch_id)
            previous = self._publication_record(vid)
            if (
                previous
                and previous["digest"] == hashlib.sha256(manifest.encode()).hexdigest()
            ):
                # Retry an exact pre-upgrade manifest with its old ID.
                return self._resume_publication(vid, previous)
        nodes, links = read_manifest(manifest)
        return self.publish_changes(batch_id, build_changes(nodes, links, (), ()))

    def publish_changes(self, batch_id, manifest):
        self._submit_mutation(manifest, batch_id)
        return batch_id

    def _resume_publication(self, vid, row, stop=None):
        batch_id = row["batch_id"]
        if row["published"]:
            return batch_id
        if json.loads(row["manifest"]).get("version") == 2:
            result = self._resume_mutation(vid, row, stop)
            return batch_id if result is not None else None
        try:
            if hashlib.sha256(row["manifest"].encode()).hexdigest() != row["digest"]:
                raise ProcessingError(
                    "Graph publication manifest integrity check failed"
                )
            nodes, links = read_manifest(row["manifest"])
            resolved = {}
            # Check references to existing endpoints before leaving reservations.
            declared = {node.ref for node in nodes}
            for ref in sorted(
                {ref for link in links for ref in (link.source, link.target)} - declared
            ):
                if stop is not None and stop.is_set():
                    return None
                resolved[ref] = self._publication_endpoint(ref, vid)
            for node in nodes:
                if stop is not None and stop.is_set():
                    return None
                resolved[node.ref] = self._stage_publication_node(node, vid)
            for link in links:
                if stop is not None and stop.is_set():
                    return None
                self._stage_publication_link(
                    link, resolved[link.source], resolved[link.target], vid
                )
            self._query(
                f"UPDATE VERTEX ON {_JOURNAL} {self._ref(vid)} "
                "SET published = true, next_retry = 9223372036854775807, manifest = ''"
            )
        except Exception as exc:
            try:
                if self._read_publications([vid]).get(vid):
                    return batch_id
                self._query(
                    f"UPDATE VERTEX ON {_JOURNAL} {self._ref(vid)} SET next_retry = $due",
                    {"due": int(time()) + 30},
                )
            except ProcessingError:
                pass  # The durable original intent remains recoverable.
            raise GraphPublicationPending(batch_id) from exc
        return batch_id

    def _due_publications(self, limit):
        return self._query(
            f"MATCH (j:{_JOURNAL}) WHERE j.{_JOURNAL}.next_retry <= $now "
            f"AND j.{_JOURNAL}.next_retry >= 0 AND j.{_JOURNAL}.published == false "
            f"RETURN id(j) AS vid, j.{_JOURNAL}.next_retry AS due "
            f"ORDER BY due, vid LIMIT {min(limit, 200)}",
            {"now": int(time())},
        )

    def reconcile_publications(self, batch_id=None, *, limit=20, stop=None):
        if not self._publication_ready:
            raise ProcessingError("NebulaGraph publication schema is not available")
        if not limit:
            return {}
        lane = self._require_lane() if self._mutation_ready else None
        holder = lane["holder"] if lane else ""
        if batch_id is None:
            vids = list(
                dict.fromkeys(
                    ([holder] if holder else [])
                    + [row["vid"] for row in self._due_publications(limit)]
                )
            )
        else:
            vids = [self._publication_vid(batch_id)]
        outcome = {}
        for vid in vids:
            if stop is not None and stop.is_set():
                break
            record = self._publication_record(vid)
            if record is None:
                if batch_id is not None:
                    outcome[batch_id] = "missing"
                continue
            try:
                if record["published"] and holder == vid and lane["phase"] == 1:
                    self._transition(lane, holder="", phase=0, frame="")
                if record.get("next_retry", 0) < 0:
                    if holder == vid and lane["phase"] == 2:
                        self._transition(lane, holder="", phase=0, frame="")
                    outcome[record["batch_id"]] = "rejected"
                elif self._resume_publication(vid, record, stop) is not None:
                    outcome[record["batch_id"]] = "published"
            except ValidationError:
                outcome[record["batch_id"]] = "rejected"
            except GraphPublicationPending:
                outcome[record["batch_id"]] = "pending"
        return outcome

    def _publication_worker(self, stop):
        while not stop.wait(self._retry_interval):
            try:
                self.reconcile_publications(stop=stop)
            except Exception:
                # Transient disconnects should not kill the recovery worker.
                _LOG.warning(
                    "NebulaGraph publication reconciliation failed", exc_info=True
                )

    def _index_status(self):
        return {
            row["Name"]: row["Index Status"]
            for row in self._query("SHOW TAG INDEX STATUS")
        }

    def _discover_projections(self):
        names = {row["Field"] for row in self._query(f"DESCRIBE TAG {_NODE}")}
        self._projections = {f for f, col in _PROJECTIONS.items() if col in names}
        if not self._projections:
            self._indexes = set()
            return
        # Do not rely on a just-created index until its legacy rows are rebuilt.
        states = self._index_status()
        self._indexes = {
            f for f in self._projections if states.get(_INDEX_NAMES[f]) == "FINISHED"
        }

    def close(self):
        with self._lock:
            stop, worker = self._worker_stop, self._worker
            if stop is not None:
                stop.set()
        if worker is not None and worker is not current_thread():
            worker.join()
        with self._lock:
            self._worker_stop = self._worker = None
            self._publication_ready = False
            self._mutation_ready = False
            self._published.clear()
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
            "_storage_token": props["props_json"],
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
            "_storage_token": props["props_json"],
        }

    def create_node(self, labels, properties, **options):
        return self.create_nodes(
            [{"labels": labels, "properties": properties}], **options
        )[0]

    def put_logical_node(self, label, key, value, properties):
        check_props(properties)
        return self._apply_actions(
            [
                {
                    "op": "logical_put",
                    "ref": {"label": label, "key": key, "value": value},
                    "props": properties,
                }
            ]
        )[0]

    def create_keyed_node(self, labels, properties, vid, key):
        check_props(properties)
        return self._apply_actions(
            [
                {
                    "op": "node_put",
                    "id": self._vid(vid),
                    "labels": list(labels),
                    "props": properties,
                    "mode": "merge",
                    "business_key": key,
                }
            ]
        )[0]

    def _node_actions(self, nodes):
        actions = []
        for node in nodes:
            labels = node.get("labels", [])
            labels = [labels] if isinstance(labels, str) else list(labels)
            if not all(isinstance(label, str) for label in labels):
                raise ValidationError("NebulaGraph labels must be strings")
            props = dict(node.get("properties", {}))
            check_props(props)
            vid = self._vid(props["id"] if props.get("id") is not None else uuid4().hex)
            actions.append(
                {
                    "op": "node_put",
                    "id": vid,
                    "labels": labels,
                    "props": props,
                    "mode": "replace",
                }
            )
        if len({action["id"] for action in actions}) != len(actions):
            raise ValidationError("Duplicate vertex ID in graph batch")
        return actions

    def create_nodes(self, nodes, **options):
        return self._apply_actions(self._node_actions(nodes))

    def add_graph(self, nodes, edges):
        node_actions = self._node_actions(nodes)
        edge_actions = [
            self._edge_action(src, dst, kind, props, plain=True)
            for src, dst, kind, props in edges
        ]
        results = self._apply_actions([*node_actions, *edge_actions])
        return results[: len(node_actions)], results[len(node_actions) :]

    def _insert_nodes(self, nodes, vids=None, *, if_absent=False, internal=False):
        prepared = []
        for index, node in enumerate(nodes):
            labels = node.get("labels", [])
            labels = [labels] if isinstance(labels, str) else list(labels)
            if not all(isinstance(label, str) for label in labels):
                raise ValidationError("NebulaGraph labels must be strings")
            props = dict(node.get("properties", {}))
            if OWNER in props and not internal:
                raise ValidationError(f"Reserved graph property: {OWNER}")
            node_id = vids[index] if vids is not None else props.get("id")
            vid = self._vid(uuid4().hex if node_id is None else node_id)
            prepared.append((vid, _json(labels), _json(props)))
        fields = sorted(self._projections)
        columns = ", ".join(
            ["labels_json", "props_json", *(_PROJECTIONS[f] for f in fields)]
        )
        for batch in _chunks(prepared):
            values, params = [], {}
            for i, (vid, labels, props) in enumerate(batch):
                keys = [f"l{i}", f"p{i}"]
                params.update({keys[0]: labels, keys[1]: props})
                if fields:
                    values_dict = json.loads(props)
                    for j, field in enumerate(fields):
                        key = f"x{i}_{j}"
                        params[key] = _index_value(values_dict.get(field))
                        keys.append(key)
                refs = ",".join(f"${key}" for key in keys)
                values.append(f"{self._ref(vid)}:({refs})")
            conditional = " IF NOT EXISTS" if if_absent else ""
            if not internal and self._publication_ready:
                # Never overwrite pending records through the legacy CRUD API.
                pending = [
                    n
                    for n in self._get_nodes_by_id(
                        [row[0] for row in batch], raw=True
                    ).values()
                    if OWNER in n["properties"]
                ]
                if len(self._visible(pending)) != len(pending):
                    raise ProcessingError(
                        "Cannot overwrite a pending graph publication"
                    )
            self._query(
                f"INSERT VERTEX{conditional} {_NODE}({columns}) VALUES "
                + ",".join(values),
                params,
            )
        return [
            {"id": vid, "labels": json.loads(labels), "properties": json.loads(props)}
            for vid, labels, props in prepared
        ]

    def _get_nodes_by_id(self, ids, *, raw=False):
        vertices = {}
        for batch in _chunks(ids):
            refs = ",".join(self._ref(vid) for vid in batch)
            for row in self._query(f"FETCH PROP ON {_NODE} {refs} YIELD vertex AS n"):
                vertex = row["n"]
                if vertex is not None and _NODE in vertex["tags"]:
                    node = self._node(vertex)
                    vertices[node["id"]] = node
        if raw:
            return vertices
        result = {n["id"]: n for n in self._visible(vertices.values())}
        for vid in ids:
            change = self._overlay("nodes").get(vid)
            if change is not None:
                if change["after"] is None:
                    result.pop(vid, None)
                else:
                    result[vid] = change["after"]
        return result

    @consistent_read
    def get_node(self, node_id, **options):
        vid = self._vid(node_id)
        return self._get_nodes_by_id([vid]).get(vid)

    @consistent_read
    def get_nodes(self, labels=None, properties=None, limit=100, **options):
        limit = sanitize_limit(limit)
        if not limit:
            return []
        query = f"MATCH (n:{_NODE}) RETURN n, id(n) AS sort_vid ORDER BY sort_vid"
        labels = [labels] if isinstance(labels, str) else labels
        matches = []
        overlay = self._overlay("nodes")
        if overlay:
            prior = {
                node["id"]: node
                for node in self._visible_rows(query, {}, "n", self._node, None)
            }
            for key, change in overlay.items():
                if change["after"] is None:
                    prior.pop(key, None)
                else:
                    prior[key] = change["after"]
            candidates = (prior[key] for key in sorted(prior))
        else:
            candidates = self._visible_rows(
                query,
                {},
                "n",
                self._node,
                limit if not labels and not properties else 2**63 - 1,
            )
        for node in candidates:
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

    @consistent_read
    def find_nodes_native(self, label, equals, order_by, descending, limit):
        """Filter/sort known text fields server-side without changing legacy storage.

        Other fields keep the generic Python fallback (JSON arrays/maps aren't
        fully supported by the 3.8 json_extract function).
        """
        if self._overlay("nodes"):
            return None  # filters/top-N must target the committed after-images
        if (order_by and order_by not in _TEXT_FIELDS) or any(
            key not in _TEXT_FIELDS or not isinstance(value, str)
            for key, value in (equals or {}).items()
        ):
            return None
        params, where = {}, []
        if label is not None:
            # JSON strings only match when bounded by the serialized array's
            # delimiters. A substring inside an escaped label is not a match.
            labels = f"n.{_NODE}.labels_json"
            quoted = _json(label)
            for index, marker in enumerate(
                [f"[{quoted}, ", f"[{quoted}]", f", {quoted}, ", f", {quoted}]"]
            ):
                params[f"l{index}"] = marker
            where.append(
                f"({labels} STARTS WITH $l0 OR {labels} == $l1 OR "
                f"{labels} CONTAINS $l2 OR {labels} ENDS WITH $l3)"
            )
        for i, (key, value) in enumerate((equals or {}).items()):
            if key in self._indexes:
                params[f"hash{i}"] = _index_value(value)
                where.append(f"n.{_NODE}.{_PROJECTIONS[key]} == $hash{i}")
        query = f"MATCH (n:{_NODE})"
        if where:
            query += " WHERE " + " AND ".join(where)
        if equals or order_by:
            query += f" WITH n, json_extract(n.{_NODE}.props_json) AS p"
            filters = []
            for index, (key, value) in enumerate((equals or {}).items()):
                params.update({f"k{index}": key, f"v{index}": value})
                filters.append(f"p[$k{index}] == $v{index}")
            if filters:
                query += " WHERE " + " AND ".join(filters)
        query += " RETURN n"
        if order_by:
            params["order_key"] = order_by
            sort_direction = "DESC" if descending else "ASC"
            query += (
                ", p[$order_key] AS sort_key, p[$order_key] IS NULL AS missing, id(n) AS sort_vid "
                f"ORDER BY missing ASC, sort_key {sort_direction}, sort_vid"
            )
        else:
            query += ", id(n) AS sort_vid ORDER BY sort_vid"
        return list(self._visible_rows(query, params, "n", self._node, limit))

    def update_node(self, node_id, properties, merge=True, **options):
        check_props(properties)
        return self._apply_actions(
            [
                {
                    "op": "node_patch",
                    "id": self._vid(node_id),
                    "props": properties,
                    "merge": bool(merge),
                    "detach": True,
                }
            ]
        )[0]

    def delete_node(self, node_id, detach=True, **options):
        return self._apply_actions(
            [
                {
                    "op": "node_patch",
                    "id": self._vid(node_id),
                    "props": None,
                    "merge": False,
                    "detach": bool(detach),
                }
            ]
        )[0]

    def _edge_action(self, start, end, kind, props, match=None, *, plain=False):
        props, match = dict(props or {}), dict(match or {})
        check_props(props)
        check_props(match)
        return {
            "op": "edge_put",
            "src": self._vid(start),
            "dst": self._vid(end),
            "kind": kind,
            "props": props,
            "match": match,
            "rank": secrets.randbits(62) if plain else None,
        }

    def create_relationship(
        self, start_node_id, end_node_id, rel_type, properties=None, **options
    ):
        action = self._edge_action(
            start_node_id, end_node_id, rel_type, properties, plain=True
        )
        return self._apply_actions([action])[0]

    def create_relationships(self, records):
        return self._apply_actions(
            [
                self._edge_action(src, dst, kind, props, plain=True)
                for src, dst, kind, props in records
            ]
        )

    @consistent_read
    def get_nodes_by_id(self, ids):
        return self._get_nodes_by_id([self._vid(vid) for vid in ids])

    def merge_relationship(self, src, dst, kind, properties, match):
        return self._apply_actions(
            [self._edge_action(src, dst, kind, properties, match)]
        )[0]

    def update_relationship(self, rel_id, properties, merge=True):
        self._edge_ref(rel_id)
        check_props(properties)
        return self._apply_actions(
            [
                {
                    "op": "edge_patch",
                    "id": _json(json.loads(rel_id)),
                    "props": properties,
                    "merge": bool(merge),
                }
            ]
        )[0]

    def _incident(self, ids, rel_type, direction, limit=None, *, raw=False):
        suffix = _direction(direction)
        params = {"kind": rel_type} if rel_type is not None else {}
        where = f" WHERE {_EDGE}.kind == $kind" if params else ""
        edges = {}
        for batch in _chunks(ids):
            refs = ",".join(self._ref(vid) for vid in batch)
            query = (
                f"GO FROM {refs} OVER {_EDGE}{suffix}{where} YIELD DISTINCT edge AS e"
            )
            for row in self._query(query, params):
                edge = self._relationship(row["e"])
                edges[edge["id"]] = edge
        if raw:
            values = list(edges.values())
        else:
            selected = {edge["id"]: edge for edge in self._visible(edges.values())}
            vids = {self._vid(vid) for vid in ids}
            for key, change in self._overlay("edges").items():
                edge = change["after"]
                selected.pop(key, None)
                if (
                    edge is not None
                    and (rel_type is None or edge["type"] == rel_type)
                    and (
                        (direction != "in" and edge["start_node_id"] in vids)
                        or (direction != "out" and edge["end_node_id"] in vids)
                    )
                ):
                    selected[key] = edge
            values = list(selected.values())
        return values if limit is None else values[:limit]

    def _all_edges(self, rel_type=None, limit=None):
        params = {"kind": rel_type} if rel_type is not None else {}
        where = " WHERE properties(e).kind == $kind" if params else ""
        query = f"MATCH ()-[e:{_EDGE}]->(){where} RETURN e"
        overlay = self._overlay("edges")
        if overlay:
            candidates = {
                edge["id"]: edge
                for edge in self._visible_rows(
                    query, params, "e", self._relationship, None
                )
            }
            for key, change in overlay.items():
                candidates.pop(key, None)
                edge = change["after"]
                if edge is not None and (rel_type is None or edge["type"] == rel_type):
                    candidates[key] = edge
            result = list(candidates.values())
            return result if limit is None else result[:limit]
        if limit is not None:
            query += ", src(e) AS sort_src, dst(e) AS sort_dst, rank(e) AS sort_rank ORDER BY sort_src, sort_dst, sort_rank"
        return self._visible_rows(query, params, "e", self._relationship, limit)

    @consistent_read
    def get_relationships(
        self, node_id=None, rel_type=None, direction="both", limit=100, **options
    ):
        _direction(direction)
        limit = sanitize_limit(limit)
        if not limit:
            return []
        if node_id is not None:
            return self._incident([node_id], rel_type, direction, limit)
        return list(self._all_edges(rel_type, limit))

    def _edge_ref(self, rel_id):
        try:
            data = json.loads(rel_id)
            if not isinstance(data, list) or len(data) != 3:
                raise ValueError
            src, dst, rank = data
            if type(rank) is not int or not 0 <= rank < 2**63:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise ValidationError("Invalid NebulaGraph relationship ID") from exc
        return f"{self._ref(src)}->{self._ref(dst)}@{rank}"

    def delete_relationship(self, rel_id, **options):
        self._edge_ref(rel_id)
        return self._apply_actions(
            [
                {
                    "op": "edge_patch",
                    "id": _json(json.loads(rel_id)),
                    "props": None,
                    "merge": False,
                }
            ]
        )[0]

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

    @consistent_read
    def get_neighbors(
        self, node_id, rel_type=None, direction="both", depth=1, **options
    ):
        _direction(direction)
        start = self._vid(node_id)
        visited = self._walk(start, rel_type, direction, depth)
        nodes = self._get_nodes_by_id(list(visited)[1:])
        return [nodes[vid] for vid in visited if vid in nodes]

    @consistent_read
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

    @consistent_read
    def get_stats(self):
        vertices = self.get_nodes(limit=2**63 - 1)
        edges = list(self._all_edges())
        return {
            "node_count": len(vertices),
            "relationship_count": len(edges),
            "label_counts": dict(
                Counter(label for node in vertices for label in set(node["labels"]))
            ),
            "relationship_type_counts": dict(Counter(edge["type"] for edge in edges)),
        }

    @consistent_read
    def degree_centrality(
        self, labels=None, rel_type=None, direction="both", **options
    ):
        _direction(direction)
        counts = Counter()
        for edge in self._all_edges(rel_type):
            src, dst = edge["start_node_id"], edge["end_node_id"]
            if direction != "in":
                counts[src] += 1
            if direction != "out" and (direction == "in" or src != dst):
                counts[dst] += 1
        nodes = self.get_nodes(labels=labels, limit=2**63 - 1)
        return sorted(
            (
                {"id": node["id"], "n": node, "degree": counts[node["id"]]}
                for node in nodes
            ),
            key=lambda row: row["degree"],
            reverse=True,
        )

    @consistent_read
    def connected_components(self, labels=None, **options):
        from .operations import GraphOperations

        return GraphOperations.weak_components(self, labels, **options)

    def create_index(self, label, property_name, index_type="btree", **options):
        """Build an equality acceleration index for a managed text field.

        This explicit schema operation is intended for a maintenance window;
        all application writers must be paused/restarted across the change.
        """
        if self._mutation_ready and self._require_lane()["holder"]:
            raise ProcessingError(
                "Reconcile active graph publications before index maintenance"
            )
        if index_type not in ("btree", "equality", "range") or (
            property_name not in _TEXT_FIELDS
        ):
            raise NotImplementedError(
                "NebulaGraph portable indexes accelerate equality on managed "
                "text fields only; use native schema for other index types"
            )
        if index_type == "range":
            raise NotImplementedError("NebulaGraph projected indexes are equality-only")
        if (
            "index_name" in options
            and options["index_name"] != _INDEX_NAMES[property_name]
        ):
            raise ValidationError(
                "Managed NebulaGraph index names are assigned by the adapter"
            )
        sanitize_identifier(label, "logical label")
        field, index = _PROJECTIONS[property_name], _INDEX_NAMES[property_name]
        timeout = float(options.get("build_timeout", self.timeout))
        if not 0 < timeout < float("inf"):
            raise ValidationError("Index build timeout must be positive and finite")
        limit = sanitize_limit(options.get("max_backfill", 100000))
        with self._lock:
            self._discover_projections()
            if property_name in self._indexes:
                return True
            nodes = [
                self._node(row["n"])
                for row in self._query(f"MATCH (n:{_NODE}) RETURN n LIMIT {limit + 1}")
            ]
            if len(nodes) > limit:
                raise ProcessingError(
                    "NebulaGraph index build exceeds its backfill budget"
                )
            deadline = monotonic() + timeout

            def wait_for(operation):
                while True:
                    try:
                        return operation()
                    except ProcessingError as exc:
                        if monotonic() >= deadline or not any(
                            token in str(exc).lower()
                            for token in (
                                "not found",
                                "unknown",
                                "not exist",
                                "can't find",
                                "invalid column",
                                "invalid prop",
                                "not supported",
                            )
                        ):
                            raise
                        sleep(0.5)

            if property_name not in self._projections:
                self._query(f"ALTER TAG {_NODE} ADD ({field} fixed_string(64) NULL)")
                self._projections.add(property_name)
            # A MATCH projection may return NULL before the new column has
            # propagated. Retry the idempotent backfill on a stale graphd schema.
            wait_for(
                lambda: self._insert_nodes(
                    nodes, [n["id"] for n in nodes], internal=True
                )
            )
            wait_for(
                lambda: self._query(
                    f"CREATE TAG INDEX IF NOT EXISTS {index} ON {_NODE}({field})"
                )
            )
            wait_for(lambda: self._query(f"REBUILD TAG INDEX {index}"))
            while monotonic() < deadline:
                state = self._index_status().get(index)
                if state == "FINISHED":
                    self._indexes.add(property_name)
                    return True
                if state in {"FAILED", "STOPPED", "INVALID"}:
                    raise ProcessingError(f"NebulaGraph index rebuild {state.lower()}")
                sleep(0.5)
            raise ProcessingError(
                "NebulaGraph index rebuild did not finish before timeout"
            )
