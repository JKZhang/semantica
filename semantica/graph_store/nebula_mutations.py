"""NebulaGraph committed views and fenced materialization.

A single durable compare-and-swap publication vertex per graph space is the
linearization point. A commit first publishes *all* after-images together; it
then materializes them into the regular indexed graph. No base row is changed
before publication. A crashed materializer may be helped by another process.
"""

from contextvars import ContextVar
from functools import wraps
import hashlib
import json
from time import monotonic, sleep, time
from uuid import uuid4

from .mutation_plan import DEAD, MAX_STEPS, REV, check_props, encode_plan, read_changes
from .operations import _node_vid
from .publication import OWNER, GraphPublicationPending, NodeRef
from ..utils.exceptions import ProcessingError, ValidationError

_NODE, _EDGE = "semantica_node", "semantica_edge"
_LEDGER, _LANE = "semantica_publication", "semantica_write_lane"
_RESULT = "semantica_write_result"
_LANE_ID = hashlib.sha256(_LANE.encode()).hexdigest()[:32]
_INFINITY = 2**63 - 1


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


def consistent_read(method):
    @wraps(method)
    def guarded(self, *args, **kwargs):
        return self.read_consistently(lambda: method(self, *args, **kwargs))

    return guarded


class NebulaMutations:
    def _init_mutations(self):
        self._mutation_ready = False
        self._read_view = ContextVar("semantica_nebula_view", default=None)

    def _prepare_mutations(self):
        if self.initialize_schema:
            self._query(
                f"CREATE TAG IF NOT EXISTS {_LANE} "
                "(holder string NOT NULL, epoch int NOT NULL, phase int NOT NULL, "
                "frame string NOT NULL)"
            )
            self._query(
                f"CREATE TAG IF NOT EXISTS {_RESULT} "
                "(body string NOT NULL, saved_at timestamp NOT NULL) "
                'TTL_DURATION = 86400, TTL_COL = "saved_at"'
            )
        elif _LANE not in {row["Name"] for row in self._query("SHOW TAGS")}:
            # Old read-only deployments must not initiate uncoordinated writes.
            return
        deadline = monotonic() + self.timeout
        while True:
            try:
                row = self._lane()
                if row is None and self.initialize_schema:
                    self._query(
                        f"INSERT VERTEX IF NOT EXISTS {_LANE}(holder,epoch,phase,frame) "
                        f'VALUES "{_LANE_ID}":("",0,0,"")'
                    )
                    row = self._lane()
                if row is None:
                    raise ProcessingError("NebulaGraph write lane needs initialization")
                self._receipt(_LANE_ID)  # wait for the result tag on graphd as well
                self._mutation_ready = True
                return
            except ProcessingError as exc:
                if (
                    monotonic() >= deadline
                    or not self.initialize_schema
                    or not any(
                        marker in str(exc).lower()
                        for marker in (
                            "unknown tag",
                            "not found",
                            "not exist",
                            "no schema",
                            "tagnotfound",
                        )
                    )
                ):
                    raise
                sleep(0.25)

    def _lane(self):
        rows = self._query(
            f'FETCH PROP ON {_LANE} "{_LANE_ID}" YIELD '
            "properties(vertex).holder AS holder, properties(vertex).epoch AS epoch, "
            "properties(vertex).phase AS phase, properties(vertex).frame AS frame"
        )
        return rows[0] if rows and rows[0]["holder"] is not None else None

    def _require_lane(self):
        row = self._lane()
        if row is None:
            raise ProcessingError("NebulaGraph write lane is missing")
        return row

    @staticmethod
    def _lane_key(row):
        return row["holder"], row["epoch"], row["phase"]

    def _transition(self, before, *, holder, phase, frame):
        """Change one tag atomically, fenced by the exact former generation."""
        try:
            status = self._query(
                f'UPDATE VERTEX ON {_LANE} "{_LANE_ID}" '
                "SET holder=$next_holder, phase=$next_phase, frame=$frame, epoch=$next_epoch "
                "WHEN holder==$holder AND phase==$phase AND epoch==$epoch YIELD epoch AS applied",
                {
                    "next_holder": holder,
                    "next_phase": phase,
                    "frame": frame,
                    "next_epoch": before["epoch"] + 1,
                    "holder": before["holder"],
                    "phase": before["phase"],
                    "epoch": before["epoch"],
                },
            )
        except ProcessingError:
            if self._lane_key(self._require_lane()) != self._lane_key(before):
                return False
            raise
        return bool(status and status[0]["applied"] == before["epoch"] + 1)

    def read_consistently(self, reader):
        if self._read_view.get() is not None or not self._mutation_ready:
            return reader()
        for _ in range(12):
            before = self._require_lane()
            frame = json.loads(before["frame"]) if before["phase"] == 1 else {}
            token = self._read_view.set(frame)
            try:
                result = reader()
            except Exception:
                if self._lane_key(before) == self._lane_key(self._require_lane()):
                    raise
                continue
            finally:
                self._read_view.reset(token)
            if self._lane_key(before) == self._lane_key(self._require_lane()):
                return result
        raise ProcessingError(
            "Concurrent NebulaGraph publications prevented a stable read"
        )

    def _overlay(self, kind):
        return (self._read_view.get() or {}).get(kind, {})

    @staticmethod
    def _managed_base(record):
        props = record["properties"]
        if props.get(DEAD):
            return None
        return {
            **{k: v for k, v in record.items() if k != "_storage_token"},
            "properties": {
                k: v for k, v in props.items() if k not in (DEAD, REV, OWNER)
            },
        }

    def _receipt(self, vid):
        records = self._query(
            f"FETCH PROP ON {_RESULT} {self._ref(vid)} YIELD properties(vertex).body AS body"
        )
        return json.loads(records[0]["body"]) if records and records[0]["body"] else []

    def _submit_mutation(self, manifest, batch_id=None):
        if not self._mutation_ready or not self._publication_ready:
            raise ProcessingError(
                "Initialize the NebulaGraph write lane before mutating"
            )
        if getattr(self, "_legacy_pending", None) is not False:
            self._legacy_pending = bool(
                self._query(
                    f"MATCH (j:{_LEDGER}) WHERE j.{_LEDGER}.next_retry <= $last "
                    f"AND j.{_LEDGER}.published == false AND j.{_LEDGER}.manifest ENDS WITH $legacy "
                    "RETURN id(j) AS vid LIMIT 1",
                    {"last": _INFINITY, "legacy": ',"version":1}'},
                )
            )
            if self._legacy_pending:
                raise ProcessingError(
                    "Reconcile legacy NebulaGraph publication jobs before writing"
                )
        batch_id = batch_id or uuid4().hex
        vid, row = self._register_publication(batch_id, manifest)
        if row["published"]:
            return self._receipt(vid)
        return self._resume_mutation(vid, row)

    def _apply_actions(self, actions):
        if not actions:
            return []
        if len(actions) > MAX_STEPS:
            raise ValidationError("Graph write group exceeds its step budget")
        return self._submit_mutation(encode_plan({"version": 2, "actions": actions}))

    def _resume_mutation(self, vid, row, stop=None):
        if row["published"]:
            return self._receipt(vid)
        batch_id = row["batch_id"]
        if row.get("next_retry", 0) < 0:
            raise ValidationError("Graph write group was rejected before publication")
        try:
            for _ in range(64):
                if stop is not None and stop.is_set():
                    return None
                if self._read_publications([vid]).get(vid):
                    # Reconcile must also finish releasing a lane after a crash
                    # between recording the receipt and the final CAS.
                    active = self._require_lane()
                    if active["holder"] == vid:
                        self._transition(active, holder="", phase=0, frame="")
                    return self._receipt(vid)
                lane = self._require_lane()
                if not lane["holder"]:
                    self._transition(lane, holder=vid, phase=0, frame="")
                    continue
                if lane["holder"] != vid:
                    active = self._publication_record(lane["holder"])
                    if not active:
                        raise ProcessingError(
                            "Active NebulaGraph write has no durable receipt"
                        )
                    # Help a crashed or slow owner; unrelated writers cannot
                    # overtake a committed-but-not-yet-materialized change.
                    try:
                        self._advance_mutation(lane, active)
                    except ValidationError:
                        pass
                    continue
                result = self._advance_mutation(lane, row)
                if result is not None:
                    return result
            raise ProcessingError("NebulaGraph write lane is busy")
        except ValidationError:
            raise
        except Exception as exc:
            try:
                if self._read_publications([vid]).get(vid):
                    active = self._require_lane()
                    if active["holder"] == vid:
                        self._transition(active, holder="", phase=0, frame="")
                    return self._receipt(vid)
            except ProcessingError:
                pass
            raise GraphPublicationPending(batch_id) from exc

    def _advance_mutation(self, lane, row):
        vid = lane["holder"]
        if lane["phase"] == 0:
            try:
                if (
                    hashlib.sha256(row["manifest"].encode()).hexdigest()
                    != row["digest"]
                ):
                    # Another worker may already have cleared the manifest
                    # after completing the same job. Reload the fence.
                    if self._lane_key(lane) != self._lane_key(self._require_lane()):
                        return None
                    raise ProcessingError("Graph write manifest integrity check failed")
                plan = self._plan_mutations(json.loads(row["manifest"]))
                serialized = encode_plan(plan)
            except ValidationError as exc:
                # A rejected plan has not changed the base graph. Mark the
                # lane rejected atomically so a competing planner cannot commit it.
                self._transition(lane, holder=vid, phase=2, frame=str(exc)[:500])
                return None
            self._transition(lane, holder=vid, phase=1, frame=serialized)
            return None
        if lane["phase"] == 2:
            if self._lane_key(lane) == self._lane_key(self._require_lane()):
                self._query(
                    f"UPDATE VERTEX ON {_LEDGER} {self._ref(vid)} SET next_retry = -1"
                )
                self._transition(lane, holder="", phase=0, frame="")
            raise ValidationError(
                lane["frame"] or "Graph write group was rejected before publication"
            )
        if lane["phase"] != 1:
            raise ProcessingError("Unknown NebulaGraph write lane phase")
        frame = json.loads(lane["frame"])
        for kind in ("nodes", "edges"):
            for key, change in frame[kind].items():
                if not self._materialize_change(kind, key, change, vid):
                    if self._lane_key(lane) != self._lane_key(self._require_lane()):
                        return None  # another process finished this frame
                    raise ProcessingError(
                        "Graph materialization could not verify its fence"
                    )
        if frame["results"]:
            self._query(
                f"INSERT VERTEX IF NOT EXISTS {_RESULT}(body,saved_at) "
                f"VALUES {self._ref(vid)}:($result,$stamp)",
                {"result": encode_plan(frame["results"]), "stamp": int(time())},
            )
        # CAS-fenced record writes above ensure a stale worker cannot
        # overwrite a newer write even if the lane changes between RPCs.
        self._query(
            f"UPDATE VERTEX ON {_LEDGER} {self._ref(vid)} "
            "SET published = true, next_retry = 9223372036854775807, manifest = ''"
        )
        self._transition(lane, holder="", phase=0, frame="")
        return frame["results"]

    def _raw_edge(self, key):
        rows = self._query(
            f"FETCH PROP ON {_EDGE} {self._edge_ref(key)} YIELD edge AS e"
        )
        return self._relationship(rows[0]["e"]) if rows else None

    def _plan_mutations(self, request):
        """Build after-images without altering the base graph."""
        from .nebula_store import _PROJECTIONS

        frame = {"nodes": {}, "edges": {}, "results": []}
        cache = {"nodes": {}, "edges": {}}
        refs = {}

        def raw(kind, key):
            records = cache[kind]
            if key not in records:
                records[key] = (
                    self._get_nodes_by_id([key], raw=True).get(key)
                    if kind == "nodes"
                    else self._raw_edge(key)
                )
            return records[key]

        def visible(kind, key):
            if key in frame[kind]:
                return frame[kind][key]["after"]
            record = raw(kind, key)
            if record is None or record["properties"].get(DEAD):
                return None
            if OWNER in record["properties"] and not self._visible([record]):
                raise ProcessingError(
                    "A legacy publication must finish before modifying its records"
                )
            return self._managed_base(record)

        def stage(kind, key, shape, after):
            former = raw(kind, key)
            frame[kind][key] = {
                "old": former["_storage_token"] if former is not None else None,
                "after": after,
                "shape": shape if after is None else None,
            }
            if len(frame["nodes"]) + len(frame["edges"]) > MAX_STEPS:
                raise ValidationError(
                    "Graph write group exceeds its materialization budget"
                )

        def resolve(ref, allow_new=False):
            if isinstance(ref, (str, int)):
                return self._vid(ref)
            if isinstance(ref, dict):
                ref = NodeRef(**ref)
            if ref not in refs:
                vid = _node_vid(ref.label, ref.key, ref.value)
                current = visible("nodes", vid)
                if (
                    current
                    and ref.label in current["labels"]
                    and current["properties"].get(ref.key) == ref.value
                ):
                    refs[ref] = vid
                else:
                    matches = self.find_nodes_native(
                        ref.label, {ref.key: ref.value}, None, False, 2
                    )
                    if matches is None:
                        matches = self.get_nodes(
                            [ref.label], {ref.key: ref.value}, limit=2
                        )
                    if len(matches) > 1:
                        raise ValidationError("Ambiguous graph node identity")
                    if matches:
                        refs[ref] = matches[0]["id"]
                    elif allow_new:
                        refs[ref] = vid
                    else:
                        raise ValidationError("Graph write endpoint does not exist")
            return refs[ref]

        def incident(ids, kind=None, direction="both"):
            found = {}
            for edge in self._incident(list(ids), kind, direction, raw=True):
                cache["edges"].setdefault(edge["id"], edge)
                if edge["id"] not in frame["edges"]:
                    current = visible("edges", edge["id"])
                    if current is not None:
                        found[edge["id"]] = current
            for key, change in frame["edges"].items():
                edge = change["after"]
                if (
                    edge is not None
                    and (kind is None or kind == edge["type"])
                    and (
                        (direction != "in" and edge["start_node_id"] in ids)
                        or (direction != "out" and edge["end_node_id"] in ids)
                    )
                ):
                    found[key] = edge
            return list(found.values())

        def node_put(key, labels, props, mode, business_key=None):
            check_props(props)
            current = visible("nodes", key)
            if (
                business_key is not None
                and current is not None
                and (
                    labels[0] not in current["labels"]
                    or current["properties"].get(business_key) != props[business_key]
                )
            ):
                raise ValidationError("NebulaGraph application key collision")
            if current is not None and mode == "new":
                if any(current["properties"].get(k) != v for k, v in props.items()):
                    raise ValidationError(
                        "Graph write group cannot overwrite an existing node"
                    )
                return current
            if current is not None and mode == "merge":
                labels = current["labels"]
                props = {**current["properties"], **props}
            result = {"id": key, "labels": labels, "properties": props}
            if current != result:
                stage("nodes", key, None, result)
            return result

        def patch_node(key, props, merge, detach, strict):
            current = visible("nodes", key)
            if current is None:
                if strict:
                    raise ValidationError("Graph write target node does not exist")
                return False if props is None else {}
            if props is not None:
                check_props(props)
                result = {
                    **current,
                    "properties": (
                        {**current["properties"], **props} if merge else props
                    ),
                }
                if result != current:
                    stage("nodes", key, None, result)
                return result
            related = incident({key})
            if related and not detach:
                raise ValidationError(
                    "Cannot delete a node with relationships (detach=False)"
                )
            for edge in related:
                stage("edges", edge["id"], {"type": edge["type"]}, None)
            stage("nodes", key, {"labels": current["labels"]}, None)
            return True

        def edge_put(src, dst, kind, props, match, rank=None, update=False):
            check_props(props)
            check_props(match)
            if not isinstance(kind, str) or not kind:
                raise ValidationError("Relationship type must be a nonempty string")
            if visible("nodes", src) is None or visible("nodes", dst) is None:
                raise ValidationError("Graph relationship endpoints must exist")
            if rank is None:
                rank = self._merge_rank(kind, match)
                proposed = _json([src, dst, rank])
                current = visible("edges", proposed)
                if current is None:
                    matches = [
                        edge
                        for edge in incident({src}, kind, "out")
                        if edge["end_node_id"] == dst
                        and all(
                            edge["properties"].get(k) == v for k, v in match.items()
                        )
                    ]
                    if len(matches) > 1:
                        raise ValidationError("Ambiguous graph relationship identity")
                    current = matches[0] if matches else None
            else:
                current = visible("edges", _json([src, dst, rank]))
            key = current["id"] if current else _json([src, dst, rank])
            desired = {**props, **match}
            if current is not None:
                if current["type"] != kind or any(
                    current["properties"].get(k) != v for k, v in match.items()
                ):
                    raise ValidationError("Graph relationship identity collision")
                if not update:
                    if any(
                        current["properties"].get(k) != v for k, v in desired.items()
                    ):
                        raise ValidationError(
                            "Graph write group cannot overwrite an existing relationship"
                        )
                    return current
                desired = {**current["properties"], **desired}
            result = {
                "id": key,
                "start_node_id": src,
                "end_node_id": dst,
                "type": kind,
                "properties": desired,
            }
            if current != result:
                stage("edges", key, None, result)
            return result

        def patch_edge(key, props, merge, strict):
            self._edge_ref(key)
            key = _json(json.loads(key))
            if (
                props is None
                and key in frame["edges"]
                and frame["edges"][key]["after"] is None
            ):
                return True
            current = visible("edges", key)
            if current is None:
                if strict:
                    raise ValidationError(
                        "Graph write target relationship does not exist"
                    )
                return False if props is None else {}
            if props is None:
                stage("edges", key, {"type": current["type"]}, None)
                return True
            check_props(props)
            result = {
                **current,
                "properties": ({**current["properties"], **props} if merge else props),
            }
            if result != current:
                stage("edges", key, None, result)
            return result

        if "graph" in request:
            nodes, links, patches, edge_patches = read_changes(request)
            upsert = request["allow_upsert"]
            for node in nodes:
                ref = node.ref
                node_put(
                    resolve(ref, allow_new=True),
                    [ref.label],
                    {"id": ref.value, **node.properties, ref.key: ref.value},
                    "merge" if upsert and not node.immutable else "new",
                    ref.key,
                )
            for link in links:
                edge_put(
                    resolve(link.source),
                    resolve(link.target),
                    link.kind,
                    link.properties,
                    link.match,
                    update=upsert,
                )
            for change in patches:
                if change.all_matches:
                    ref = change.target
                    matches = self.get_nodes(
                        [ref.label], {ref.key: ref.value}, limit=MAX_STEPS + 1
                    )
                    keys = {node["id"] for node in matches}
                    for key, item in frame["nodes"].items():
                        node = item["after"]
                        keys.discard(key)
                        if (
                            node
                            and ref.label in node["labels"]
                            and node["properties"].get(ref.key) == ref.value
                        ):
                            keys.add(key)
                    if not keys:
                        raise ValidationError("Graph delete selector matched no nodes")
                    for key in sorted(keys):
                        patch_node(key, None, False, change.detach, True)
                else:
                    patch_node(
                        resolve(change.target),
                        change.properties,
                        change.merge,
                        change.detach,
                        True,
                    )
            for change in edge_patches:
                patch_edge(change.target, change.properties, change.merge, True)
        for step in request.get("actions", ()):
            op = step["op"]
            if op == "logical_put":
                logical = NodeRef(**step["ref"])
                result = node_put(
                    resolve(logical, allow_new=True),
                    [logical.label],
                    step["props"],
                    "merge",
                    logical.key,
                )
            elif op == "node_put":
                result = node_put(
                    step["id"],
                    step["labels"],
                    step["props"],
                    step["mode"],
                    step.get("business_key"),
                )
            elif op == "node_patch":
                result = patch_node(
                    step["id"], step["props"], step["merge"], step["detach"], False
                )
            elif op == "edge_put":
                result = edge_put(
                    step["src"],
                    step["dst"],
                    step["kind"],
                    step["props"],
                    step["match"],
                    step.get("rank"),
                    update=True,
                )
            elif op == "edge_patch":
                result = patch_edge(step["id"], step["props"], step["merge"], False)
            else:
                raise ValidationError("Invalid graph write plan operation")
            frame["results"].append(result)
        # Persist which projected fields are part of the fenced physical write.
        # Index maintenance is offline relative to the write lane.
        frame["projections"] = {
            field: _PROJECTIONS[field] for field in sorted(self._projections)
        }
        for change in frame["nodes"].values():
            change["projections"] = frame["projections"]
        return frame

    def _materialize_change(self, kind, key, change, vid):
        from .nebula_store import _index_value

        after = change["after"]
        former = change["old"]
        props = {**(after["properties"] if after else {DEAD: True}), REV: vid}
        payload = _json(props)
        params = {"new_props": payload, "old_props": former}
        if kind == "nodes":
            ref = self._ref(key)
            tag = _NODE
            entity = "VERTEX"
            shape = (after or change["shape"])["labels"]
            params["shape"] = _json(shape)
            columns = ["labels_json", "props_json"]
            variables = ["shape", "new_props"]
            for i, (field, column) in enumerate(change["projections"].items()):
                columns.append(column)
                name = f"projected{i}"
                variables.append(name)
                params[name] = _index_value(props.get(field))

            def get():
                return self._get_nodes_by_id([key], raw=True).get(key)

        else:
            ref = self._edge_ref(key)
            tag = _EDGE
            entity = "EDGE"
            params["shape"] = (after or change["shape"])["type"]
            columns = ["kind", "props_json"]
            variables = ["shape", "new_props"]

            def get():
                return self._raw_edge(key)

        current = get()
        if current is None or current["_storage_token"] != payload:
            if current is None and former is None:
                self._query(
                    f"INSERT {entity} IF NOT EXISTS {tag}({','.join(columns)}) "
                    f"VALUES {ref}:("
                    + ",".join(f"${name}" for name in variables)
                    + ")",
                    params,
                )
            elif current is not None and former == current["_storage_token"]:
                self._query(
                    f"UPDATE {entity} ON {tag} {ref} SET "
                    + ",".join(
                        f"{col}=${name}" for col, name in zip(columns, variables)
                    )
                    + " WHEN props_json==$old_props",
                    params,
                )
            else:
                return False
            current = get()
        if current is None or current["_storage_token"] != payload:
            return False
        if kind != "nodes":
            src, dst, rank = json.loads(key)
            reverse = self._query(
                f"GO FROM {self._ref(dst)} OVER {_EDGE} REVERSELY "
                "WHERE src(edge)==$source AND rank(edge)==$edge_rank YIELD edge AS e",
                {"source": src, "edge_rank": rank},
            )
            if not any(
                self._relationship(row["e"])["_storage_token"] == payload
                for row in reverse
            ):
                return False
        return True
