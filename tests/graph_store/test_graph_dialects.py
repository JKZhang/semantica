"""Contract tests: the same application code runs against both graph dialects."""

import json
import os
from datetime import datetime, timedelta, timezone
from time import monotonic, sleep
from uuid import uuid4

import pytest

from semantica.context.causal_analyzer import CausalChainAnalyzer
from semantica.context.decision_models import Decision
from semantica.context.decision_query import DecisionQuery
from semantica.context.decision_recorder import DecisionRecorder
from semantica.graph_store import GraphStore
from semantica.kg.graph_builder import GraphBuilder
from semantica.utils.exceptions import ConfigurationError, ValidationError


def test_profiles_and_config_file(tmp_path, monkeypatch):
    monkeypatch.setenv("TEST_NEBULA_PASSWORD", "fake-test-secret")
    config = {
        "graph_db": {
            "dialect": "nebula",
            "nebula": {
                "space": "demo",
                "host": "example.test",
                "password_env": "TEST_NEBULA_PASSWORD",
            },
            "neo4j": {"uri": "bolt://other.test:7687", "user": "service"},
        },
    }
    target = tmp_path / "semantica.yaml"
    target.write_text(json.dumps(config))
    nebula = GraphStore.from_config(target)
    assert nebula.backend == "nebula"
    assert nebula._store_backend.host == "example.test"
    assert "uri" not in nebula.config
    neo = GraphStore.from_config(target, dialect="neo4j")
    assert neo.backend == "neo4j"
    assert neo._store_backend.uri == "bolt://other.test:7687"
    assert "password" not in neo.config
    assert (
        GraphStore.from_config({"graph_db": {"backend": "nebulagraph"}}).backend
        == "nebula"
    )
    with pytest.raises(ConfigurationError, match="disagree"):
        GraphStore.from_config({"graph_db": {"backend": "nebula", "dialect": "neo4j"}})


def test_portable_query_rejects_unsupported_clauses_before_connection():
    store = GraphStore(dialect="nebula")
    for query in [
        "CREATE (n:Person) RETURN n",
        "MATCH (n:Person) RETURN n; DROP SPACE test",
        "MATCH (n) WHERE n.name = $name RETURN other",
        "MATCH (n) WHERE n.name = null RETURN n",
    ]:
        with pytest.raises(ValidationError):
            store.query(query, language="portable")


@pytest.fixture(params=["neo4j", "nebula"])
def graph_config(request, tmp_path):
    if not os.getenv("SEMANTICA_DIALECT_LIVE"):
        pytest.skip(
            "Set SEMANTICA_DIALECT_LIVE=1 for a local throwaway dual-engine test"
        )
    from nebula3.Config import Config
    from nebula3.gclient.net import ConnectionPool

    token = uuid4().hex
    space = "sg_" + token
    root = {
        "graph_db": {
            "dialect": request.param,
            "neo4j": {
                "uri": "bolt://127.0.0.1:7687",
                "user": "neo4j",
                "password": "unused",
                "database": "neo4j",
            },
            "nebula": {"host": "127.0.0.1", "space": space, "password": "nebula"},
        }
    }
    path = tmp_path / "semantica.yaml"
    path.write_text(json.dumps(root))
    if request.param == "neo4j":
        try:
            yield path, token
        finally:
            with GraphStore.from_config(path) as store:
                store.execute_query(
                    "MATCH (n {fixture_id:$token}) DETACH DELETE n",
                    {"token": token},
                )
        return
    pool = ConnectionPool()
    assert pool.init([("127.0.0.1", 9669)], Config())
    try:
        with pool.session_context("root", "nebula") as session:
            result = session.execute(
                f"CREATE SPACE {space} "
                "(partition_num=3, replica_factor=1, vid_type=FIXED_STRING(256))"
            )
            assert result.is_succeeded(), result.error_msg()
            deadline = monotonic() + 20
            try:
                while not (result := session.execute(f"USE {space}")).is_succeeded():
                    assert monotonic() < deadline, result.error_msg()
                    sleep(0.5)
                yield path, token
            finally:
                result = session.execute(f"DROP SPACE IF EXISTS {space}")
                assert result.is_succeeded(), result.error_msg()
    finally:
        pool.close()


def test_portable_business_workflow(graph_config):
    path, token = graph_config
    first, second, entity = (f"{key}-{token}" for key in ("first", "second", "entity"))
    now = datetime(2026, 12, 10, 9, 15, tzinfo=timezone.utc) + timedelta(
        hours=int(token[:6], 16) % 100000
    )

    def record(recorder, key, when):
        recorder.record_decision(
            Decision(
                decision_id=key,
                category=token,
                scenario="warehouse",
                reasoning="check stock",
                outcome="approved",
                confidence=0.91,
                timestamp=when,
                decision_maker="ops",
                metadata={"region": "CN"},
            ),
            [entity],
            [],
        )

    with GraphStore.from_config(path) as store:
        ops = store.operations
        # A legacy vertex with a non-hashed VID.
        store.create_node(
            ["Entity"], {"id": entity, "name": "Inventory", "fixture_id": token}
        )
        policy = "policy-" + token
        for version in ("v1", "v2"):
            ops.put_node(
                "Policy",
                "id",
                f"{policy}/{version}",
                {
                    "policy_id": policy,
                    "version": version,
                    "updated_at": version,
                    "fixture_id": token,
                },
            )
        recorder = DecisionRecorder(store)
        record(recorder, first, now)
        record(recorder, second, now + timedelta(minutes=5))
        recorder.link_entities(first, [entity])
        recorder.link_precedents(second, [first], ["similar"])
        recorder.link_precedents(second, [first], ["similar"])
        assert recorder.apply_policies(first, [policy]) == [
            {"policy_id": policy, "version": "v2"}
        ]
        recorder.record_approval_chain(first, ["Ada"], ["email"], ["verified"])
        recorder.capture_cross_system_context(first, {"inventory": {"sku": "ABC"}})
        exception = recorder.record_exception(
            first, policy, "urgent", "Ada", "email", "approved"
        )
        query = DecisionQuery(store)
        assert [d.decision_id for d in query.find_by_entity(entity)] == [second, first]
        assert [d.decision_id for d in query.find_by_category(token, limit=1)] == [
            second
        ]
        assert [
            d.decision_id
            for d in query.find_by_time_range(now, now + timedelta(minutes=1))
        ] == [first]
        assert query.find_by_category(token)[0].metadata["region"] == "CN"
        assert (
            query.multi_hop_reasoning(entity, "", max_hops=1)[0].metadata["hop_count"]
            == 1
        )
        assert len(query.trace_decision_path(second, ["PRECEDENT_FOR"])) == 1
        assert any(
            e.exception_id == exception for e in query.find_similar_exceptions("urgent")
        )
        d = ops.node_by_key("Decision", "decision_id", first)
        e = ops.node_by_key("Entity", "id", entity)
        assert len(ops.related(d, "ABOUT", "out")) == 1
        assert (
            ops.related(d, "APPLIED_POLICY", "out")[0][1]["properties"][
                "policy_version"
            ]
            == "v2"
        )
        assert len(ops.related(d, "APPROVED_BY", "out")) == 1
        assert len(ops.related(d, "GRANTED_EXCEPTION", "out")) == 1
        assert len(ops.related(d, "CONTEXT_FROM", "out")) == 1
        target = ops.node_by_key("Decision", "decision_id", second)
        ops.link(d, target, "CAUSED", properties={"recorded_at": now.isoformat()})
        analyzer = CausalChainAnalyzer(store)
        assert [
            row.decision_id for row in analyzer.get_causal_chain(first, "downstream")
        ] == [second]
        assert [row.decision_id for row in analyzer.trace_at_time(second, now)] == [
            first
        ]
        assert analyzer.analyze_causal_network([first, second])["edge_count"] == 1
        assert any(
            {d["id"], target["id"]} <= set(component["nodes"])
            for component in store.analytics.connected_components(["Decision"])
        )
        graph = GraphBuilder(resolve_conflicts=False).load_from_graph_store(store)
        assert any(
            row["source"] == first
            and row["target"] == second
            and row["type"] == "CAUSED"
            for row in graph["relationships"]
        )
        for n in [d, ops.node_by_key("Decision", "decision_id", second)] + [
            n
            for n, rel in ops.related(d)
            if rel["type"] in {"GRANTED_EXCEPTION", "APPROVED_BY", "CONTEXT_FROM"}
        ]:
            store.update_node(n["id"], {"fixture_id": token})
        assert store.query(
            "MATCH (d:Decision)-[r:ABOUT]->(e:Entity {id:$id}) "
            "WHERE d.category=$category RETURN d.decision_id AS id, e.name AS name "
            "ORDER BY d.timestamp DESC LIMIT 2",
            {"id": entity, "category": token},
            language="portable",
        ) == [{"id": second, "name": "Inventory"}, {"id": first, "name": "Inventory"}]
        plain_a = store.create_relationship(
            d["id"], e["id"], "OTHER", {"rank_marker": "a"}
        )
        plain_b = store.create_relationship(
            d["id"], e["id"], "OTHER", {"rank_marker": "b"}
        )
        assert plain_a["id"] != plain_b["id"]
        assert store.update_relationship(plain_a["id"], {"new": "value"})[
            "properties"
        ] == {
            "rank_marker": "a",
            "new": "value",
        }
    with GraphStore.from_config(path) as reopened:
        assert len(DecisionQuery(reopened).find_by_entity(entity)) == 2
        assert reopened.query(
            "MATCH (d:Decision {category:$c}) RETURN count(*) AS total",
            {"c": token},
            language="portable",
        ) == [{"total": 2}]
        from click.testing import CliRunner
        from semantica.cli import main

        connection = CliRunner().invoke(
            main, ["--config", str(path), "--json", "store", "stats"]
        )
        assert connection.exit_code == 0, (connection.output, connection.exception)
        assert json.loads(connection.stdout)["node_count"] >= 2


@pytest.mark.skipif(
    not os.getenv("SEMANTICA_DIALECT_BENCH"), reason="opt-in local timing"
)
def test_read_latency_benchmark(graph_config):
    """Measure warm reads on the same fixture without speed assertions."""
    from statistics import median
    from time import perf_counter

    path, token = graph_config
    with GraphStore.from_config(path) as store:
        nodes = [
            {
                "labels": ["Decision", "Bench"],
                "properties": {
                    "id": f"{token}-{i}",
                    "decision_id": f"{token}-{i}",
                    "category": f"{token}-{i % 10}",
                    "timestamp": f"2026-12-10T09:{(i // 60) % 60:02}:{i % 60:02}+00:00",
                    "fixture_id": token,
                },
            }
            for i in range(1000)
        ]
        store.create_nodes(nodes)
        assert store.create_index("Decision", "category", build_timeout=45)
        if store.backend == "neo4j":
            store.execute_query("CALL db.awaitIndexes(30)", language="native")
        query = DecisionQuery(store, advanced_analytics=False)
        workloads = [
            (
                "key_lookup",
                lambda i: store.operations.node_by_key(
                    "Decision", "decision_id", f"{token}-{i * 13 % 1000}"
                ),
            ),
            (
                "category_top_20",
                lambda i: query.find_by_category(f"{token}-{i % 10}", limit=20),
            ),
        ]
        for name, workload in workloads:
            for i in range(15):
                assert workload(i)
            samples = []
            for i in range(60):
                started = perf_counter()
                assert workload(i)
                samples.append((perf_counter() - started) * 1000)
            print(
                f"BENCH {store.backend} {name}: "
                f"p50={median(samples):.2f}ms p95={sorted(samples)[56]:.2f}ms"
            )


def test_text_index_backfills_updates_and_survives_reopen(graph_config):
    path, token = graph_config
    lookup = "lookup-" + token
    with GraphStore.from_config(path) as store:
        first = store.create_node(
            ["Decision"], {"id": token, "category": lookup, "fixture_id": token}
        )
        no_value = store.create_node(
            ["Decision"], {"id": "none-" + token, "fixture_id": token}
        )
        assert store.create_index("Decision", "category", build_timeout=45)
        if store.backend == "neo4j":
            store.execute_query("CALL db.awaitIndexes(30)", language="native")
        assert [
            n["properties"]["id"]
            for n in store.operations.find_nodes("Decision", {"category": lookup})
        ] == [token]
        store.update_node(first["id"], {"category": lookup + "-new"})
        store.update_node(no_value["id"], {"category": lookup + "-new"})
        added = store.create_node(
            ["Decision"], {"id": "added-" + token, "fixture_id": token}
        )
        assert store.update_node(added["id"], {"category": lookup + "-new"})
        assert store.operations.find_nodes("Decision", {"category": lookup}) == []
    with GraphStore.from_config(path) as reopened:
        assert {
            n["properties"]["id"]
            for n in reopened.operations.find_nodes(
                "Decision", {"category": lookup + "-new"}
            )
        } == {token, "none-" + token, "added-" + token}


def test_publication_failure_does_not_expose_an_approval_chain(
    graph_config, monkeypatch
):
    from semantica.graph_store import GraphPublicationPending
    from semantica.utils.exceptions import ProcessingError

    path, token = graph_config
    config = json.loads(path.read_text())
    config["graph_db"]["nebula"]["publication_retry_interval"] = 0
    if config["graph_db"]["dialect"] != "nebula":
        pytest.skip("This test exercises Nebula's durable recovery")
    with (
        GraphStore.from_config(config) as writer,
        GraphStore.from_config(config) as reader,
    ):
        root = writer.operations.put_node(
            "Decision", "decision_id", token, {"category": token}
        )
        visible = writer.operations.put_node(
            "ApprovalChain",
            "approval_id",
            "earlier-" + token,
            {"timestamp": "2000-01-01", "approver": "already visible"},
        )
        driver = writer._store_backend
        stage = driver._stage_publication_link
        count = 0

        def fail_before_second_edge(*args):
            nonlocal count
            count += 1
            if count == 2:
                raise ProcessingError(
                    "Injected failure after the first edge was stored"
                )
            return stage(*args)

        monkeypatch.setattr(driver, "_stage_publication_link", fail_before_second_edge)
        with pytest.raises(GraphPublicationPending) as error:
            DecisionRecorder(writer).record_approval_chain(
                token, ["Ada", "Lin"], ["email", "system"], ["one", "two"]
            )
        batch_id = error.value.batch_id
        assert count == 2
        # Confirm there really are staged rows, not just an early abort.
        raw = reader.execute_query(
            "MATCH (n:semantica_node) RETURN id(n) AS vid, "
            "n.semantica_node.props_json AS props"
        )["records"]
        pending = [
            n["vid"]
            for n in raw
            if json.loads(n["props"]).get("approver") in {"Ada", "Lin"}
        ]
        assert len(pending) == 2
        assert reader.execute_query(
            "MATCH ()-[e:semantica_edge]->() RETURN count(e) AS total"
        )["records"] == [{"total": 1}]
        assert all(reader.get_node(vid) is None for vid in pending)
        assert not reader.get_relationships(root["id"], "APPROVED_BY")
        assert reader.shortest_path(root["id"], pending[0]) is None
        assert reader.get_stats()["relationship_count"] == 0
        assert reader.operations.find_nodes(
            "ApprovalChain", order_by="timestamp", descending=True, limit=1
        ) == [visible]
        assert reader.query(
            "MATCH (d:Decision)-[r:APPROVED_BY]->(a:ApprovalChain) RETURN count(*) AS total",
            language="portable",
        ) == [{"total": 0}]

    # New writer instance, new connection; no closure or in-memory state to replay.
    with GraphStore.from_config(config) as reopener:
        driver = reopener._store_backend
        # Make the retry due now instead of waiting for the production backoff.
        vid = driver._publication_vid(batch_id)
        driver._query(
            f"UPDATE VERTEX ON semantica_publication {driver._ref(vid)} SET next_retry = 0"
        )
    config["graph_db"]["nebula"]["publication_retry_interval"] = 0.05
    with (
        GraphStore.from_config(config) as worker,
        GraphStore.from_config(path) as reader,
    ):
        deadline = monotonic() + 10
        while True:
            pairs = reader.operations.related(root, "APPROVED_BY", "out")
            if pairs:
                break
            assert (
                monotonic() < deadline
            ), "Background publication recovery never completed"
            sleep(0.075)
        assert len(pairs) == 2
        assert {n["properties"]["approver"] for n, _ in pairs} == {"Ada", "Lin"}
        assert worker.operations.reconcile_publications(batch_id=batch_id) == {
            batch_id: "published"
        }
        assert len(reader.get_relationships(root["id"], "APPROVED_BY")) == 2
        assert reader.get_stats()["relationship_count"] == 2
        from click.testing import CliRunner
        from semantica.cli import main

        cli = CliRunner().invoke(
            main,
            [
                "--config",
                str(path),
                "--json",
                "store",
                "reconcile",
                "--batch-id",
                batch_id,
            ],
        )
        assert cli.exit_code == 0, (cli.output, cli.exception)
        assert json.loads(cli.stdout) == {batch_id: "published"}
        assert reader.query(
            "MATCH (d:Decision)-[r:APPROVED_BY]->(a:ApprovalChain) RETURN count(*) AS total",
            language="portable",
        ) == [{"total": 2}]


def test_publication_retry_does_not_duplicate_nodes_or_links(graph_config):
    from semantica.graph_store import NewLink, NewNode, NodeRef

    path, token = graph_config
    with GraphStore.from_config(path) as graph:
        root = NodeRef("Decision", "decision_id", "pub-" + token)
        leaf = NodeRef("Entity", "id", "leaf-" + token)
        nodes = [
            NewNode(root, {"fixture_id": token}),
            NewNode(leaf, {"fixture_id": token}),
        ]
        links = [NewLink(root, leaf, "ABOUT")]
        ops = graph.operations
        assert ops.publish_batch(nodes=nodes, links=links, batch_id=token) == token
        assert (
            ops.publish_batch(nodes=nodes[::-1], links=links, batch_id=token) == token
        )
        decision = ops.node_by_key(root.label, root.key, root.value)
        assert len(ops.related(decision, "ABOUT", "out")) == 1
        if graph.backend == "nebula":
            with pytest.raises(ValidationError, match="different manifest"):
                ops.publish_batch(nodes=nodes, batch_id=token)
        else:
            # An error in a later operation must roll back Neo4j's earlier write.
            second = NodeRef("Decision", "decision_id", "unpublished-" + token)
            missing = NodeRef("Entity", "id", "missing-" + token)
            import neo4j

            with pytest.raises(neo4j.exceptions.ResultNotSingleError):
                ops.publish_batch(
                    nodes=[NewNode(second, {"fixture_id": token})],
                    links=[NewLink(second, missing, "ABOUT")],
                )
            assert ops.node_by_key(second.label, second.key, second.value) is None


def test_publication_manifest_validates_before_dispatch():
    from semantica.graph_store import NewLink, NewNode, NodeRef

    graph = GraphStore(dialect="nebula")
    node = NodeRef("Decision", "decision_id", "example")
    with pytest.raises(ValidationError, match="Duplicate node"):
        graph.operations.publish_batch(nodes=[NewNode(node), NewNode(node)])
    with pytest.raises(ValidationError, match="Duplicate relationship"):
        link = NewLink(node, node, "CAUSE")
        graph.operations.publish_batch(links=[link, link])
    with pytest.raises(ValidationError, match="Invalid node label"):
        graph.operations.publish_batch(
            nodes=[NewNode(NodeRef("Not-A-Label", "key", "x"))]
        )
    with pytest.raises(ValidationError, match="reserved"):
        graph.operations.publish_batch(
            nodes=[NewNode(node, {"_semantica_publication": "x"})]
        )


def test_publication_recovers_a_lost_completion_acknowledgment(
    graph_config, monkeypatch
):
    from semantica.graph_store import NewNode, NodeRef
    from semantica.utils.exceptions import ProcessingError

    path, token = graph_config
    config = json.loads(path.read_text())
    if config["graph_db"]["dialect"] != "nebula":
        pytest.skip("This test exercises Nebula's publication marker")
    config["graph_db"]["nebula"]["publication_retry_interval"] = 0
    with GraphStore.from_config(config) as graph:
        driver = graph._store_backend
        execute = driver._query
        lost = False

        def lose_completion_ack(statement, parameters=None):
            nonlocal lost
            result = execute(statement, parameters)
            if not lost and "SET published = true" in statement:
                lost = True
                raise ProcessingError("Injected lost completion acknowledgment")
            return result

        monkeypatch.setattr(driver, "_query", lose_completion_ack)
        ref = NodeRef("Decision", "decision_id", "ack-" + token)
        assert (
            graph.operations.publish_batch(nodes=[NewNode(ref)], batch_id=token)
            == token
        )
        assert lost
        assert graph.operations.reconcile_publications(batch_id=token) == {
            token: "published"
        }
        assert graph.operations.node_by_key(ref.label, ref.key, ref.value)
