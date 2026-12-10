"""NebulaGraph 3.8 tests; live tests provision a disposable graph space."""

import os
from time import monotonic, sleep
from uuid import uuid4

import pytest

from semantica.graph_store import GraphStore, NebulaGraphStore
from semantica.graph_store.config import GraphStoreConfig
from semantica.utils.exceptions import ProcessingError, ValidationError


def test_factory_is_lazy_and_selects_nebula():
    for backend in ("nebula", "nebulagraph"):
        store = GraphStore(backend=backend, host="example.test", space="demo")
        assert isinstance(store._store_backend, NebulaGraphStore)
        assert store._store_backend.host == "example.test"
        with pytest.raises(ProcessingError, match="Connect"):
            store.query("RETURN 1")
        store.close()


def test_nebula_environment_config(monkeypatch):
    env = {
        "HOST": "nebula.test",
        "PORT": "19669",
        "USER": "service",
        "PASSWORD": "test-only",
        "SPACE": "test_space",
        "INITIALIZE_SCHEMA": "false",
    }
    for key, value in env.items():
        monkeypatch.setenv(f"GRAPH_STORE_NEBULA_{key}", value)
    assert GraphStoreConfig().get_nebula_config() == {
        "host": "nebula.test",
        "port": 19669,
        "user": "service",
        "password": "test-only",
        "space": "test_space",
        "initialize_schema": False,
        "timeout": 30,
    }


@pytest.mark.parametrize("space", ["demo; USE foo", "demo\n", "x`"])
def test_invalid_space_rejected_before_connection(space):
    with pytest.raises(ValidationError, match="space"):
        GraphStore(backend="nebula", space=space)


@pytest.fixture
def nebula_config():
    host = os.getenv("SEMANTICA_TEST_NEBULA_HOST")
    if not host:
        pytest.skip("Set SEMANTICA_TEST_NEBULA_HOST to run against NebulaGraph 3.8")
    from nebula3.Config import Config
    from nebula3.gclient.net import ConnectionPool

    port = int(os.getenv("SEMANTICA_TEST_NEBULA_PORT", "9669"))
    user = os.getenv("SEMANTICA_TEST_NEBULA_USER", "root")
    password = os.environ["SEMANTICA_TEST_NEBULA_PASSWORD"]
    space = "semantica_test_" + uuid4().hex
    pool = ConnectionPool()
    config = Config()
    config.min_connection_pool_size = 1
    try:
        assert pool.init([(host, port)], config)
        with pool.session_context(user, password) as session:
            result = session.execute(
                f"CREATE SPACE {space} "
                "(partition_num=1, replica_factor=1, vid_type=FIXED_STRING(256))"
            )
            assert result.is_succeeded(), result.error_msg()
            try:
                deadline = monotonic() + 35
                while not (result := session.execute(f"USE {space}")).is_succeeded():
                    assert monotonic() < deadline, result.error_msg()
                    sleep(0.5)
                yield dict(
                    host=host, port=port, user=user, password=password, space=space
                )
            finally:
                result = session.execute(f"DROP SPACE IF EXISTS {space}")
                assert result.is_succeeded(), result.error_msg()
    finally:
        pool.close()


def test_nebula_38_graphstore_lifecycle(nebula_config):
    with GraphStore(backend="nebula", **nebula_config) as store:
        # Use punctuation, backslashes and Unicode to exercise the VID lexer,
        # and JSON round-trip through the actual client and server.
        first = '用户"\\;张'
        assert (
            store.add_nodes(
                [
                    {
                        "id": first,
                        "labels": ["Person", "Member"],
                        "properties": {"nested": {"a": [1, None, True]}},
                    },
                    {"id": "b", "type": "Person", "properties": {"active": False}},
                    {"id": "c", "type": "Company", "properties": {"active": None}},
                    {"id": "d", "type": "Person"},
                ]
            )
            == 4
        )
        assert store.get_node(first)["properties"]["nested"] == {"a": [1, None, True]}
        assert store.get_node("missing") is None
        assert store.get_nodes(labels=["Member"], limit=1)[0]["id"] == first
        assert [
            n["id"] for n in store.get_nodes(properties={"active": None}, limit=1)
        ] == ["c"]
        assert store.update_node(first, {"active": True})["properties"]["id"] == first
        assert store.get_node(first)["properties"]["active"] is True
        assert store.update_node("d", {"new": 4}, merge=False)["properties"] == {
            "new": 4
        }
        assert store.get_node("d")["properties"] == {"new": 4}
        assert store.update_node("missing", {"x": 1}) == {}

        assert (
            store.add_edges([{"source_id": first, "target_id": "b", "type": "KNOWS"}])
            == 1
        )
        parallel = store.create_relationship(first, "b", "KNOWS", {"since": 2023})
        other = store.create_relationship("b", "c", "WORKS_AT")
        last = store.create_relationship("b", "d", "KNOWS")
        assert len({edge["id"] for edge in store.get_relationships()}) == 4
        assert [
            edge["id"] for edge in store.get_relationships("c", direction="in")
        ] == [other["id"]]
        assert store.get_relationships("c", direction="out") == []
        assert len(store.get_relationships(rel_type="KNOWS", limit=2)) == 2
        assert len(store.get_relationships(first, direction="out", limit=1)) == 1
        assert [
            n["id"]
            for n in store.get_neighbors(
                first, rel_type="KNOWS", direction="out", depth=2
            )
        ] == ["b", "d"]
        assert store.shortest_path(first, "c", rel_type="KNOWS") is None
        assert store.shortest_path(first, "c", max_depth=1) is None
        assert store.shortest_path(first, first)["length"] == 0
        path = store.shortest_path("c", first)
        assert path["length"] == 2
        assert [node["id"] for node in path["nodes"]] == ["c", "b", first]
        assert path["relationships"][0]["id"] == other["id"]
        assert store.get_stats() == {
            "node_count": 4,
            "relationship_count": 4,
            "label_counts": {"Person": 3, "Member": 1, "Company": 1},
            "relationship_type_counts": {"KNOWS": 3, "WORKS_AT": 1},
        }
        assert store.analytics.degree_centrality(direction="out")[0]["degree"] == 2
        assert store.query(
            "MATCH (v:semantica_node) WHERE id(v) == $vid RETURN id(v) AS vid",
            {"vid": first},
        ) == [{"vid": first}]
        assert store.query(
            "RETURN $n AS n, $b AS b, $items AS items, $map AS m",
            {"n": 42, "b": True, "items": [1, None], "map": {"s": "字"}},
        ) == [{"n": 42, "b": True, "items": [1, None], "m": {"s": "字"}}]
        with pytest.raises(ValidationError, match="endpoints"):
            store.create_relationship(first, "missing", "KNOWS")
        with pytest.raises(ValidationError, match="byte VID"):
            store.get_node("字" * 100)
        with pytest.raises(ProcessingError, match="detach=False"):
            store.delete_node("b", detach=False)
        assert store.delete_relationship(parallel["id"])
        assert not store.delete_relationship(parallel["id"])
        assert store.delete_node("b")
        assert not store.delete_node("b")
        assert store.get_relationships() == []
        assert last["end_node_id"] == "d"

    # Reopen without schema creation and verify persisted data.
    with GraphStore(
        backend="nebulagraph", **nebula_config, initialize_schema=False
    ) as store:
        assert store.get_node(first)["properties"]["active"] is True
        assert store.delete_node("d", detach=False)
        assert store.get_stats()["node_count"] == 2

        generated = store.create_node(["Person"], {"name": "Generated"})
        assert len(generated["id"]) == 32
        assert store.get_node(generated["id"]) == generated
