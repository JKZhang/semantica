---
title: "NebulaGraph 3.8"
description: "Store Semantica property graphs in a NebulaGraph 3.8 graph space."
---

## Install and connect

Install the optional Python driver:

```bash
pip install "semantica[graph-nebula]"
```

Set up a dedicated space on an existing NebulaGraph 3.8 cluster. In Nebula
Console, as a user authorized to create spaces, run:

```sql
CREATE SPACE IF NOT EXISTS semantica
  (partition_num=1, replica_factor=1, vid_type=FIXED_STRING(256));
```

The above partition and replica counts are for local testing; choose values
appropriate for production. Wait for the space to become visible to graphd.
The adapter accepts `FIXED_STRING` spaces with a VID capacity of at least 32
bytes. Do not point the adapter at a shared space: detach deletes remove all
edges of a managed vertex, including any added through native nGQL.

Set `GRAPH_STORE_NEBULA_PASSWORD` in your environment, then:

```python
from semantica.graph_store import GraphStore

with GraphStore(backend="nebula", host="127.0.0.1", space="semantica") as store:
    alice = store.create_node(["Person"], {"id": "alice", "name": "Alice"})
    bob = store.create_node(["Person"], {"id": "bob", "name": "Bob"})
    store.create_relationship(alice["id"], bob["id"], "KNOWS", {"since": 2024})
    neighbors = store.get_neighbors(alice["id"], rel_type="KNOWS", direction="out")
    records = store.query(
        "MATCH (v:semantica_node) WHERE id(v) == $vid RETURN id(v) AS id",
        {"vid": alice["id"]},
    )
```

Environment variables: `GRAPH_STORE_NEBULA_HOST` (default `localhost`),
`GRAPH_STORE_NEBULA_PORT` (`9669`), `GRAPH_STORE_NEBULA_USER` (`root`),
`GRAPH_STORE_NEBULA_PASSWORD` (required), `GRAPH_STORE_NEBULA_SPACE`
(`semantica`), and `GRAPH_STORE_NEBULA_INITIALIZE_SCHEMA` (`true`).
You can also pass explicit connection settings to `GraphStore`.
For a restricted runtime account, provision the schema below with an authorized
user, wait for propagation, and connect with `initialize_schema=False` (no DDL).

## What the adapter stores

```sql
CREATE TAG IF NOT EXISTS semantica_node (labels_json string NOT NULL, props_json string NOT NULL);
CREATE EDGE IF NOT EXISTS semantica_edge (kind string NOT NULL, props_json string NOT NULL);
```

- `properties["id"]` becomes the string vertex ID. If omitted, the adapter
  generates one. Creating another node with the same ID replaces that node's
  labels and properties. Edge IDs are opaque; use the ID returned by create/list
  to delete a particular edge, including one of several parallel edges.
- Labels and JSON-compatible properties are stored without creating tags or edge
  types per application label. The edge's logical relationship type is in
  `semantica_edge.kind`. Native `query()` / `execute_query()` take nGQL (not
  arbitrary Cypher) and return primitive Nebula SDK records.
- The unified API supports node CRUD, batched node inserts, relationship CRUD,
  directional neighbor lookup, bounded shortest paths, degree centrality,
  bounded weak components and graph statistics. Use the [portable graph
  dialect](/graph_stores/dialects) to reuse application code or a supported
  Cypher-like read query across both backends.
- The portable adapter can create equality indexes for these text properties:
  `id`, `decision_id`, `entity_id`, `category`, `policy_id`, `version`,
  `system_name`, `timestamp`, `updated_at` and `created_at`. The projection is
  shared across logical labels; results are still filtered by label and actual
  property value. For range or full-text indexes, use a native typed schema.
- Build projected indexes only during a maintenance window, with a DDL-capable
  account. The index build rewrites the managed tag values during the backfill
  and uses `max_backfill` (default 100,000) and `build_timeout` (default connection
  timeout) as guardrails. Pause all writers and reconnect them afterwards so
  they discover and maintain the new fields.
- Managed graph write groups have all-or-nothing visibility, including
  updates, deletes and imports. See [graph write publications](/graph_stores/dialects#publish-a-group-of-graph-writes)
  for recovery, upgrade and native-query boundaries. nGQL itself does not
  provide the framework's cross-statement visibility guarantee.

## Run the integration test

Point the test at a **test** cluster with an account that can create and drop a
temporary space. Never use production credentials.

```bash
pip install -e ".[graph-nebula]" pytest
export SEMANTICA_TEST_NEBULA_HOST=127.0.0.1
# Supply SEMANTICA_TEST_NEBULA_PASSWORD securely.
python -m pytest -q tests/graph_store/test_nebula_store.py
```

The test uses port 9669 and user `root` unless
`SEMANTICA_TEST_NEBULA_PORT` or `SEMANTICA_TEST_NEBULA_USER` is set.
