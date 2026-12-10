---
title: "Graph database dialects"
description: "Run the same Semantica workflow on Neo4j or NebulaGraph 3.8."
---

## Switch the backend in one place

Install `semantica[graph-neo4j,graph-nebula]`. In your existing Semantica configuration:

```yaml
graph_db:
  dialect: neo4j             # change to nebula to select the other profile
  neo4j:
    uri: bolt://127.0.0.1:7687
    database: neo4j
    user: neo4j
    password_env: NEO4J_PASSWORD
  nebula:
    host: 127.0.0.1
    space: semantica
    user: root
    password_env: NEBULA_PASSWORD
```

Set the environment variable for the **selected** backend. Connection defaults
are local host, Neo4j database `neo4j` and NebulaGraph port 9669 and graph space
`semantica`. The NebulaGraph space must already exist. See [NebulaGraph
setup](/graph_stores/nebula). Your settings file need not contain passwords.
Existing flat `graph_db.backend` settings remain supported. A contradictory
`backend` and `dialect` in the same file is rejected instead of ignored.

```python
from semantica.context import DecisionQuery
from semantica.graph_store import GraphStore

with GraphStore.from_config("semantica.yaml") as graph:
    decisions = DecisionQuery(graph).find_by_category("purchasing", limit=20)
```

Decision recording, entity and precedent links, policy selection by version,
approvals, exceptions, context capture, decision lookup and causal paths use
logical properties instead of assuming the physical graph supports Cypher.
(Plain edge creation still creates parallel edges; a logical link passed to
`graph.operations.link` has a separate idempotent identity.)

**Changing the dialect selects a different database; it does not move data.**
Use `GraphBuilder.load_from_graph_store(graph)` for a bounded logical export.
Validate the export and import separately before switching a populated
environment. Use business IDs in application APIs, not backend-specific IDs
from native result objects.

## Portable graph queries

Use `language="portable"` once in shared application code or set
`graph_db.query_language: portable` to make it the default on that connection.
The same query then runs on both dialects:

```python
graph.query(
    "MATCH (d:Decision)-[r:ABOUT]->(e:Entity {id:$id}) "
    "WHERE d.category=$category RETURN d.decision_id AS decision_id, e.name AS entity "
    "ORDER BY d.timestamp DESC LIMIT 20",
    {"id": "supplier-42", "category": "purchasing"},
    language="portable",
)
```

The read subset supports named node patterns, one typed or untyped edge
(incoming, outgoing, or undirected), label and property equality predicates,
parameter binding, `RETURN` properties or a property map, aliases,
`DISTINCT`, standalone `count(*)`, one `ORDER BY` expression, and `LIMIT`.
Use the structured operations for writes and bounded multi-hop traversal.
Unsupported portable syntax raises an error before dispatch; it is never
silently passed to the other engine. With `language="native"` (the legacy
default), Neo4j takes Cypher and NebulaGraph takes nGQL and returns its SDK shape.

## Performance and behavior boundaries

- Lookups by logical identity use a deterministic NebulaGraph VID on new
  structured writes. Old records remain readable without a rewrite. Scalar
  text filters and top-N sorts on managed fields execute in NebulaGraph rather
  than fetching all rows into Python.
- In a maintenance window, `graph.create_index("Decision", "category")`
  accelerates equality on both engines. On NebulaGraph this adds a native
  projected index, backfills existing records and waits for its rebuild. Restart
  writer processes after changing schema and do not write projected properties
  with raw nGQL. The supported keys are listed in the [NebulaGraph guide](/graph_stores/nebula).
- Ordered, filtered JSON queries without supporting indexes, bounded portable
  traversal, and weak connected components can have different costs from raw
  engine-specific queries. Measure representative volumes and concurrency.
- A sequence of independently committed calls is not a transaction. Combine
  application-defined multi-call write workflows into a single managed
  publication. Logical edge identity is not a general database uniqueness
  constraint.
- Arbitrary Cypher, APOC/GDS, Bolt semantics, native full-text behavior and
  cross-database distributed transactions are not part of the portable API.

## Publish a group of graph writes

The managed publication API can create nodes and links, merge or replace
properties, remove relationships, detach-delete nodes, and combine those
operations in a single write group. Neo4j uses a native transaction. The
NebulaGraph 3.8 adapter stores intent durably, computes the complete next
view without changing the base graph, then publishes it at one
compare-and-swap point. Managed readers either see the old view or the
entire new view. If the writer fails after publication, those readers still
see the new view while recovery writes it back into the indexed graph.

```python
from semantica.graph_store import GraphStore, NewLink, NewNode, NodeChange, NodeRef

with GraphStore.from_config("semantica.yaml") as graph:
    decision = NodeRef("Decision", "decision_id", "D-42")  # existing
    approval = NodeRef("ApprovalChain", "approval_id", "A-42")
    graph.operations.publish_changes(
        batch_id="approve-D-42-request-17",
        nodes=[NewNode(approval, {"approver": "Ada"})],
        links=[NewLink(decision, approval, "APPROVED_BY")],
        node_changes=[NodeChange(decision, {"approval_status": "approved"})],
    )
```

`NodeChange(ref)` removes the node and its incident edges by default. Use
`detach=False` to reject deletion if edges exist, and
`RelationshipChange(relationship_id)` to remove only an edge. A property
dictionary changes attributes; `merge=False` replaces them. A
`NodeChange(NodeRef(...), all_matches=True)` detaches all nodes matched by
that property selector. Use `allow_upsert=True` to merge existing node and
link properties declared in the same group, or keep the default create-only
behavior to reject conflicting existing data. `publish_batch` remains the
create-only shorthand.

Nebula applies the same publication mechanism to managed CRUD,
`add_nodes`, `add_edges`, and combined graph import via `add_graph`. The
built-in decision trace, policy application, policy revision, policy
exceptions, approval chains, and context capture use one write group for
each logical operation. Portable queries, statistics, traversal, and
logical export read a stable managed view. For a custom, pure multi-read
function, use `graph.operations.read_consistently(fn)`; the framework may
repeat it if a writer commits during its execution.

On NebulaGraph, `GraphPublicationPending` provides `exc.batch_id`. It means
the attempt was not confirmed, not that data was rolled back. The batch may
be awaiting publication or already visible and awaiting writeback. Reconcile
the same ID instead of resubmitting a recorder request that would generate
new IDs. Custom callers may resubmit the exact same manifest under the same
batch ID. Neo4j does not maintain Nebula-style recovery receipts.

```sh
semantica --config semantica.yaml store reconcile
semantica --config semantica.yaml --json store reconcile --batch-id approve-D-42-request-17
```

Reconciliation reports `published`, `pending`, `rejected`, or `missing`.
A rejected plan did not publish. A connected store checks pending jobs every
5 seconds by default; the recovered process resumes from persisted state.
Set `graph_db.nebula.publication_retry_interval: 0` on processes that should
not poll. For short-lived processes, schedule the reconciliation command
separately.

### NebulaGraph operating boundaries

- The guarantee is for one managed graph space, not for direct nGQL, DDL,
  writes performed by another client, or external provenance/vector stores.
  Native queries can observe incomplete writeback, and native graph counts
  can include tombstones. Separate direct SQL or nGQL scripts are not
  wrapped in a transaction.
- Retain the publication ledger, write lane and fence tokens. Deletes leave
  a small physical tombstone so a stale process cannot re-create a deleted
  record. Do not compact tombstones, alter indexes or run destructive graph
  maintenance while managed writers are active.
- Upgrade every reader and writer together. Reconcile outstanding legacy
  append-only jobs before the first new write. For `initialize_schema: false`,
  first initialize the ledger, write lane, and result tags with a
  schema-capable Semantica connection.
- Publications serialize writers per space and cap plan/after-image size
  and steps; oversized operations fail before becoming visible. During
  unfinished writeback, queries may use managed filtering rather than
  native index pushdown. Measure workloads with representative concurrency,
  indexed queries and cascade sizes; this is not Neo4j's native ACID model.

## Run the contract tests

On an isolated loopback test host, start Neo4j on port 7687 and NebulaGraph
3.8 on port 9669, with one registered storage host. The test setup assumes a
disposable Neo4j Community database with authentication disabled and a
disposable NebulaGraph account `root`/`nebula` that can create/drop test spaces.
Do not point this fixture at a production database.

```bash
SEMANTICA_DIALECT_LIVE=1 python -m pytest -q tests/graph_store/test_graph_dialects.py
```

Set `SEMANTICA_DIALECT_BENCH=1` as well and pass `-s` to print warm p50/p95
for 60 point reads and 60 indexed top-20 queries with 1,000 nodes per backend.
These timings are diagnostics, not CI assertions or a production SLA.
