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
- Multiple-call operations are **not** given Neo4j transaction semantics on
  NebulaGraph. A policy or approval workflow can partially write if a later
  statement fails; retry/reconcile deliberately. Logical edge identity is
  distinct from a general database uniqueness constraint.
- Arbitrary Cypher, APOC/GDS, Bolt semantics, native full-text behavior and
  cross-database distributed transactions are not part of the portable API.

## Publish a group of graph writes

An append-only publication groups new nodes and logical links. Neo4j uses
one native transaction; NebulaGraph persists the plan as pending before it
writes anything, replays the same business keys and edge identities, and
marks the plan published only after the writes succeed. It then retains
the publication receipt and manifest digest, not a second copy of the payload. On NebulaGraph the
managed read APIs, including portable queries, traversal and stats,
exclude both pending nodes and pending edges. Existing graph records
without a publication marker behave as before.

```python
from semantica.graph_store import GraphStore, NewLink, NewNode, NodeRef

with GraphStore.from_config("semantica.yaml") as graph:
    decision = NodeRef("Decision", "decision_id", "D-42")  # existing
    approval = NodeRef("ApprovalChain", "approval_id", "A-42")
    graph.operations.publish_batch(
        batch_id="approve-D-42-request-17",
        nodes=[NewNode(approval, {"approver": "Ada"})],
        links=[NewLink(decision, approval, "APPROVED_BY")],
    )
```

`DecisionRecorder` uses publication for decision + entity links,
approval chains, exceptions, cross-system context, and grouped entity and
precedent links. This does not include external provenance calls or
updates to existing decisions, such as the policy application path that
also changes `applied_at`. The batch API creates new graph facts or reuses
compatible existing ones; it does not overwrite conflicting properties.
A direct update or delete of an existing node is a separate operation.

On NebulaGraph, a `GraphPublicationPending` exception includes
`exc.batch_id`. It means publication was not confirmed, not that the
graph write was rolled back. Keep the ID and reconcile that batch instead
of calling a recorder method again and generating new event IDs. For
custom batches, a caller may resubmit the exact same manifest under the
same ID; a different manifest with that ID is rejected on NebulaGraph.
The Neo4j path relies on the transaction and the logical keys in the
manifest; it does not store NebulaGraph-style recovery IDs.

By default a connected NebulaGraph store checks for due batches every
5 seconds; failed attempts become due again after 30 seconds. The journal
survives process exit and a new store can resume it. In a short-lived
deployment, schedule this command separately. To make one process the
only poller, set `graph_db.nebula.publication_retry_interval: 0` on other
processes.

```sh
semantica --config semantica.yaml store reconcile
semantica --config semantica.yaml --json store reconcile --batch-id approve-D-42-request-17
```

A forced retry can return `published`, `pending` or `missing` (the database
has no durable record of that ID). If a batch stays pending, check whether
its referenced nodes still exist and whether another writer has claimed
the same business key with conflicting properties. Don’t run destructive
maintenance concurrently with publications. This is a managed API
visibility guarantee, not database-level rollback, snapshot isolation,
or a visibility restriction for direct native queries. Raw nGQL can see
staged data. Upgrade every reader and writer in a space before using
publications, and retain the journal tag and its records. If
`initialize_schema: false`, first provision the journal with a
schema-capable Semantica connection; managed publication fails if the tag
is unavailable.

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
