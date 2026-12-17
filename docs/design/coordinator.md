# Coordinator: Multi-Shard Search and Index Admin

**Status:** Draft

## Problem

An NrtSearch cluster is one primary and N replicas serving one copy of an index. A corpus or write rate that outgrows one primary must be split across several clusters (shards). Nothing open source does the work this needs:

- routing a search to the right shards and merging their results
- keeping every shard's schema and settings identical
- recording which data each shard holds, consistently for both search and ingestion

## Goals

1. Search across shards: route by a sharding key, scatter-gather or query-then-fetch, merge (sort, dedup, paging).
2. One **layout** per index, the single source of truth for both search routing and ingestion partitions.
3. Index admin across shards (create index, register fields, settings, start), applied declaratively and reconciled.
4. Safe layout changes: dark and live launches between layout versions, and resharding without downtime.
5. Stateless and horizontally scalable, with the same TLS and auth as NrtSearch.
6. A single-shard user can move to many shards without changing client code.

## Non-goals

- Document writes through the coordinator. Primaries pull their partition from the upstream table.
- Running upstream pipelines (Kafka, Flink, Paimon).
- Provisioning clusters. The platform (e.g. Kubernetes) creates them; the coordinator finds them through discovery.
- Cross-region routing.

## Design

```
            admin (ADMIN)                     search
                 │                              │
                 ▼                              ▼
          ┌──────────────── coordinator (stateless) ────────────────┐
          │ reconcile schema/settings        route + merge queries   │
          └──────┬────────────────────────────────┬─────────────────┘
   writes layout │ + desired schema                │ reads layout
                 ▼                                 │
          s3://bucket/layouts/products/v3/ ◄───────┤
                 ▲                                 ▼
   read once at  │                          replicas of chosen shards
   startup       │
      primary_k ─┘  pulls partition k from the table (Paimon, Kafka)
```

The coordinator has two jobs: the **search path** and the **admin path** (control plane). It stays out of the document data path.

### Layout

A layout version is an immutable directory in remote storage:

```yaml
# layouts/products/v3/layout.yaml
sharding: modulo            # or geo
shards:
  - { id: 0, cluster: products-0, partition: 0 }
  - { id: 1, cluster: products-1, partition: 1 }
  - { id: 2, cluster: products-2, partition: 2 }
```

- The coordinator is the only writer. It uses a conditional write, so concurrent admin calls can't overwrite each other.
- Versions never change once written. A change to the shard count writes a new version.
- A primary is configured with `(layout, version, shard id)`, reads the layout once at startup, and pulls that partition. It never switches partitions while running, so a running primary can't duplicate or drop documents.
- One **sharding library** maps a document or query to shards. The coordinator, the ingestion plugin and the upstream writer all use it (the writer as a Flink UDF, for example), so the table's partition column is computed by the same code that routes searches.

### Search path

- **API:** one `search` RPC that takes NrtSearch's own `SearchRequest`, plus an optional sharding key, and returns a `SearchResponse`. Per-shard details (timeouts, diagnostics) go in diagnostics.
- **Routing:** modulo on the id hash, or geo by shard bounds. Requests without a sharding key go to every shard.
- **Execution:**
  - One shard: the response is passed through without being parsed.
  - Several shards: scatter-gather, or query-then-fetch over `searchStream`, where shards first return ranked ids and the coordinator then tells each shard which documents to fetch.
- **Merge:** global sort, dedup on a configured field, paging, and the collectors that can be merged.
- **Partial failure:** a shard that times out is reported in diagnostics. Whether to fail the request or return partial results is configurable.

### Admin path

- Admin RPCs (`createIndex`, `registerFields`, `settings`, `startIndex`) update the **desired state**, `layouts/products/v3/schema.yaml`. The coordinator then applies it to every shard's primary.
- Reconciliation retries until every shard matches, and a status RPC reports which shards still differ. This replaces fanning out one-off calls by hand, where reaching 2 of 3 shards leaves them inconsistent.
- Admin needs `ADMIN` permission and runs on a separate port. Admin failures never affect search routing.

### Layout changes and resharding

Cluster groups are layout versions. Going from v3 to v4:

1. Write v4 and its schema.
2. The platform creates v4's clusters; the coordinator applies the schema.
3. v4's primaries pull their partitions from the table until they've caught up (ingestion lag metric).
4. **Dark launch:** mirror a percentage of searches to v4 and log the comparison with v3. Clients only see v3.
5. **Live launch:** move traffic to v4 in percentages, then make v4 the default and retire v3.

Rebuilding from the table also covers zero-downtime reindexing (e.g. after a schema change that needs a reindex). It's the same steps with the same shard count.

### Discovery and security

- **Discovery:** a `BackendResolver` maps a cluster to channels for its primary (admin) and replicas (search). It ships with static, file and DNS implementations; others come as plugins.
- **Inbound:** TLS, caller authentication and per-index authorization reuse NrtSearch's `SecurityConfig` and `CredentialSource` (see [tls-and-auth.md](tls-and-auth.md)).
- **Outbound:** the coordinator calls shards over mTLS as its own caller, with `SEARCH` grants on replicas and `ADMIN` grants on primaries.

## Alternatives

- **Push indexing through the coordinator.** It adds a second write path that has to rebuild ordering, backpressure and replay, which the table already provides, and it makes the coordinator's availability matter for writes. Teams without a table can push to a single-shard primary directly, or route on the client with the sharding library.
- **Admin as a separate CLI or operator.** Simpler at first, but then the layout's writer and its main reader live in different places. An operator can still call the coordinator's admin API.
- **Layout in NrtSearch global state.** It's per cluster, while the layout spans clusters.
- **Client-side routing only.** It pushes merge logic and launches into every client, in every language.

## Compatibility and rollout

- NrtSearch is unchanged for single-cluster users; the coordinator is optional.
- The ingestion plugin gains layout-based partition config next to its current config. Existing deployments keep working.
- Single-shard users can put the coordinator in front first (passthrough), then add shards.

## Open questions

1. **Geo layouts:** documents near a shard border are written to several shards. Should that overlap radius live in the layout, so search routing uses the same rule?
2. **Consistency across shards:** shards commit independently, so a multi-shard search sees slightly different points in time. Is that acceptable, or do some features need a version check?
3. **Readiness:** what signal from the ingestion plugin marks a new layout version as caught up?
4. **Code location:** a module in this repo (sharing protos and release cycle) or a separate repo?

## PR plan

Phases, each made of small PRs:

| # | Scope |
|---|---|
| 1 | Layout format and sharding library (modulo), with tests |
| 2 | Coordinator server: config, discovery, single-shard passthrough search |
| 3 | Multi-shard scatter-gather and merge |
| 4 | Query-then-fetch over `searchStream` |
| 5 | Admin: desired state, reconciliation, status |
| 6 | Ingestion plugin reads its partition from the layout |
| 7 | Dark and live launches between layout versions |
| 8 | Geo layouts |
| 9 | TLS, authentication and authorization (reusing core) |
