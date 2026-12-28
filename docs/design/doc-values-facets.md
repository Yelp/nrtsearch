# FLAT and HIERARCHY Facets on Sorted Set Doc Values

**Status:** Draft

## Problem

The `FLAT` and `HIERARCHY` facet types are stored in a Lucene taxonomy index, a second index that sits next to the main one in each shard's `taxonomy/` directory. Only STANDALONE mode has a taxonomy:

- **PRIMARY:** `startPrimary` never creates a taxonomy writer. Indexing a document with one of these fields fails, because `FacetsConfig.build(null, doc)` rejects a `FacetField` when there is no writer.
- **REPLICA:** has no taxonomy reader, so it can't count these facets.
- **Replication and backup:** NRT replication (`NRTPrimaryNode`/`NRTReplicaNode`) and the remote backend (`NrtDataManager`, `NrtPointState`) only carry the main index. Lucene 10's replicator only has the `nrt` package, which handles one index per node. The commit-based classes that copied a taxonomy along with the main index (`IndexAndTaxonomyRevision` and others) are gone.

All clusters run in primary/replica mode, so these facet types can't be used at all.

## Goals

1. Support `FLAT` and `HIERARCHY` facets in every mode, indexed and counted the same way everywhere.
2. Keep what a facet request means for each type: `paths`, the topN-or-labels rule, and the response fields.
3. Rely on the existing replication and remote backup, with no protocol changes.

## Non-goals

- Removing the taxonomy code (`taxoWriter`, `SearcherTaxonomyManager`, the `SearcherAndTaxonomy` type, the taxonomy stats and snapshot proto fields). Some of these types are used by plugins, so removing them forces a plugin rebuild. That's a separate cleanup.
- Lifting the STANDALONE + REMOTE data location restriction.
- Replicating a taxonomy index. If it's needed later, for example for association facets or for faster counting over high-cardinality values, it should be designed with full replication support from the start.
- Changing the `SORTED_SET_DOC_VALUES` facet type or merging the request handling of the facet types.
- Migrating existing data. No primary/replica index can hold taxonomy facet data, because indexing such documents on a primary already fails.

## Design

Store `FLAT` and `HIERARCHY` values as `SortedSetDocValuesFacetField`s in the main index. Lucene 10 supports hierarchical paths in sorted set doc values facets: `FacetsConfig` indexes every prefix of a hierarchical path, and `DefaultSortedSetDocValuesReaderState` builds a `DimTree` for hierarchical dimensions. The facet values then live in the main index's segments, so NRT replication and remote backup copy them like any other index data.

### Indexing

Each place that adds a `FacetField` for `FLAT` or `HIERARCHY` adds a `SortedSetDocValuesFacetField` instead:

| Field def | Type | Today | New |
|---|---|---|---|
| `TextBaseFieldDef` | HIERARCHY | `FacetField(name, paths)`, or `FacetField(name, value)` when no paths | `SortedSetDocValuesFacetField(name, paths)`, or `(name, value)` |
| `TextBaseFieldDef` | FLAT | `FacetField(name, value)` | `SortedSetDocValuesFacetField(name, value)` |
| `NumberFieldDef` | FLAT, HIERARCHY | `FacetField(name, value.toString())` | `SortedSetDocValuesFacetField(name, value.toString())` |
| `DateTimeFieldDef` | FLAT, HIERARCHY | `FacetField(name, String.valueOf(epochMillis))` | `SortedSetDocValuesFacetField(name, String.valueOf(epochMillis))` |

These don't change:

- **`FieldAndFacetState`** already sets `hierarchical`, `multiValued` and `indexFieldName` (`$_<name>` by default) on the `FacetsConfig` for these types.
- **`AddDocumentHandler`** keeps calling `FacetsConfig.build(shardState.taxoWriter, doc)`. That works with a null writer as long as the document has no taxonomy fields, which is now always the case.
- **Field validation** stays as it is, for example HIERARCHY text fields still can't set `search` or `store`.

### Search

In `DrillSidewaysImpl`, the `FLAT`/`HIERARCHY` branch keeps its request handling:

- `paths` selects the node in the hierarchy whose children are counted.
- When `topN != 0`, the result comes from `getTopChildren(topN, dim, path)`.
- Otherwise each entry in `labels` is looked up with `getSpecificValue(dim, label)`. Giving neither is an error.
- `Facets` objects are cached per index field name, unless the dimension is a drill-sideways dimension.

Only the counting class changes. Both `FastTaxonomyFacetCounts` calls, the drill-sideways collector and the drill-down collector, are replaced with:

```java
new SortedSetDocValuesFacetCounts(
    shardState.getSSDVState(indexState, searcherAndTaxonomyManager, fieldDef), collector)
```

`getSSDVState` caches the reader state per reader and index field name. It already backs `SORTED_SET_DOC_VALUES` facets.

### Fields with no values

`ShardState.getSSDVStateForReader` wraps `DefaultSortedSetDocValuesReaderState`. When a field has no values, the wrapper returns empty doc values and an empty `OrdRange`, so flat dimensions give an empty result. It doesn't do the same for `getDimTree`, which hierarchical dimensions use and which returns null. The wrapper gets the same fallback for `getDimTree`, so a `HIERARCHY` facet on a field with no values gives an empty result, as it does with the taxonomy. A test decides exactly where the fix goes (the wrapper or the caller).

### Eager global ordinals

`ShardState.loadEagerGlobalOrdinals` only preloads the reader state for `SORTED_SET_DOC_VALUES` fields and logs a warning for other types. `FLAT` and `HIERARCHY` now use the same reader state, so they are preloaded too.

### What changes for clients

- **Ties in topN can come back in a different order.** The taxonomy breaks ties by ordinal, which is insertion order. Doc values break them by ordinal too, but there the ordinal follows label order.
- **The cost moves to refresh time.** Counting needs a global ordinal map for each new reader. It's built by the first facet query on that reader, or at refresh when eager global ordinals is enabled for the field.
- **Number and datetime values are stored as strings**, as they are in the taxonomy today.
- **Drill-down is unchanged.** `FacetsConfig` writes the same `dim/path` drill-down terms for sorted set doc values fields as for taxonomy fields, so `DrillDownQuery` and drill sideways work as before.
- **A shared index field name is allowed.** Fields of any of the three types can share a `facetIndexFieldName`. Their values go into the same doc values field.
- **Existing STANDALONE data:** any index that already stores `FLAT` or `HIERARCHY` values in a taxonomy must be reindexed. Old segments add nothing to the counts. The release notes must say so.

### Left as is

STANDALONE still creates and commits an empty taxonomy. `SearcherTaxonomyManager`, `SearcherAndTaxonomy`, the taxonomy reader in `StatsHandler`, and the taxonomy snapshot fields keep working and become dead weight, to be removed in the cleanup.

## Testing

- **Existing tests:** `TextFieldFacetsTest` and `NumberFieldFacetsTest` run in STANDALONE and should keep passing. If one fails, check that only the order of tied labels changed before updating the expected output.
- **Primary/replica:** a new test using `TestServer` in PRIMARY and REPLICA mode, with text, number and datetime fields of both `FLAT` and `HIERARCHY` type:
  - index on the primary, refresh, and search the replica
  - topN counts
  - counts below a hierarchy node using `paths`
  - label lookups, including an unknown label (-1, as with the taxonomy)
  - drill sideways with a drill-down on the dimension
- **Edge cases:**
  - `FLAT` and `HIERARCHY` facets on a field with no values return an empty result
  - a `HIERARCHY` field and a `SORTED_SET_DOC_VALUES` field sharing one `facetIndexFieldName`
- **Eager global ordinals:** extend `EagerGlobalOrdinalsTest` with a `HIERARCHY` field.

## Follow-ups

- Remove the taxonomy code and deprecate the taxonomy proto fields, with a plugin rebuild.
- Lift the STANDALONE + REMOTE data location restriction once nothing depends on a local taxonomy.
- Possibly remove STANDALONE mode.
