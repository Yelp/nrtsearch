# OBJECT_V2 and NESTED field types

Status: design approved, not yet implemented. Date: 2026-12-22.

## Goal

Replace the `OBJECT` field type with two types modelled on Elasticsearch/OpenSearch:

- `OBJECT_V2`: a JSON object whose mapped child fields are flattened into the containing document.
- `NESTED`: an array of JSON objects, each indexed as its own Lucene document in the parent's
  block, with any depth of nesting.

Both share one value parser and one internal format for stored fields and doc values. `OBJECT`
(including `nestedDoc=true`) stays as it is, apart from the fixes noted below.

## Why: deficiencies of OBJECT

Findings from reading `ObjectFieldDef`, `AddDocumentHandler`, `IndexState`, `QueryNodeMapper`,
`SearchRequestProcessor`, `SegmentDocLookup` and `DeleteDocumentsHandler`.

### Bugs and correctness

1. **Nesting works one level only.** `parseFieldWithChildrenObject` recurses into OBJECT children
   without checking `nestedDoc`, so a nested object below another object is silently flattened
   into the enclosing document. `IndexState.getFieldBaseNestedPath` still reports it as a nested
   path, so queries on it match nothing. `NestedQuery` always uses `_root` as the parent, and
   `_parent_offset` holds a single jump to the root.
2. **Values lose type and precision.** Values are parsed with Gson into a `Map` and turned back into
   strings with `String.valueOf`, so every number becomes a double. LONG children above 2^53 are
   corrupted, and values of 1e7 or more are written in scientific notation. Stored values and doc
   values are protobuf `Struct`, which only has doubles, so retrieval loses precision too.
3. **Values are parsed twice**, by Gson and by `JsonFormat`.
4. **Errors are weak or missing.** A scalar given to an object child fails with only
   `"Invalid data"`. Unmapped keys are dropped silently. `multiValued` isn't enforced on the
   object itself.
5. **Deletes can leave orphaned children.** Child documents only carry the id field when written
   through the update path. A delete on an index without an id field, or by any term other than
   the id, or by query, removes the root and leaves its children. They join to the deleted root,
   which is filtered out, until a merge drops the root. After that they join to the next root
   document.

### Compared with Elasticsearch `nested`

6. A nested object's own JSON can't be stored or returned. Inner hits can only return individual
   child fields that have doc values.
7. There's no `include_in_parent` or `include_in_root`.
8. There are no limits on nested objects per document or on nesting depth.
9. There's no nested sort (`mode`, `filter`), and no nested or reverse-nested aggregations.
10. `NestedQuery` has no attached inner hits.

### Compared with Elasticsearch `object`

11. Handling of unmapped keys can't be configured. There's no `strict` mode.
12. Retrieval is all-or-nothing, with no partial retrieval like `_source` includes and excludes.
13. Dotted keys aren't supported.

## Decisions

| Decision | Choice |
|---|---|
| Type split | Separate `OBJECT_V2` and `NESTED` types, like Elasticsearch. |
| Relationship to existing nested APIs | Extend `NestedQuery`, `queryNestedPath`, `InnerHit`, `ChildFilter`, `_CHILDREN.` and `_PARENT.` to multi-level scopes. `OBJECT nestedDoc=true` keeps working as the one-level case. |
| Input format | JSON strings in `AddDocumentRequest.MultiValuedField.value`, as today. Parsed with a Jackson streaming parser. |
| Stored field format | The original JSON bytes as received, returned unchanged, minus any `NESTED` content kept at child level. |
| Doc values format | Typed protobuf wire encoding (below), read lazily through a `java.util.Map` view. |
| Multi-level NESTED | In scope for the first version. |
| Where `NESTED` content is kept | A per-field location for stored values and for doc values: `PARENT` (default), `CHILD` or `BOTH`. Fixed when the field is created. |
| Retrieval | Each level returns only the data it holds. Content kept at `CHILD` is never reassembled into the parent's value. Clients get it through inner hits, which gain a nested identity. |
| `include_in_parent` / `include_in_root` | In the first version. Copies the searchable index and the doc values (Elasticsearch semantics). |
| Unmapped keys | `unmappedKeys: IGNORE` (default) or `STRICT`. No dynamic mapping. |
| Deferred | Nested sort, nested and reverse-nested aggregations, inner hits attached to `NestedQuery`, partial retrieval, dotted-key expansion. None of them changes the index structure. |

## Internal format

Each place an object is kept uses one format, whichever type wrote it.

| Where it's kept | Format | Used by |
|---|---|---|
| Stored field (`store`), at the root or in a nested document | Original JSON, with `CHILD`-only content cut out | Values returned with root hits and inner hits |
| Binary doc values (`storeDocValues`), at the root or in a nested document | Typed wire encoding, with `CHILD`-only content cut out | Scoring scripts at that level |

Cutting content out of the stored JSON is a byte copy around the removed key and value, with
nothing re-encoded. No placeholder is left behind: the key is simply absent from that level.

Both stored and doc-values bytes start with a one-byte format version, so the format can change
later (for example a key-offset index for wide objects, or a Smile variant) without rewriting the
index.

### Typed wire encoding

Protobuf wire format for the messages below. These are defined in a server-internal proto, not
exposed to clients.

```protobuf
message TypedValue {
  oneof kind {
    NullMarker null_value = 1;
    bool bool_value = 2;
    int64 long_value = 3;
    double double_value = 4;
    string string_value = 5;
    TypedList list_value = 6;
    TypedMap map_value = 7;
  }
}
message TypedList { repeated TypedValue values = 1; }
message TypedMap { map<string, TypedValue> fields = 1; }
```

JSON integers that fit in an int64 are `long_value`. Other numbers are `double_value`. Keys keep
their input order.

The generated Java classes are not used on the read path. A hand-written lazy reader skips
values it doesn't need by their length prefix.

### Script access

`ObjectV2DocValues` is a `LoadedDocValues<Map<String, Object>>`. Its value is an unmodifiable lazy
view:

- Values are `Long`, `Double`, `String`, `Boolean`, `null`, or nested lazy `Map` and `List` views.
  These are JDK types only, so they cross plugin classloaders, whose parent-first delegation also
  shares the server's protobuf classes.
- `get(key)` scans the entries and skips values by their length prefix. A view builds a
  key-to-offset index after its first full pass, so wide objects queried for many keys don't
  rescan.
- `asStruct()` materializes a `com.google.protobuf.Struct` for code written against protobuf types.
  Numbers become doubles there.
- The bytes are copied for each document, because Lucene reuses its doc-values buffer between
  documents.
- In a child-scope context (script scoring inside `nested(a)`, inner hits at `a`, or
  `queryNestedPath=a`), `doc['a']` is the current element. When the doc values location is `CHILD`
  or `BOTH`, it's read from the child document. When it's `PARENT`, it's derived from the doc
  values of the level that holds the element (see "Content location"), read once per holding
  document and cached across its children. The reader skips to the element by `_nested_offset`.

## Evidence: encoding benchmark

Synthetic data: 20,000 objects per shape, Lucene 10.4 indexes, JDK 21, single-threaded, median of 7
rounds. The prototype was a scratch project. It will be ported into the repo as an on-demand
benchmark.

Shapes: tiny (4 fields, 69 B of JSON), string-heavy (629 B), number-heavy (28 numbers, 640 B),
nested array (5–30 children, about 3.3 KB).

### Size (bytes per document)

| Shape | JSON stored (BEST_SPEED) | Typed stored (BEST_SPEED) | JSON doc values | Typed doc values |
|---|--:|--:|--:|--:|
| string-heavy | 316 | 358 | 631 | 676 |
| number-heavy | 360 | 261 | 642 | 589 |
| nested array | 1484 | 1403 | 3289 | 3505 |

Binary doc values are not compressed, so their size equals the raw encoded size.

### Response path: stored bytes to serialized response (ns per object)

| Shape | JSON | Typed, parsed | Struct (current) |
|---|--:|--:|--:|
| string-heavy | 101 | 2,706 | 2,697 |
| nested array | 900 | 27,674 | 28,160 |

### Scoring from doc values (ns per document, all documents in doc order)

| Shape | Operation | Lazy `Map` view | JSON parsed into a `Map` (Jackson) | Struct (current) |
|---|---|--:|--:|--:|
| string-heavy | `get` one late key | 238–304 | 868 | 1,650 |
| number-heavy | `get` one late key | ~310 | 2,041 | 2,367 |
| nested array | `get` the key after the array | 184–642 | 9,156 | 18,195 |
| nested array | sum `price` over 5–30 children | ~1,600 | 9,178 | 19,132 |
| nested array | walk every key and value | 11,181 | 12,730 | 18,197 |

Ingest (input JSON to stored bytes) for the nested shape costs 4.7 µs for JSON, which is the
validating parse OBJECT_V2 does anyway. The current `Struct` path costs 58.7 µs.

## NESTED structure

### Document block layout

Child documents are written depth-first: each document comes after its own descendants, and the
root comes last. For `{a:[{b:[x,y]},{b:[z]}]}` the block is
`a.b(x), a.b(y), a(0), a.b(z), a(1), root`. The whole block goes through one
`addDocuments` or `updateDocuments` call.

Every nested document gets:

- `_nested_path`: the full path, such as `a.b`.
- The root's id field, always, so a delete by id reaches the whole block.
- `_nested_offset`: the element's index in its parent array.
- Its own child fields.
- Its own element as a stored field and as doc values, when the field's locations say so (see
  "Content location").

New documents don't need `_parent_offset`. Old `OBJECT nestedDoc=true` documents keep it.

### Finding parents and roots

Each nested path has a cached `BitSetProducer` over `_nested_path`. The immediate parent of
document `d` is the next set bit at or after `d + 1` in its parent path's bitset. The root is the
next set bit in the `_root` bitset. The direct children of `d` at path `p` are the documents
matching `p` between the previous set bit in the bitset of `d`'s level or any of its ancestors and
`d`. This also works on old segments, where the parent is always the root.

### Query scope

`QueryContext` carries the current nested scope, starting at `_root`, or at `queryNestedPath` if
that is set.

- `NestedQuery(path)`: `path` is a full path and must be below the current scope. It becomes a
  `ToParentBlockJoinQuery` whose parent filter is the current scope's bitset. The inner query is
  mapped with `path` as its scope. So `nested(a.b)` at the top level joins straight to the root,
  and inside `nested(a)` it joins to `a`.
- `queryNestedPath` and `InnerHit.query_nested_path` accept any NESTED path. Inner hits use the
  hit's level as the parent filter of `ParentChildrenBlockJoinQuery`.
- `_PARENT.` resolves to the immediate parent. `_CHILDREN.<field>` aggregates values from the
  current document's descendants at the field's nested path. `ChildFilter` accepts any NESTED
  path.
- A path that isn't below the current scope is rejected with an error naming both paths.

### Content location

Each `NESTED` field has a location for its stored values (`storeLocation`) and for its doc values
(`docValuesLocation`). Each applies only when `store` or `storeDocValues` is set.

| Location | Parent's value | Each child document |
|---|---|---|
| `PARENT` (default) | Includes the field's array | Nothing for this field |
| `CHILD` | The field's key is cut out | Holds its own element |
| `BOTH` | Includes the field's array | Holds its own element |

An element held in a child document excludes any of its own `NESTED` content whose location is
`CHILD`. So with `CHILD` at every level, each piece of nested content is kept exactly once.

The holder of an element at path `p` is its own document when `p`'s location is `CHILD` or `BOTH`.
When it's `PARENT`, the holder is whatever holds `p`'s parent, which is the root for a top-level
field.

Retrieval at any level returns only what that level holds, with nothing reassembled:

- A root hit retrieving field `a` returns the root's value. With `CHILD`, a top-level `NESTED`
  field has no value at the root.
- An inner hit retrieving `a` at path `a` returns the element:
  - straight from the child document's stored value when it holds one;
  - otherwise cut out of the holder's stored JSON. A Jackson streaming parse follows the
    `_nested_offset` chain to the element's byte range, which is copied unchanged;
  - otherwise converted from the holder's doc values. The reader skips to the element by its
    length prefixes and converts only that fragment.
- Locations can only be set when the field is created.

### Inner hits for child content

Inner hits are how clients get content kept at `CHILD`:

- `InnerHit.top_hits` may be up to `nestedObjectsLimit`, so all children can be returned.
- `_nested_offset` can be used in `InnerHit.query_sort`, so children come back in array order.
- Each inner hit carries a `NestedIdentity`: its path, its `_nested_offset`, and its parent's
  identity, and so on up to the root (for example `a.b[2]` under `a[0]`). The server builds it from
  the bitsets and `_nested_offset`.
- With more than one level at `CHILD`, a client can ask for `query_nested_path=a.b` from the root
  and use the identity chain to place each `a.b` element under its `a`. Inner hits nested inside
  other inner hits are deferred.

### `include_in_parent` and `include_in_root`

- `includeInParent` copies the searchable index (terms and points) and the doc values (including
  facet doc values) of the NESTED field's children into the parent document. `includeInRoot`
  copies them into the root. Stored values are not copied.
- Every copied child field that has doc values must be `multiValued`. A mapping that breaks this
  is rejected.
- A field is copied at most once into any document, for example when `includeInParent` and an
  ancestor's `includeInRoot` overlap, or when the parent is the root.
- The copied field keeps its full name. `doc['a.b.x']` at the root returns the flattened values,
  and inside `nested(a.b)` it returns the child's own values. A plain query on `a.b.x` at the root
  matches the flattened copy, with no link between values from the same child, as with a plain
  object.
- Both options can only be set when the field is created.

### Limits

Index settings `nestedObjectsLimit` (nested documents per root, default 10,000) and
`nestedDepthLimit` (default 20). A document over either limit is rejected with the field path and
count.

### Deletes

On an index with any nested field (`NESTED` or `OBJECT nestedDoc=true`), a delete by term or by
query is rewritten as matching root documents plus their descendants:

```
BooleanQuery(
  SHOULD: FILTER(q) AND FILTER(_nested_path:_root),
  SHOULD: ToChildBlockJoinQuery(q AND _nested_path:_root, rootBitSet))
```

This fixes the orphan bug for both the old and the new nested types.

## OBJECT_V2 behaviour

| Topic | Behaviour |
|---|---|
| Child values | Jackson passes the exact token text to child `FieldDef`s through the existing `parseDocumentField(List<String>)` path. Precision is exact, and existing coercion (such as `"5"` for INT) is unchanged. |
| Nested children | An `OBJECT_V2` may contain `NESTED` children. Its own mapped children are flattened into the enclosing document. |
| JSON `null` | Treated as missing for indexing, but kept in stored and doc-values bytes. |
| `multiValued=false` | Arrays or more than one value are rejected. `NESTED` accepts a single object or an array. |
| `unmappedKeys` | `IGNORE`: kept in stored and doc-values bytes, not indexed. `STRICT`: the document is rejected with the full path. |
| Dotted keys | Not expanded. They count as unmapped keys. |
| No child fields | Store-only object, like Elasticsearch's `enabled:false`. |
| Errors | Name the full path, for example `obj.address.zip: expected INT, got "abc"`. |

## API changes

`luceneserver.proto`:

- `FieldType`: add `OBJECT_V2`, `NESTED`.
- `Field`: add `UnmappedKeys unmappedKeys` (`IGNORE`, `STRICT`), `bool includeInParent`,
  `bool includeInRoot`, and `ContentLocation storeLocation` and `ContentLocation docValuesLocation`
  (`PARENT`, `CHILD`, `BOTH`).
- Index settings: add `nestedObjectsLimit` and `nestedDepthLimit`.

`search.proto`:

- `SearchResponse.Hit.FieldValue`: add `string jsonValue`, set from the stored bytes after the
  version byte with `setJsonValueBytes`, so nothing is decoded.
- `SearchResponse.Hit`: add an optional `NestedIdentity nestedIdentity` (`string path`,
  `int32 offset`, `NestedIdentity parent`), set on inner hits.
- `InnerHit.top_hits` may be up to `nestedObjectsLimit`, and `query_sort` accepts `_nested_offset`.
- `NestedQuery`, `InnerHit`, `ChildFilter` and `queryNestedPath` otherwise keep their message
  shapes. Their meaning is generalized as described above.

When an object field has only doc values, retrieval converts the typed bytes to JSON. That's
correct but slower than reading a stored field.

## Components

| Unit | Responsibility |
|---|---|
| `ObjectValueParser` | Single Jackson streaming pass per value. Produces child values, and the stored and doc-values bytes for each level with `CHILD`-only content cut out. Enforces `unmappedKeys`, `multiValued`, limits and path-qualified errors. |
| `ObjectWireMap` / `ObjectWireList` | Lazy read-only views over the typed bytes, plus `asStruct()` and conversion to JSON. |
| `ObjectV2DocValues` | `LoadedDocValues<Map<String,Object>>`. Copies each document's bytes and exposes the view. |
| `AbstractObjectV2FieldDef` | Shared base: child field registration, stored JSON, doc values. |
| `ObjectV2FieldDef` | Flattens mapped children into the enclosing document. |
| `NestedFieldDef` | Builds child documents in block order, and handles `include_in_*`, content locations and the nested meta fields. |
| Element extraction | Finds an element in its holder's stored JSON or doc values by following the `_nested_offset` chain. Used by inner hits and child-scope `doc['a']`. |
| `NestedIdentity` builder | Builds the path and offset chain for inner-hit results from the bitsets and `_nested_offset`. |
| `NestedScope` | Interface for anything that defines a nested level: `NestedFieldDef`, and `ObjectFieldDef` when `nestedDoc=true`. Replaces the `isNestedDoc()` checks in `IndexState`, `FieldAndFacetState`, `SearchRequestProcessor` and `SegmentDocLookup`. |
| Nested scope in `QueryContext` | Current nested path. Used by `NestedQuery`, inner hits, `_PARENT.`, `_CHILDREN.` and `ChildFilter`. |
| Delete rewrite | In `DeleteDocumentsHandler` and `DeleteByQueryHandler`, for indexes with nested fields. |
| `DocumentsContext` | Holds child documents as an ordered, depth-first list instead of a map keyed by field. |

## Compatibility

- `OBJECT` is unchanged, except that its `nestedDoc=true` mode gets the delete fix and the scope
  rules, which match its one-level behaviour.
- An index can mix `OBJECT`, `OBJECT_V2` and `NESTED`.
- Segments that rely on `_parent_offset` resolve parents through the bitsets with the same result.

## Testing

- `ObjectValueParser`: exact precision for large longs and epoch millis, `STRICT` errors with
  paths, `multiValued`, limits, nulls, and the bytes for each level with `CHILD` content cut out.
- `ObjectWireMap`: comparison against Jackson and `Struct` on generated data, lazy `get` and
  iteration, the key index for wide objects, and `asStruct()`.
- Server tests (`ServerTestCase` style):
  - multi-level `NestedQuery` at each scope, and scope errors;
  - `queryNestedPath` and inner hits at each level;
  - retrieval at the root and in inner hits for each location (`PARENT`, `CHILD`, `BOTH`), with
    mixed locations across levels, including that `CHILD` content is absent from parent values;
  - `NestedIdentity` chains, `top_hits` up to the limit, and sorting by `_nested_offset`;
  - child-scope `doc['a']` from child doc values and derived from the holder's doc values;
  - `include_in_*` queries and doc values at each level, and rejected mappings;
  - `_PARENT.`, `_CHILDREN.` and `ChildFilter` across levels;
  - updates that replace whole blocks.
- Orphan regression: for both `OBJECT nestedDoc=true` and `NESTED`, delete by a non-id term and by
  query, force merge, then check that no child documents remain or join to another root.
- Encoding benchmark ported into the repo as an on-demand test, excluded from default runs like
  `TlsBenchmark`.

## Out of scope for this version

Nested sort, nested and reverse-nested aggregations, inner hits attached to `NestedQuery`,
inner hits nested inside other inner hits, reassembling `CHILD` content into parent values,
partial retrieval of object sub-paths, dotted-key expansion, dynamic mapping, and a flattened or
flat-object type. None of these needs a change to the index structure.
