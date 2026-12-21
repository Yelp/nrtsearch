# REMOTE Page Cache Action: Leave Index Files in S3

**Status:** Draft

## Problem

A replica that copies its index from S3 downloads every file, then holds it on local disk and usually in the page cache. Some files are large and rarely read. The clearest case is the full precision `.vec` data of a quantized vector field: searches traverse the graph and score against the quantized `.veq` data, and read `.vec` only to rescore a few hundred candidates. On a large vector index `.vec` can be most of the disk use.

The `s3_vectors` branch adds lazy remote files for isolated replicas: a chosen file stays in S3, a small stub stands in for it locally, and reads go through a node wide block cache using S3 range requests. It selects files with a node wide extension list (`lazyRemoteData.extensions: [vec]`). That list cannot tell a quantized field's `.vec` from a plain HNSW field's `.vec`, which is read on every graph step and would make every query S3 bound. It also cannot differ by index.

The page cache policy (`pageCache.rules`, PR #1079) already maps index files to actions with globs and per-index rules, first match wins. This design adds a `REMOTE` action to it, and uses the lazy remote machinery from `s3_vectors` to carry it out.

## Goals

1. A `REMOTE` page cache action that leaves matching index files in the remote backend instead of downloading them.
2. File selection by the existing rule globs, per index, so the quantized format's `.vec` can be remote while other `.vec` files stay local.
3. Only used where every file is already in S3 under its unique name: isolated replicas, and replicas with `s3ReplicaRefreshDownload`. Everywhere else the action is inert.
4. Changing the rules between restarts is safe: no manual restore is needed.

## Non-goals

- Remote files on primaries, or on replicas that copy from the primary over gRPC.
- Remote compound sub-files, or remote files uploaded compressed.
- The S3 Vectors gateway and `vector_bench` tooling from `s3_vectors`. They can follow separately.
- Prefetching, block size tuning and S3 retention changes (see open questions).

## Design

### Configuration

```yaml
isolatedReplicaConfig:
  enabled: true
pageCache:
  rules:
    - files: ["*QuantizedVectorsFormat_*.vec"]
      action: REMOTE
    - files: ["*"]
      action: PRELOAD
  indices:
    small_index:
      rules:
        - files: ["*"]
          action: PRELOAD
remoteFileCache:
  type: MEMORY        # MEMORY | OFF_HEAP | DISK
  dir: ""             # DISK only; default <indexDir>/remote_file_cache, emptied on start
  sizeMB: 512
  blockSizeKB: 64     # 4 to 65536
```

- `PageCachePolicyConfig.Action` gets `REMOTE`. Parsing, glob matching and index/global rule order are unchanged.
- `remoteFileCache` holds only the block cache settings, which belong to the node, not to a rule. It replaces `lazyRemoteData` from the branch, without its `enabled` and `extensions` keys. The rules decide whether anything is remote. The cache is created on first use, so the section has no effect on a node with no remote files.
- A REMOTE glob that can only match compound sub-files is a parse time warning, like the existing `onlyMatchesCompoundDataFiles` check. Policies built from the deprecated `preload.*` settings never contain REMOTE.

REMOTE changes what is on disk, unlike the other actions, which only advise the page cache. The docs for the action say so, and the startup reconcile below makes changing it safe.

### Effective action

A rule's action is what the user asked for. Whether a file is actually remote is decided per file, from the rule and the node:

```
remote(file) = nodeEligible
               && policy.indexFileAction(file) == REMOTE
               && !metadata(file).isCompressed()
               && backend.supportsRangeRead()
```

- `nodeEligible` is `isolatedReplicaConfig.enabled || s3ReplicaRefreshDownload`, on a replica.
- Compound sub-files are never remote: rules match the sub-file names, but the unit that is stored is the `.cfs` file, and the `.cfs` name itself is never matched.
- `RemoteBackend.supportsRangeRead()` is new, false by default and true for `S3Backend`, next to the branch's `readIndexFileRange`.

When `remote(file)` is false for a file whose rule says REMOTE, the file is treated as `DEFAULT`: downloaded and left to the OS page cache. It does not fall through to later rules. A user who wrote REMOTE for a file did not want it hot. A node with REMOTE rules that is not eligible logs one warning per index at start. A compressed file logs once per index.

### Both eligible modes share one copy path

Isolated replicas use `RemoteCopyJobManager`. `s3ReplicaRefreshDownload` replicas use `NrtPushRemoteCopyJobManager`. Both create `RemoteCopyJob`s, and both restore through `NrtDataManager.restoreIfNeeded`. The branch's hooks in those two places cover both modes, with no gRPC copy changes.

### Wiring

| Component | Change from `s3_vectors` |
|---|---|
| `LazyRemoteDirectory` | Takes the index's `IndexPageCachePolicy` and the eligibility flag in place of `LazyRemoteDataConfig`. `isLazyFile(name)` becomes the `remote(file)` check above, minus the per-file metadata checks, which callers do. |
| `ShardState.startReplica` | Wraps the directory in `LazyRemoteDirectory` when the node is eligible and the index policy `hasAction(REMOTE)`. Still decides on `NRTCachingDirectory` from the real directory type. |
| `NrtDataManager.restoreIfNeeded` | Takes a predicate for remote files in place of `LazyRemoteDataConfig`. Writes stubs for those and downloads the rest, as in the branch. |
| `RemoteCopyJob.writeLazyStub` | Unchanged: asks the directory, skips compressed files. |
| `PageCachePolicyApplier`, `CompoundFilePreloader` | Skip files the directory reports as remote. There is no local file to advise, and `fadvise` on the logical path would fail. |
| `IndexPreloadConfig.preloadPredicate` | No change. REMOTE files never match PRELOAD, and `LazyRemoteDirectory.openInput` does not return an mmapped input for them anyway. |
| `GlobalState` | Holds the shared `RemoteBlockCache`, created from `remoteFileCache` on first use. |

The directory, stub, input and block cache classes come over from the branch as they are, with the fixes listed under known issues. They keep their `Lazy*` names.

### Startup reconcile

The stubs on disk reflect the rules the node ran with last. Before Lucene opens the directory, `ShardState.startReplica` (after `restoreIfNeeded`) reconciles them with the current rules:

- **Stub, but not remote now.** This happens when a rule changed, the node is no longer eligible, or the backend no longer supports range reads. The file is downloaded with `NrtDataManager.downloadIndexFile`, using the metadata in the stub, to a temp file. The temp file is checked against the stub's length and checksum, renamed over the logical name, and then the stub is deleted. A failure fails the index start, the same as a failed restore.
- **Real file, now remote.** It stays local. The next segment that replaces it is copied as a stub. The node never deletes data it can serve.

The reconcile scans for `*.lazy` files whether or not the node is eligible, because an ineligible node is the case most likely to have stale stubs. Primary start runs the same scan, so a data directory reused across roles never hands Lucene a stub it cannot read.

### Metrics

- The branch's block cache collector, renamed from `nrt_lazy_remote_cache_*` to `nrt_remote_file_cache_*`.
- New gauges `nrt_remote_index_files{index}` and `nrt_remote_index_file_bytes{index}`: the count and logical size of the remote files in the current index version. These show whether the rules matched what was intended.
- New counter `nrt_remote_file_fallback_total{index, reason}`, where reason is `ineligible`, `compressed` or `no_range_read`. It counts files with a REMOTE rule that were downloaded instead.

## Failure modes

| Failure | Effect | Handling |
|---|---|---|
| S3 slow or throttling | Latency rises on cache misses | S3 client retries with backoff; load time and errors are metered. |
| S3 range read fails | The query fails | No local fallback; counted in `load_errors`. |
| S3 object deleted by cleanup | Queries reading that segment fail | Cleanup retention must exceed the longest a replica can serve a version (open question). |
| Reconcile download fails | Index start fails | Same as a failed restore; the stub is left in place, so a retry is safe. |
| Copy job cancelled | Pending stub temp files remain | Deleted with the job's other temp files. |

## Known issues to fix in the port

From the `s3_vectors` review. The gateway-only issues are out of scope.

1. `GlobalState.getLazyRemoteBlockCacheIfCreated` synchronizes on the monitor that `startIndexV2` holds through a restore, so a metrics scrape can block for the whole restore. Make the field volatile and drop the lock from the getter.
2. The off heap cache retries a failed 64 MB `allocateDirect` on every miss while holding the cache monitor. Stop retrying after the first failure.
3. `store` does not recheck before `lru.put`, so two stores of one block leak capacity. Recheck under the lock.
4. Invalidation scans the whole cache under the lock for every deleted file. File ids are unique per content, so drop invalidation and let LRU evict.
5. SDK client exceptions escape range reads unchecked. Wrap them in `IOException`.

## Testing

- `PageCachePolicyConfigTest`: parsing REMOTE, warning for sub-file-only REMOTE globs, per-index precedence.
- Effective action unit tests: each eligibility input (node mode, compressed, backend support) turns REMOTE into DEFAULT.
- The branch's `LazyRemoteDirectoryTest`, `LazyRemoteIndexInputTest`, `RemoteCopyJobLazyTest` and block cache tests, moved to policy-based selection, plus a test for each fix above.
- Reconcile tests: stub to local after a rule change, stub to local on an ineligible node, a real file kept local under a new REMOTE rule, and a failed download leaving the stub in place.
- `PageCachePolicyApplier` and `CompoundFilePreloader` skip remote files.
- End to end, from the branch's `LazyVectorReplicaIntegrationTest`: an isolated replica and an `s3ReplicaRefreshDownload` replica, with a quantized and a plain HNSW field in one index. The quantized field's `.vec` is remote, the plain field's `.vec` is local, and search results match a fully local replica.

## Rollout

The action is off unless a rule uses it. Enable it on one replica group with a rule for a single index, and compare latency, `nrt_remote_file_cache_*` and disk use with a local group. Removing the rule and restarting downloads the files again through the reconcile. No restore is needed.

## Alternatives considered

- **Separate `location: LOCAL|REMOTE` field on each rule.** More flexible, but REMOTE is only valid with DEFAULT, because there is no local file to preload or evict. The extra field mostly adds invalid combinations.
- **Separate `remoteData.rules` list.** Keeps page cache meaning apart and flags that the rules affect disk contents. But two ordered lists can disagree about one file, which needs a precedence rule between lists. The reconcile is needed either way.
- **Keep the extension list from the branch.** Cannot separate quantized and plain `.vec`, and is node wide.

## Open questions

- **Fall through or DEFAULT.** Should an ineligible REMOTE fall through to the next matching rule instead of DEFAULT? That would let one config preload `.vec` on primaries while keeping it remote on replicas. DEFAULT is chosen for now as the simpler rule to explain.
- **Retention.** Replicas now read S3 for the life of a segment. Should `nrt_utils cleanup` know about versions still served by replicas, or should a replica download a file whose object is missing?
- **Prefetch.** Rescoring knows its candidates up front. Issuing their block reads in parallel through Lucene's `prefetch` would turn up to `k × oversample` serial GETs into one concurrent round.
- **Block size default.** At 768 dimensions a vector is 3 KB, so 64 KB blocks fetch mostly unused data on scattered rescoring reads. Benchmarks should settle the default.
