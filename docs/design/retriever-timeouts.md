# Per-Retriever Timeouts and Deadline Checks

**Status:** Proposed · **Tracking issue:** none yet · **Builds on:** multi-retriever execution in retriever tasks (PR #1095)

## Problem

A multi-retriever request runs each retriever as a task. Before this change, timeouts did not bound the retriever work that matters most:

- A kNN search ignored every timeout. Lucene stops a vector search early only when a timeout is set on the searcher, and NrtSearch never sets one. A restrictive filter can also fall back to exact search, which is unbounded too.
- A text rewrite ran with no timeout. Prefix, wildcard and fuzzy queries can expand terms in the rewrite.
- The request `timeoutSec` limited only collection, and its timer started when collection started. Rewrite time did not count.
- The gRPC deadline was checked only after all retrievers had finished. A slow retriever kept running past the deadline.
- A client could not say "give the vector retriever 40 ms, then blend what it found".

The plain query path has the same kNN gap, but it is out of scope here.

## Goals

1. A per-retriever `timeoutSec` that bounds the text rewrite, the kNN rewrite and the text collection.
2. With partial results allowed, a kNN rewrite and a text collection keep the hits found so far and set `hitTimeout`. A text rewrite that overruns fails, because it has no useful partial result.
3. With `disallowPartialResults`, any overrun fails the retriever, and so the request.
4. The gRPC deadline is checked after each step of each retriever: rewrite, collection and rescore.
5. Requests that set none of the new fields behave as before, except for the gRPC check.
6. The plain query path is unchanged.

## Non-goals

- A time budget for the L1 rescore. A rescorer can be a plugin, and a rescore that runs out of time has no useful partial result. Rescore is bounded only by the gRPC check after it finishes.
- A time budget for the kNN collection. Its hits come from the rewrite, so collecting them is fast. It is never cut off.
- Interrupting a running rescorer or rewrite. Interrupting a thread that reads index files breaks Lucene, since `NIOFSDirectory` closes its channel on interrupt.
- Dropping retrievers from a response. Any failure still fails the request, so a response is complete or carries allowed partial hits.
- Quorum or per-retriever `onError` and `onTimeout` policies.
- Waiting on retriever futures with a limit. The request thread still waits on each future. A deadline is checked when a retriever finishes.

## Design

### Fields

Two fields are added to `Retriever` in `search.proto`:

```proto
// Time budget in seconds for this retriever: its text rewrite, its KNN rewrite and its text
// collection. If unset, the request timeoutSec is used, then the index default.
double timeoutSec = 7;

// How often the text collection checks its budget, in documents. If unset, the request
// timeoutCheckEvery is used, then the index default. 0 means only at segment boundaries.
int32 timeoutCheckEvery = 12;
```

Fields 8 to 10 are reserved, and 11 belongs to `rescorers`. Field 12 for `timeoutCheckEvery` is a choice that the shared allocation table still has to record.

### Budget resolution

A retriever's budget is the first of these that is set:

| Source | Used when |
|---|---|
| `Retriever.timeoutSec` | greater than 0 |
| `SearchRequest.timeoutSec` | not 0 |
| `defaultSearchTimeoutSec` of the index | otherwise |

A value of 0 or less, or NaN, counts as unset. The check frequency resolves the same way. The order matches the collector defaults that already exist in the plain path.

### Clock

The budget starts when the retriever task starts, so time spent queued in the retriever pool does not count. It covers the rewrite and the text collection. The rewrite time is already spent when the collection starts, so the collection gets only what is left.

`RetrieverDeadline` is a Lucene `QueryTimeout` that holds the budget and a stop time. The task starts it. It is never shared between retrievers.

### Stages

| Stage | Budget applies | Overrun, partial results allowed | Overrun, `disallowPartialResults` |
|---|---|---|---|
| Text rewrite | yes | Fails the retriever | Fails the retriever |
| kNN rewrite | yes | Stops the vector search, keeps the hits found so far, sets `hitTimeout` | Fails the retriever |
| Text collection | yes | Stops, keeps the hits collected so far, sets `hitTimeout` | Fails the retriever |
| kNN collection | no | not applicable | not applicable |
| Rescore | no | Runs to completion | Runs to completion |

A text rewrite cannot be stopped in the middle, so its overrun is seen after it finishes.

### Mechanisms

- **kNN search.** The four `Nrt*KnnVectorQuery` classes take an optional `QueryTimeout` and override `searchLeaf`. The override wraps Lucene's `TimeLimitingKnnCollectorManager` with the timeout. Lucene checks it during the graph search and during the exact-search fallback, and returns the hits found so far. A null timeout leaves the query exactly as before.
- **Text collection.** `RetrieverCutoff` wraps the collector manager of a text retriever. It checks the budget before each segment, and every `timeoutCheckEvery` documents when that is above 0. With partial results allowed, an overrun throws `CollectionTerminatedException`, and Lucene moves past the segment. With partial results disallowed, it throws `CollectionTimeoutException`. The retriever's own collector has no timeout of its own.
- **Plumbing.** The task's `QueryTimeout` is passed through `VectorQueryable`, `VectorFieldDef` and `KnnUtils`. Field types that don't support a timeout ignore it through a default method.

### gRPC deadline

The request's gRPC `Context` is captured on the handler thread, and each retriever task runs inside it with `Context.wrap`. After the rewrite, the collection and the rescore, the task calls `DeadlineUtils.checkDeadline`. That call uses the existing helper, so the status is `CANCELLED`, the message names the step, the metric is the same, and the check is skipped when deadline cancellation is disabled. The check never stops a step in the middle.

### Plain query path

The plain path does not read any retriever field. The shared classes change only by additions that the plain path does not call: `CollectorCreatorContext.withNoTimeout`, a getter on `DocCollector`, and the timeout parameter of the kNN builders, which defaults to none. `SearchCutoffWrapper`, `SearchRequestProcessor` and `SearchHandler` are unchanged.

## Behavior

| Existing use case | Before | After |
|---|---|---|
| Plain query or plain kNN | no change | no change |
| Multi-retriever, no timeouts set anywhere | runs to completion | runs to completion, but a deadline that expires mid-request fails at the end of the running step |
| Multi-retriever with a request `timeoutSec` | limits each text collection only, timer starts at collection | budgets text rewrite, kNN rewrite and text collection from task start. kNN collection is never cut |
| Index `defaultSearchTimeoutSec` > 0 and no request timeout | limits collection only | the default becomes the retriever budget as well |
| Facets and collectors (aggregation pass) | request timeout on the main collector | no change |
| Rescore | no timeout | no change, checked against the gRPC deadline after it finishes |

The changes for existing clients come from the request `timeoutSec` and the index default. Requests that set neither see only the earlier gRPC check.

## Compatibility

- Two proto fields are added, and existing clients need no change.
- A request with a budget can now receive `hitTimeout` from a kNN rewrite, and it can receive a failure from a text rewrite. Clients that set `timeoutSec` should expect both.
- Clusters with a non-zero `defaultSearchTimeoutSec` are affected in the same way as clients that send `timeoutSec`. Check them before rollout.
- Performance: a budgeted kNN search checks the clock for each visited node. Requests without a budget pay nothing.

## Alternatives considered

- **Partial rescore.** A rescore that covers part of the window returns mixed scores, so it is rejected. The framework does not return partial rescores.
- **Rescore budget.** Rejected for now. A plugin rescorer cannot be stopped safely, so a budget would only be checked after the fact. A cooperative `checkTimeout()` on `RescoreContext` is possible later, and it would be a new public surface.
- **Interrupting threads.** Rejected, as described in the non-goals.
- **A generic timeout with per-step start and stop.** Rejected. Each budget is a `RetrieverDeadline` with its own `start()`, which keeps the state small.
- **Lucene `QueryTimeoutImpl`.** It starts when constructed, and it works in milliseconds. The budget has to start with the task, so it is not used.
