Server Configuration
==========================
The server configuration is an optional YAML file which is provided to the command line when starting the server.

Usage

.. code-block::

  ./build/install/nrtsearch/bin/nrtsearch_server server_configuration.yaml

Example server configuration

.. code-block:: yaml

  nodeName: "nrtsearch_primary"
  hostName: "primary-node"
  port: "8000"
  replicationPort: "8001"
  stateDir: "/user/app/primary_state"
  indexDir: "/user/app/primary_index_base"
  threadPoolConfiguration:
    search:
      maxThreads: 4
    index:
      useVirtualThreads: true
  botoCfgPath: "/user/app/boto.cfg"
  bucketName: "nrtsearch-bucket"
  serviceName: "nrtsearch-service-test"


.. list-table:: `NrtsearchConfig <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/NrtsearchConfig.java>`_
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - nodeName
     - str
     - Name of this NrtSearch instance. Currently used for registering replicas with primary. This property supports `environment variable substitution <https://github.com/Yelp/nrtsearch/blob/6a9049a840fc2da4816e2a6cf1837bd31218ae97/src/main/java/com/yelp/nrtsearch/server/config/NrtsearchConfig.java#L386>`_.
     - main

   * - hostName
     - str
     - Hostname of this NrtSearch instance. Replicas use this property when registering with the primary. This property supports `environment variable substitution <https://github.com/Yelp/nrtsearch/blob/6a9049a840fc2da4816e2a6cf1837bd31218ae97/src/main/java/com/yelp/nrtsearch/server/config/NrtsearchConfig.java#L386>`_.
     - localhost

   * - port
     - str
     - Port for NrtsearchServer gRPC requests
     - 50051

   * - replicationPort
     - str
     - Port for ReplicationServer gRPC requests
     - 50052

   * - stateDir
     - str
     - Path of global state directory
     - `<DEFAULT_USER_DIR> <https://github.com/Yelp/nrtsearch/blob/6a9049a840fc2da4816e2a6cf1837bd31218ae97/src/main/java/com/yelp/nrtsearch/server/config/NrtsearchConfig.java#L45>`_/default_state

   * - indexDir
     - str
     - Path of directory containing index state and segments
     - `<DEFAULT_USER_DIR> <https://github.com/Yelp/nrtsearch/blob/6a9049a840fc2da4816e2a6cf1837bd31218ae97/src/main/java/com/yelp/nrtsearch/server/config/NrtsearchConfig.java#L45>`_/default_index

   * - bucketName
     - str
     - Name of bucket to use for external storage
     - DEFAULT_REMOTE_BUCKET

   * - maxS3ClientRetries
     - int
     - Max retries to configure for the server s3 client. If <= 0, the default retry policy is used.
     - 20

   * - botoCfgPath
     - str
     - Path to AWS credentials (if using S3 for remote storage); Will use the DefaultAWSCredentialsProviderChain if omitted.
     - null

   * - enableGlobalBucketAccess
     - bool
     - If enabled, the S3 client uses cross-region access, allowing it to access buckets in any region without requiring an exact region match.
     - false

   * - deadlineCancellation
     - bool
     - Enables gRPC deadline based cancellation of requests. A request is cancelled early if it exceeds the deadline. Currently only supported by the search endpoint.
     - true

   * - lowPriorityCopyPercentage
     - int
     - Percentage of gRPC data copy cycles to give priority to low priority (merge pre copy) tasks. The remaining cycles give priority to high priority (nrt point) tasks, if present.
     - 0

   * - plugins
     - list
     - List of plugins located in the ``pluginSearchPath`` to load
     - []

   * - pluginSearchPath
     - str or list
     - Search paths for plugins. This can either be a single string or a list of strings. The server will try to find the first directory in the search path containing a given plugin.
     - plugins

   * - useKeepAliveForReplication
     - bool
     - If enabled, the primary will enable keepAlive on the replication channel with keepAliveTime 1 minute and keepAliveTimeout 10 seconds. Replicas ignore this option.
     - false

   * - newNRTPointDeadlineMs
     - long
     - Deadline in milliseconds for the primary to notify a replica of a new NRT point. A replica that does not respond within this time is removed from the primary's replica list, and re-registers through its keep alive thread if it recovers. This prevents a hung replica from blocking primary refreshes and commits. Should be larger than replicationRpcDeadlineMs, since the replica fetches the copy state from the primary while handling the request. Set to <= 0 to disable.
     - 30000

   * - replicationRpcDeadlineMs
     - long
     - Deadline in milliseconds for unary rpcs that a replica makes to the primary (addReplicas, getConnectedNodes, recvCopyState). Does not apply to file copy streams. Set to <= 0 to disable.
     - 10000

   * - maxClauseCount
     - int
     - Maximum number of clauses in a query
     - 1024
   
   * - useSeparateCommitExecutor
     - bool
     - If enabled, the server will use a separate executor for commit operations instead of using the indexing executor.
     - false

   * - requireIdField
     - bool
     - If enabled, all indices must contain an _ID field to be started. Set to false to allow starting indices that do not have an _ID field. Note: this defaulted to false in earlier versions. Existing indices without an _ID field will fail to start after upgrading unless this is set to false.
     - true

   * - serviceName
     - str
     - Name of this nrtsearch service. Used as the namespace prefix for remote state and S3 storage paths.
     - nrtsearch-generic

   * - replicaReplicationPortPingInterval
     - int
     - Interval in milliseconds at which replicas ping the primary's replication port to verify connectivity.
     - 10000

   * - maxConcurrentCallsPerConnectionForReplication
     - int
     - Maximum number of concurrent gRPC calls per connection for replication. A value of -1 means no limit.
     - -1

   * - maxConnectionAgeForReplication
     - long
     - Maximum age in seconds for a replication connection before it is gracefully closed.
     - 86400000 (~1000 days)

   * - maxConnectionAgeGraceForReplication
     - long
     - Grace period in seconds after ``maxConnectionAgeForReplication`` is reached, allowing in-progress RPCs to complete before the connection is forcibly closed.
     - 86400000 (~1000 days)

   * - metricsBuckets
     - list of double
     - Histogram bucket boundaries (in seconds) used for gRPC request latency metrics.
     - [.005, .01, .025, .05, .075, .1, .25, .5, .75, 1, 2.5, 5, 7.5, 10]

   * - virtualSharding
     - bool
     - If enabled, use virtual sharding to split an index across multiple shards on the same node.
     - false

   * - decInitialCommit
     - bool
     - If enabled, replicas will decrement the initial commit reference count when the index is started.
     - true

   * - syncInitialNrtPoint
     - bool
     - If enabled, replicas will synchronize with the primary's NRT point on initial startup.
     - true

   * - initialSyncPrimaryWaitMs
     - long
     - Time in milliseconds a replica waits for the primary to become available during initial sync.
     - 30000

   * - initialSyncMaxTimeMs
     - long
     - Maximum time in milliseconds allowed for the initial NRT point sync before timing out.
     - 600000 (10 min)

   * - indexVerbose
     - bool
     - If enabled, Lucene's IndexWriter will produce verbose debug output.
     - false

   * - discoveryFileUpdateIntervalMs
     - int
     - Interval in milliseconds at which the discovery file is re-read for primary host/port updates.
     - 10000

   * - completionCodecLoadMode
     - enum
     - Controls how completion postings (FST) data is loaded. ``ON_HEAP`` loads into JVM heap, ``OFF_HEAP`` uses mmap, ``AUTO`` lets Lucene decide.
     - ``ON_HEAP``

   * - filterIncompatibleSegmentReaders
     - bool
     - If enabled, segment readers that are incompatible are filtered out when updating index data from a new primary.
     - false

   * - savePluginBeforeUnzip
     - bool
     - If enabled, save plugin archive files to disk before unzipping them.
     - false

   * - verifyReplicationIndexId
     - bool
     - If enabled, the server verifies that the replication index ID matches between primary and replica during file copy.
     - true

   * - mmapGrouping
     - enum
     - Controls how MMapDirectory groups memory-mapped files into arenas. ``SEGMENT`` groups all files for a segment together, ``SEGMENT_EXCEPT_SI`` excludes segment info files from grouping, ``NONE`` uses no grouping.
     - ``SEGMENT``

   * - mmapReadAdvice
     - enum
     - Controls the read advice (``madvise``) applied to memory-mapped index files. ``NONE`` applies no advice, so the OS reads ahead around each page fault. ``BY_CONTEXT`` applies the advice requested by Lucene for each file, such as random access for vector data, which limits reads to the pages that are needed. ``NONE`` is the Lucene ``MMapDirectory`` default in current Lucene versions. Earlier Lucene 10 versions, such as 10.1, always applied the requested advice, which is equivalent to ``BY_CONTEXT``. ``BY_CONTEXT`` is needed for ``pageCache`` ``EVICT`` rules to be effective.
     - ``NONE``

   * - indexLiveSettingsOverrides
     - map
     - A map of index names to ``IndexLiveSettings`` JSON objects. These overrides are applied when an index is started, allowing per-index tuning of live settings without changing the stored index state.
     - {} (empty map)

.. list-table:: `Threadpool Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/ThreadPoolConfiguration.java>`_ (``threadPoolConfiguration.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - search.maxThreads
     - int
     - Size of searcher threadpool executor
     - (numCPUs * 3) / 2 + 1

   * - search.maxBufferedItems
     - int
     - Max tasks that can be queued by searcher threadpool executor
     - max(1000, 2 * ((numCPUs * 3) / 2 + 1))

   * - search.threadNamePrefix
     - string
     - Name prefix for threads created by searcher threadpool executor
     - LuceneSearchExecutor

   * - search.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for search operations
     - false

   * - index.maxThreads
     - int
     - Size of indexing threadpool executor
     - numCPUs + 1

   * - index.maxBufferedItems
     - int
     - Max tasks that can be queued by indexing threadpool executor
     - max(200, 2 * (numCPUs + 1))

   * - index.threadNamePrefix
     - string
     - Name prefix for threads created by indexing threadpool executor
     - LuceneIndexingExecutor

   * - index.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for indexing operations
     - false

   * - server.maxThreads
     - int
     - Size of NrtsearchServer threadpool executor
     - numCPUs + 1

   * - server.maxBufferedItems
     - int
     - Max tasks that can be queued by NrtsearchServer threadpool executor
     - max(200, 2 * (numCPUs + 1))

   * - server.threadNamePrefix
     - string
     - Name prefix for threads created by NrtsearchServer threadpool executor
     - GrpcServerExecutor

   * - server.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for server operations
     - false

   * - replicationserver.maxThreads
     - int
     - Size of ReplicationServer threadpool executor
     - numCPUs + 1

   * - replicationserver.maxBufferedItems
     - int
     - Max tasks that can be queued by ReplicationServer threadpool executor
     - max(200, 2 * (numCPUs + 1))

   * - replicationserver.threadNamePrefix
     - string
     - Name prefix for threads created by ReplicationServer threadpool executor
     - GrpcReplicationServerExecutor

   * - replicationserver.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for replication server operations
     - false

   * - fetch.maxThreads
     - int
     - Size of fetch threadpool executor
     - 1

   * - fetch.maxBufferedItems
     - int
     - Max tasks that can be queued by fetch threadpool executor
     - max(1000, 2 * ((numCPUs * 3) / 2 + 1))

   * - fetch.threadNamePrefix
     - string
     - Name prefix for threads created by fetch threadpool executor
     - LuceneFetchExecutor

   * - fetch.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for fetch operations
     - false

   * - grpc.maxThreads
     - int
     - Size of gRPC threadpool executor
     - 2 * numCPUs

   * - grpc.maxBufferedItems
     - int
     - Max tasks that can be queued by gRPC threadpool executor
     - 8

   * - grpc.threadNamePrefix
     - string
     - Name prefix for threads created by gRPC threadpool executor
     - GrpcExecutor

   * - grpc.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for gRPC operations
     - false

   * - metrics.maxThreads
     - int
     - Size of metrics threadpool executor
     - numCPUs

   * - metrics.maxBufferedItems
     - int
     - Max tasks that can be queued by metrics threadpool executor
     - 8

   * - metrics.threadNamePrefix
     - string
     - Name prefix for threads created by metrics threadpool executor
     - MetricsExecutor

   * - metrics.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for metrics operations
     - false

   * - vectormerge.maxThreads
     - int
     - Size of vector merge threadpool executor
     - numCPUs

   * - vectormerge.maxBufferedItems
     - int
     - Max tasks that can be queued by vector merge threadpool executor
     - max(100, 2 * numCPUs)

   * - vectormerge.threadNamePrefix
     - string
     - Name prefix for threads created by vector merge threadpool executor
     - VectorMergeExecutor

   * - vectormerge.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for vector merge operations
     - false

   * - commit.maxThreads
     - int
     - Size of commit threadpool executor
     - 5

   * - commit.maxBufferedItems
     - int
     - Max tasks that can be queued by commit threadpool executor
     - 5

   * - commit.threadNamePrefix
     - string
     - Name prefix for threads created by commit threadpool executor
     - CommitExecutor

   * - commit.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for commit operations
     - false

   * - remote.maxThreads
     - int
     - Size of remote threadpool executor
     - 20

   * - remote.maxBufferedItems
     - int
     - Max tasks that can be queued by remote threadpool executor
     - INT_MAX

   * - remote.threadNamePrefix
     - string
     - Name prefix for threads created by remote threadpool executor
     - RemoteExecutor

   * - remote.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for remote operations
     - false

   * - retriever.maxThreads
     - int
     - Size of retriever threadpool executor
     - numCPUs

   * - retriever.maxBufferedItems
     - int
     - Max tasks that can be queued by retriever threadpool executor
     - max(100, 2 * numCPUs)

   * - retriever.threadNamePrefix
     - string
     - Name prefix for threads created by retriever threadpool executor
     - RetrieverExecutor

   * - retriever.useVirtualThreads
     - bool
     - Whether to use virtual threads instead of a traditional thread pool for retriever operations
     - false

.. list-table:: `Alternative Max Threads Config <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/ThreadPoolConfiguration.java>`_ (``threadPoolConfiguration.*.maxThreads.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - min
     - int
     - Minimum number of threads
     - 1

   * - max
     - int
     - Maximum number of threads
     - INT_MAX

   * - multiplier
     - float
     - Multiplier in threads formula: (numCPUs * multiplier) + offset
     - 1.0

   * - offset
     - int
     - Offset in threads formula: (numCPUs * multiplier) + offset
     - 0

.. list-table:: `Warmer Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/warming/WarmerConfig.java>`_ (``warmer.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - maxWarmingQueries
     - int
     - Maximum number of queries to store for warming
     - 0

   * - warmingParallelism
     - int
     - Parallelism of queries during warming
     - 1

   * - warmOnStartup
     - bool
     - Whether the server should warm on startup
     - false

   * - warmBasicQueryOnlyPerc
     - int
     - Percentage of warming queries that should be basic queries (for fast bootstrap). Value should be between 0 and 100. Basic queries strip scripts from the query, child filters, text retriever queries and knn filters, and remove sorts, rescorers (including per retriever rescorers and sorts), retrieve fields, fetch tasks, facets, collectors, highlights, inner hits, virtual fields, runtime fields, logging hits, explain and profile. A knn filter reduced to nothing is removed, so the vector search runs unfiltered.
     - 0

   * - padWithDownloadedRequests
     - bool
     - When backing up, pad the corpus with the most recently downloaded warming queries if fewer than ``maxWarmingQueries`` have been observed. Downloaded queries that timed out or failed during replay are not used.
     - false

   * - filterMatchAllQueries
     - bool
     - Do not collect or replay queries that match all documents: no query or a match all query (with no query text, knn or multi retriever), a multi retriever text retriever with no query or a match all query, or a match phrase query with ``zeroTermsQuery: ALL_ZERO_TERMS`` whose text the analyzer reduces to no terms (for example only stop words), unless it is under a boolean query with another restrictive ``MUST`` or ``FILTER`` clause. Large scans are cheap under warm caches, but can stall warming on a cold index. Basic warming queries are checked after simplification, since removing a top level function filter query leaves a match all query.
     - false

   * - maxQueryTopHits
     - int
     - Do not collect or replay queries where ``topHits`` or ``startHit`` exceeds this value, or where any multi retriever text retriever ``topHits`` exceeds it. ``topHits`` already includes ``startHit``, so this also filters deep pagination, which holds every hit up to the requested page in memory. 0 disables the filter.
     - 0

   * - maxQueryLatencyMs
     - int
     - Do not collect queries that took longer than this many milliseconds to execute. 0 disables the filter.
     - 0

   * - maxVectorCandidates
     - int
     - Do not collect or replay queries with a knn query, top level or in a multi retriever knn retriever, whose ``num_candidates`` exceeds this value. When full precision rescoring is enabled, the oversampled hit count (``ceil(k * rescore_vector.oversample)``) is used if it is larger, since the search raises ``num_candidates`` to it. Vector search runs while the query is rewritten, so ``queryTimeoutMs`` cannot stop it. Vector queries are usually fast and help warm the vector graph, so they are not filtered by default. 0 disables the filter.
     - 0

   * - queryTimeoutMs
     - int
     - Timeout for each query replayed during warming. Collection stops at the timeout (the query's own ``timeoutSec``, or the index ``defaultSearchTimeoutSec``, is kept if shorter), and the request deadline also applies to later phases when ``deadlineCancellation`` is enabled. Queries that time out or fail are skipped and do not stop warming. 0 disables the timeout.
     - 0

   * - maxWarmingDurationMs
     - int
     - Maximum time to spend warming on startup. Once reached, the warmer stops starting new queries and startup continues, even if a query is still running. Up to ``warmingParallelism`` queries that are already running keep running in the background, alongside client traffic. They are not fully bounded: ``queryTimeoutMs`` only stops collection, later phases such as rescoring and fetching are only stopped when ``deadlineCancellation`` is enabled, knn search during query rewrite cannot be stopped, and without ``queryTimeoutMs`` nothing stops them. The remaining stored queries are still read, so they can pad the next backup. Should be set below the startup probe limit, so slow warming cannot cause a restart loop. 0 disables the limit.
     - 0

   * - warmingStrategy
     - str
     - Source of the queries replayed when ``warmOnStartup`` is true. ``S3`` replays the corpus backed up by ``backupWarmingQueries``. ``SCHEMA`` generates queries from the index schema, using values and value ranges sampled from the index (text values are read from random documents, so common values are used as often as they occur): term, term set and range queries over every searchable field (through a nested query for fields of nested documents), two and three field filters with varying topHits and retrieved doc values fields, facet requests over faceted fields, and kNN queries over vector fields. When the index has the fields for them, half of the queries are structured: boolean queries with MUST, SHOULD, MUST_NOT and exists clauses and several clauses in one nested query, sorts by doc values fields, match, match phrase and multi match queries on TEXT fields, geo radius, bounding box and point in polygon queries with distance sort, script virtual fields (``painless`` when the plugin is installed, ``js`` otherwise), and terms collectors, with up to 500 hits, capped by ``maxQueryTopHits``. Nothing is downloaded from S3. Generated scripts warm the script engine, but not the compilation of the scripts live queries use. ``SCHEMA`` does not generate rescorer or plugin queries, so it does not warm model inference. Falls back to ``S3`` if no queries can be generated. ``TEMPLATE`` generates queries from the templates of a few real queries, see ``templateSeedQueries``.
     - S3

   * - schemaWarmingQueries
     - int
     - Number of distinct filter and structured queries generated by the ``SCHEMA`` warming strategy. Facet and kNN queries are added on top of this. Fewer are generated if the index has too few distinct values.
     - ``maxWarmingQueries``, or 1000 if that is 0

   * - schemaWarmingParallelism
     - int
     - Number of schema generated queries run in parallel, by ``SCHEMA`` and after ``TEMPLATE`` queries. The replica serves no traffic while warming, so this can be higher than ``warmingParallelism``, up to the number of CPUs. 0 uses ``warmingParallelism``.
     - 0

   * - schemaQueryTimeoutMs
     - int
     - Timeout of each schema generated query. 0 uses ``queryTimeoutMs``.
     - 0

   * - schemaTerminateAfter
     - int
     - Stop collecting a generated sort, script, aggregation, geo or facet query after this many documents. The count is shared by all segments of a query, so this is a safety cap, set well above the documents a selective filter matches. 0 for no limit.
     - 200000

   * - schemaMaxRetrieveFields
     - int
     - Most doc values fields a generated query retrieves. The fields rotate between queries, so every field is still fetched. 0 for no limit.
     - 5

   * - schemaMaxQueriesPerTarget
     - int
     - Most generated sort queries per sort field, script queries per script source and aggregation queries per aggregation field. The queries these kinds don't use are generated as other kinds. 0 for no limit.
     - 3

   * - schemaSelectiveFraction
     - double
     - Generated sort, script, aggregation, geo and facet queries filter on sampled values that match at most this fraction of the documents, or on a range over this fraction of a field's value range, since their cost grows with the documents they match. Sort, script and aggregation queries also fetch at most 100 hits. 0 uses any sampled value.
     - 0.001

   * - schemaMaxAggregationsPerField
     - int
     - Most generated aggregation queries per aggregation field. Aggregations build global ordinals, which the query timeout does not stop. 0 uses ``schemaMaxQueriesPerTarget``.
     - 1

   * - schemaAggregationTopHits
     - bool
     - Add a nested top hits collector to some generated aggregations.
     - false

   * - schemaTemplateFieldsOnly
     - bool
     - With ``templateSchemaQueries``, only generate schema queries over the fields and nested paths the template library uses, so warming fills the page cache with data live queries read.
     - false

   * - schemaInterleave
     - bool
     - With ``templateSchemaQueries``, replay schema queries shuffled with the template queries instead of after them.
     - false

   * - schemaMaxDurationMs
     - int
     - Stop starting schema queries this long after they start (after the template queries, or when interleaved, after the replay starts). 0 for no limit.
     - 0

   * - templateHybridFraction
     - double
     - Share of the ``TEMPLATE`` strategy's generated queries that get schema driven parts blended in, over the fields the template library uses: the template query kept as a MUST clause with a selective FILTER clause added, more retrieved doc values fields, or both. Scoring, sort, collectors and rescorers are unchanged. 0 for none.
     - 0

   * - templateSeedQueries
     - int
     - Number of real queries the ``TEMPLATE`` warming strategy learns templates from, taken from the S3 corpus. ``TEMPLATE`` keeps each template's structure (query tree, scripts, sort, nested paths, collectors, top hits) and its constant values, and generates ``schemaWarmingQueries`` new queries. Values of index fields are filled from the documents the seed queries return, which are run first with the template fields as retrieve fields. Fields with at most 10 distinct seed values, and values that are not field values (range bounds, radius, script params), keep values from the seed queries. Seeds and generated queries pass the warming query filters. Falls back to ``SCHEMA`` if there are no seeds or no queries can be generated.
     - 100

   * - templateSchemaQueries
     - int
     - Number of ``SCHEMA`` generated queries the ``TEMPLATE`` warming strategy replays after its template queries, within the time left of ``maxWarmingDurationMs``. Covers fields and values the templates don't reach. Nothing falls back to ``S3`` if no schema query can be generated, and none are replayed when ``TEMPLATE`` itself fell back to ``SCHEMA``. 0 replays only template queries.
     - 0

   * - templateLibrary
     - bool
     - With ``TEMPLATE``: keep the learned templates as a library in the remote backend (``<index>/warming_templates/``), so templates only have to be learned once. On startup the library is loaded instead of learning from seed queries; if there is none, the templates learned from the seeds are stored as the library. The value pool is then built from library queries filled with stored real values, so no seed queries are needed. While serving, one in every ``templateDriftCheckEvery`` collected queries is checked against the library, and the share that match over ``templateDriftWindow`` checks is published as ``nrt_warming_template_match_ratio``. When it falls below ``templateRelearnMatchThreshold``, the replica relearns templates from its collected queries in the background, merges them into the library (existing weights multiplied by ``templateLibraryDecay``, templates below ``templateLibraryMinWeight`` dropped), and stores it, at most once per ``templateRelearnCooldownMinutes``. Outcomes are counted in ``nrt_warming_template_relearn_count``. If a replica starts with no library and no seeds, the first full check window learns the library from live traffic.
     - false

   * - templateRelearnMatchThreshold
     - double
     - Relearn the template library when the share of checked live queries matching a template falls below this. Must be in (0, 1].
     - 0.95

   * - templateDriftCheckEvery
     - int
     - Check one in every this many collected live queries against the template library. Computing a query's template costs about as much as printing it as JSON.
     - 100

   * - templateDriftWindow
     - int
     - Number of checked queries the match share is computed over.
     - 1000

   * - templateRelearnCooldownMinutes
     - int
     - Minimum time between two relearns started by the same replica.
     - 360

   * - templateLibraryDecay
     - double
     - Weight multiplier of existing library templates at each relearn, so templates that stop occurring fade out. Must be in (0, 1].
     - 0.5

   * - templateLibraryMinWeight
     - double
     - Library templates whose weight falls below this are dropped at a relearn.
     - 0.5

   * - templateRelearnMinQueries
     - int
     - Minimum number of collected live queries to relearn from. A relearn with fewer is skipped and retried after the cooldown.
     - 100

.. list-table:: `State Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/StateConfig.java>`_ (``stateConfig.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - backendType
     - enum
     - Chooses which backend to use for storing and loading state. ``LOCAL`` uses the local disk as the source of truth for global and index state. ``REMOTE`` uses external storage as the source of truth for global and index state.
     - ``LOCAL``

   * - remote.readOnly
     - bool
     - When ``backendType`` is ``REMOTE``, controls whether the remote state backend is read-only. When true, any attempt to write state will throw an exception. Useful for replicas that should only read state, not modify it.
     - true

.. list-table:: `File Copy Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/FileCopyConfig.java>`_ (``FileCopyConfig.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - ackedCopy
     - bool
     - If enabled, replicas use acked file copy (bidirectional streaming with flow control) when copying files from the primary. Without this, the primary streams all chunks in a tight loop with no backpressure, which can cause unbounded gRPC buffer growth and memory pressure when replicas are slower than the primary, index segments are large, or many replicas replicate simultaneously. When enabled, the primary pauses after sending ``maxInFlight`` un-acked chunks and resumes when the replica acknowledges receipt. The ``chunkSize``, ``ackEvery``, and ``maxInFlight`` settings below apply only when this is enabled.
     - false

   * - chunkSize
     - int
     - Size in bytes of each chunk the primary sends to replicas during file copy. Only used when ``ackedCopy`` is true.
     - 64 * 1024

   * - ackEvery
     - int
     - Number of chunks sent to a replica between acks. Must be less than or equal to ``maxInFlight``. Only used when ``ackedCopy`` is true.
     - 1000

   * - maxInFlight
     - int
     - Maximum number of un-acked chunks the primary is allowed to have in flight. The primary pauses sending when this limit is reached and resumes upon receiving an ack. Only used when ``ackedCopy`` is true.
     - 2000

.. list-table:: `Page Cache Policy Configuration <https://github.com/Yelp/nrtsearch/blob/main/src/main/java/com/yelp/nrtsearch/server/config/PageCachePolicyConfig.java>`_ (``pageCache.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - rules
     - list
     - Ordered list of rules for all indices. Each rule has ``files``, a list of globs, and ``action``, one of ``PRELOAD``, ``EVICT``, or ``DEFAULT``. The first rule with a glob matching an index file sets its action, and files that match no rule use ``DEFAULT``. ``PRELOAD`` files are loaded into the OS page cache when opened with an MMapDirectory. Files opened to be read once, such as to read their header and footer when checking file metadata for replication, are not preloaded. ``EVICT`` files are dropped from the OS page cache on replicas, after they are copied and before they are opened, and on replica startup. They are still read on demand. ``EVICT`` is only supported on 64-bit Linux. It should be used with ``mmapReadAdvice: BY_CONTEXT``, otherwise OS readahead reads much of the evicted data back into the page cache, and a warning is logged.
     - []

   * - indices.<index>.rules
     - list
     - Ordered list of rules for one index, in the same format as ``rules``. These are checked before the global rules. To stop the global rules from applying to an index, end its rules with a catch all rule, such as ``files: ["*"]`` with action ``DEFAULT``.
     - []

Rule globs are matched against segment file names with the segment name prefix removed. For example, ``_0_Lucene104_0.tip`` is matched as ``_Lucene104_0.tip``, and ``_0.fdt`` as ``.fdt``. Other files, such as ``segments_N``, are matched by their full name. A glob like ``*.tip`` matches files by extension.

For segments that use compound files, rules are matched against the sub-file names in the compound file, which use the same stripped form, and actions apply to the byte ranges of each sub-file. The compound data file (``.cfs``) is not matched by its own name, so a glob such as ``*.cfs`` never matches, and logs a warning. Use the sub-file globs, or ``*`` for all sub-files. The OS drops data in whole cached blocks, so at each edge of an evicted range, data in a block shared with a neighboring file or sub-file may stay cached. This is usually a single page, but can be more on kernels that cache files in large folios. ``EVICT`` ranges are dropped, and ``PRELOAD`` ranges are read into the OS page cache on startup and, on replicas, after files are copied. On primary and standalone nodes, compound files written after startup are not preloaded again, since they were just written and are already in the page cache. Like other preloading, this only applies to an MMapDirectory. Unlike preloading a whole file, this does not map the data into memory, so the first access to each page has a minor page fault. On replicas, ranges are evicted before preloading, so preloading does not compete with cold data in the page cache, such as after a restore. Readahead while preloading may load the cold ranges of the same compound file, so the compound files that were preloaded are evicted again. This second pass is skipped if nothing was preloaded. Compound files in the taxonomy directory are still preloaded as whole files.

Before dropping a range, its dirty pages are written back, since only clean pages can be dropped. This time is reported in the ``nrt_page_cache_sync_time_ms`` metric, separately from ``nrt_page_cache_drop_time_ms``. Both have a ``trigger`` label of ``nrt_point``, ``merge_precopy``, or ``startup``. The time metrics are reported for each batch of files, such as the files copied for one nrt point, and include the second pass after preloading. Evicted bytes and failures are counted once for the batch. The ``nrt_page_cache_evict_range_bytes`` metric counts the bytes in the ranges that were dropped, including pages that were not resident, and ``nrt_page_cache_eviction_failure_count`` counts failed files. Compound file preloading is reported in the ``nrt_page_cache_preload_time_ms``, ``nrt_page_cache_preloaded_bytes``, and ``nrt_page_cache_preload_failure_count`` metrics, with the same labels. Each time eviction or compound file preloading runs, a log line reports the files, bytes, and time taken.

The full precision vectors of quantized vector fields are only read for rescoring and merging, and can be dropped with:

.. code-block:: yaml

  mmapReadAdvice: BY_CONTEXT
  pageCache:
    rules:
      - files: ["*QuantizedVectorsFormat_*.vec"]
        action: EVICT
      - files: ["*.tip", "*.tmd"]
        action: PRELOAD
    indices:
      small_hot_index:
        rules:
          - files: ["*"]
            action: PRELOAD

.. list-table:: `Index Data Preload Configuration (deprecated) <https://github.com/Yelp/nrtsearch/blob/main/src/main/java/com/yelp/nrtsearch/server/config/IndexPreloadConfig.java>`_ (``preload.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - enabled
     - bool
     - If opening index files with an MMapDirectory should preload the data into the OS page cache. Files opened to be read once, such as to check file metadata for replication, are not preloaded. Deprecated, use ``pageCache`` rules instead. When ``pageCache`` is not set, this config is converted to an equivalent ``PRELOAD`` rule. Unlike ``pageCache`` rules, the converted rule matches compound files (``.cfs``) as whole files, as before. Setting both is an error.
     - false

   * - extensions
     - list
     - List of index file extensions to preload. Including '*' will preload all files. The extension ``ext`` is equivalent to the ``pageCache`` glob ``*.ext``.
     - ['*']

.. list-table:: `S3 Remote Storage Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/remote/s3/S3Util.java>`_ (``remoteConfig.s3.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - asyncClientType
     - str
     - Type of async S3 client to use for index file transfers. ``java`` uses the Netty-based ``S3AsyncClient`` (recommended; supports ``MetricPublisher`` and full connection pool configuration). ``crt`` uses the AWS C Runtime ``S3CrtAsyncClient`` (higher throughput but limited observability).
     - java

   * - metrics
     - bool
     - If enabled, tracks S3 download byte counts per index via the ``nrt_s3_download_bytes_total`` Prometheus metric.
     - false

   * - rateLimitPerSecond
     - str
     - Maximum download throughput for S3 operations. Accepts a plain byte count or a size string with a suffix (e.g. ``500mb``, ``1gb``). Set to ``0`` to disable rate limiting.
     - 0 (unlimited)

   * - rateLimitWindowSeconds
     - int
     - Window duration in seconds for the download rate limiter. Must be > 0.
     - 1

   * - downloadBatchSize
     - int
     - Maximum number of index files downloaded concurrently in a single batch during bootstrap. When set to ``0``, the server's ``defaultParallelism`` value is used.
     - 0

   * - uploadBatchSize
     - int
     - Maximum number of index files uploaded concurrently in a single batch. When set to ``0``, the server's ``defaultParallelism`` value is used.
     - 0

   * - downloadRetryMaxAttempts
     - int
     - Maximum total download attempts per file including the initial attempt. Set to ``1`` to disable retries.
     - 3

   * - downloadRetryBaseDelayMs
     - long
     - Base delay in milliseconds for exponential backoff between retry rounds.
     - 1000

   * - downloadRetryMaxDelayMs
     - long
     - Maximum delay cap in milliseconds for exponential backoff between retry rounds.
     - 30000

   * - downloadRetryReduceConcurrency
     - bool
     - If enabled, the download concurrency limit is halved on each retry round. Has no effect when ``adaptiveConcurrency.enabled`` is true, since the adaptive limiter manages its own concurrency.
     - true

   * - compressionType
     - str
     - Compression applied to index data files uploaded to S3. Built-in options are ``NONE``, ``LZ4``, and ``ZSTD``; plugins implementing ``FileCompressorPlugin`` may register additional names. The type used is recorded per file in the index metadata, so files are always decompressed with the codec they were written with, and this value may be changed at any time.
     - NONE

   * - compressionInMemoryThresholdBytes
     - long
     - Files at or below this size are compressed into memory and uploaded with a known length. Larger files are compressed while streaming to S3 using a multipart upload, bounding memory usage to roughly one part per file.
     - 134217728 (128 MB)

.. list-table:: `S3 Adaptive Concurrency Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/remote/s3/S3Backend.java>`_ (``remoteConfig.s3.adaptiveConcurrency.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - enabled
     - bool
     - Enables the adaptive concurrency limiter for index file downloads. When enabled, the limiter starts at ``initialLimit`` concurrent downloads and continuously adjusts based on observed aggregate throughput. The ``downloadBatchSize`` setting is ignored as a concurrency cap; only ``maxLimit`` applies. Recommended for IO-limited nodes or when ``downloadBatchSize`` is set higher than the number of files, which would otherwise submit all files simultaneously and cause heap pressure.
     - false

   * - initialLimit
     - int
     - Starting concurrency when the limiter is first created for a download batch.
     - 16

   * - minLimit
     - int
     - Minimum concurrency the limiter will ever decrease to.
     - 1

   * - maxLimit
     - int
     - Hard ceiling on concurrency. The limiter will never exceed this value regardless of throughput signals. Acts as a safety net against GC pressure from too many simultaneous in-flight transfers.
     - 100

   * - shortAlpha
     - double
     - Smoothing factor for the fast (short-window) EMA of aggregate throughput. Higher values make the EMA respond more quickly to recent changes.
     - 0.3

   * - longAlpha
     - double
     - Smoothing factor for the slow (long-window) EMA of aggregate throughput. This EMA tracks the baseline throughput against which the short EMA is compared.
     - 0.1

   * - decreaseThreshold
     - double
     - Gradient ratio (``shortEma / longEma``) below which the concurrency limit is decreased. A value of ``0.85`` means a 15% throughput drop triggers a decrease.
     - 0.85

   * - decreaseFactor
     - double
     - Multiplicative factor applied to the current limit when a decrease is triggered. Must be in (0, 1). A value of ``0.75`` reduces the limit by 25%.
     - 0.75

   * - windowDurationMs
     - int
     - Duration in milliseconds of each throughput measurement window. Throughput is computed as total bytes received across all concurrent transfers in the window divided by the elapsed time. Shorter windows produce faster but noisier gradient signals.
     - 2000

   * - warmupWindows
     - int
     - Number of initial measurement windows during which only increases are allowed. This prevents premature decreases during connection pool warm-up at the start of a download batch.
     - 3

.. list-table:: `S3 ZSTD Compression Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/remote/ZstdFileCompressor.java>`_ (``remoteConfig.s3.zstd.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - level
     - int
     - Compression level used when ``compressionType`` is ``ZSTD``. Higher levels compress better but use more CPU. Negative values select the faster, lower-ratio levels. Must be within the range supported by the zstd library (``-131072`` to ``22``). Only affects compression; files written at any level can be decompressed.
     - 3

   * - workers
     - int
     - Number of zstd worker threads used to compress each file. ``0`` compresses in the uploading thread. Values above ``0`` enable multithreaded compression of each file, which mostly benefits large files since multiple files are already uploaded in parallel.
     - 0

.. list-table:: `S3 Java Async Client Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/remote/s3/S3Util.java>`_ (``remoteConfig.s3.java.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - minimumPartSize
     - str
     - Minimum size of each part in a multipart upload or download. Accepts a plain byte count or a size string with a suffix (e.g. ``16mb``).
     - 8mb

   * - thresholdSize
     - str
     - File size threshold above which multipart upload is used. Accepts a plain byte count or a size string with a suffix.
     - 8mb

   * - apiCallBufferSize
     - str
     - Buffer size for API calls in bytes. Accepts a plain byte count or a size string with a suffix. Set to ``0`` to use the SDK default.
     - 0 (SDK default)

   * - maxInFlightParts
     - int
     - Maximum number of concurrent in-flight multipart parts during a transfer. Set to ``0`` to use the SDK default.
     - 0 (SDK default)

   * - ioThreads
     - int
     - Number of Netty NIO event loop threads. Each thread can multiplex many connections. Set to ``0`` to use the SDK default (``2 * numCPUs``).
     - 0 (SDK default)

   * - maxConnections
     - int
     - Maximum number of concurrent HTTP connections in the Netty connection pool. Set to ``0`` to use the SDK default of 50.
     - 100

   * - connectionTimeoutMs
     - int
     - TCP connection establishment timeout in milliseconds. Set to ``0`` to use the SDK default of 2000ms.
     - 0 (SDK default)

   * - connectionAcquisitionTimeoutMs
     - int
     - Maximum time in milliseconds to wait for a connection from the pool before failing. Increase this or ``maxConnections`` when seeing pool exhaustion errors during high-concurrency bootstrap. Set to ``0`` to use the SDK default of 10000ms.
     - 60000

   * - maxPendingConnectionAcquires
     - int
     - Maximum number of requests that can be queued waiting for a connection from the pool. Set to ``0`` to use the SDK default of 10000.
     - 0 (SDK default)

.. list-table:: `S3 CRT Async Client Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/remote/s3/S3Util.java>`_ (``remoteConfig.s3.crt.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - minimumPartSize
     - str
     - Minimum size of each part in a multipart transfer. Accepts a plain byte count or a size string with a suffix (e.g. ``16mb``).
     - 8mb

   * - targetThroughputInGbps
     - float
     - Target throughput in Gbps. The CRT client uses this to auto-size its connection count and buffers. Mutually exclusive with ``maxConcurrency``; set to ``0`` to use the SDK default.
     - 0 (SDK default)

   * - maxConcurrency
     - int
     - Hard cap on the number of concurrent S3 connections. Mutually exclusive with ``targetThroughputInGbps``; set to ``0`` to use the SDK default.
     - 0 (SDK default)

   * - maxNativeMemoryLimit
     - str
     - Hard cap on the amount of native (off-heap) memory the CRT client may use. Accepts a plain byte count or a size string with a suffix. Set to ``0`` for unlimited.
     - 0 (unlimited)

.. list-table:: `Query Cache Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/QueryCacheConfig.java>`_ (``queryCache.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - enabled
     - bool
     - Enables or disables the global Lucene query cache. When disabled, no query results are cached.
     - true

   * - maxQueries
     - int
     - Maximum number of queries the cache will hold.
     - 1000

   * - maxMemory
     - str
     - Maximum memory the query cache may use. Accepts a byte count or a size string with a suffix (e.g. ``32MB``, ``1GB``), or a percentage of the heap (e.g. ``10%``).
     - 32MB

   * - minDocs
     - int
     - Minimum number of documents a segment must have before its results are eligible for caching.
     - 10000

   * - minSizeRatio
     - float
     - Minimum ratio of a segment's document count to the total index document count for the segment to be eligible for caching.
     - 0.03

   * - skipCacheFactor
     - float
     - Skip caching for query clauses estimated to be this many times more expensive than the top-level query.
     - 250.0

.. list-table:: `Script Cache Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/ScriptCacheConfig.java>`_ (``ScriptCacheConfig.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - concurrencyLevel
     - int
     - Concurrency level for the script cache (number of segments the cache is divided into for concurrent access).
     - 4

   * - maximumSize
     - int
     - Maximum number of compiled scripts the cache will hold.
     - 1000

   * - expirationTime
     - long
     - Duration after which a cached script entry expires. The unit is determined by the ``timeUnit`` property.
     - 1

   * - timeUnit
     - enum
     - Time unit for the ``expirationTime`` value. Accepts any ``java.util.concurrent.TimeUnit`` value: ``NANOSECONDS``, ``MICROSECONDS``, ``MILLISECONDS``, ``SECONDS``, ``MINUTES``, ``HOURS``, ``DAYS``.
     - ``DAYS``

.. list-table:: `Index Start Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/IndexStartConfig.java>`_ (``indexStartConfig.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - autoStart
     - bool
     - If enabled, indices registered in global state are automatically started when the server starts.
     - true

   * - mode
     - enum
     - Mode to start indices in. ``STANDALONE`` runs without replication. ``PRIMARY`` acts as the replication source. ``REPLICA`` connects to a primary. Note: ``STANDALONE`` mode cannot be used with ``REMOTE`` data location type.
     - ``STANDALONE``

   * - primaryDiscovery.host
     - str
     - Hostname or IP address of the primary node. Used by replicas to connect to the primary. Mutually exclusive with ``primaryDiscovery.file``.
     - "" (empty string)

   * - primaryDiscovery.port
     - int
     - Replication port of the primary node.
     - 0

   * - primaryDiscovery.file
     - str
     - Path to a discovery file containing the primary host and port. The file is re-read at the interval specified by ``discoveryFileUpdateIntervalMs``. Mutually exclusive with ``primaryDiscovery.host``.
     - "" (empty string)

   * - dataLocationType
     - enum
     - Where index data is located. ``LOCAL`` means data is on local disk. ``REMOTE`` means data is in external storage (e.g. S3) and must be downloaded on startup.
     - ``LOCAL``

.. list-table:: `Isolated Replica Configuration <https://github.com/Yelp/nrtsearch/blob/master/src/main/java/com/yelp/nrtsearch/server/config/IsolatedReplicaConfig.java>`_ (``isolatedReplicaConfig.*``)
   :widths: 25 10 50 25
   :header-rows: 1

   * - Property
     - Type
     - Description
     - Default

   * - enabled
     - bool
     - Enables the isolated replica feature, which decouples replicas from the primary so they independently poll for new index versions from remote storage.
     - false

   * - pollingIntervalSeconds
     - int
     - Interval in seconds at which the isolated replica polls for new index versions. Must be > 0.
     - 120

   * - freshnessTargetSeconds
     - int
     - Target freshness for replica index data in seconds. A value of 0 means as fresh as possible. Must be >= 0 and <= 86400 (1 day).
     - 0

   * - freshnessTargetOffsetSeconds
     - int
     - Offset applied to the freshness target in seconds. Must be >= 0 and <= 86400 (1 day).
     - 0

