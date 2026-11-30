/*
 * Copyright 2020 Yelp Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.yelp.nrtsearch.server.monitoring;

import io.prometheus.metrics.core.metrics.Counter;
import io.prometheus.metrics.core.metrics.Gauge;
import io.prometheus.metrics.core.metrics.Summary;
import io.prometheus.metrics.model.registry.PrometheusRegistry;

/**
 * Class for managing collection of nrt related metrics. Collects metrics on publishing of new nrt
 * points and pre copying merged segments.
 */
public class NrtMetrics {
  public static final Gauge searcherVersion =
      Gauge.builder()
          .name("nrt_searcher_version")
          .help("Current searcher version.")
          .labelNames("index")
          .build();

  public static final Counter nrtPrimaryPointCount =
      Counter.builder()
          .name("nrt_primary_point_count")
          .help("Number of nrt points created on the primary.")
          .labelNames("index")
          .build();
  public static final Summary nrtPrimaryMergeTime =
      Summary.builder()
          .name("nrt_primary_merge_time_ms")
          .help("Time to copy data for merge (ms).")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index")
          .build();

  public static final Counter nrtPointFailure =
      Counter.builder()
          .name("nrt_point_failure_count")
          .help("Number of failed nrt point copies")
          .labelNames("index")
          .build();
  public static final Counter nrtPointStaleSkip =
      Counter.builder()
          .name("nrt_point_stale_skip_count")
          .help(
              "Number of nrt points skipped by replicas downloading from S3, because the S3 version"
                  + " was not newer than the current or in progress version.")
          .labelNames("index")
          .build();
  public static final Summary nrtPointSize =
      Summary.builder()
          .name("nrt_point_copy_size")
          .help("Data copied for nrt points.")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index")
          .build();
  public static final Summary nrtPointTime =
      Summary.builder()
          .name("nrt_point_copy_time_ms")
          .help("Time to copy data for nrt point (ms).")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index")
          .build();

  public static final Counter nrtMergeFailure =
      Counter.builder()
          .name("nrt_merge_failure_count")
          .help("Number of failed merge copies.")
          .labelNames("index")
          .build();
  public static final Summary nrtMergeSize =
      Summary.builder()
          .name("nrt_merge_copy_size")
          .help("Data copied for merges.")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index")
          .build();
  public static final Summary nrtMergeTime =
      Summary.builder()
          .name("nrt_merge_copy_time_ms")
          .help("Time to copy data for merge (ms).")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index")
          .build();

  public static final Counter nrtMergeCopyStartCount =
      Counter.builder()
          .name("nrt_merge_copy_start_count")
          .help("Number of merge copies started")
          .labelNames("index")
          .build();

  public static final Counter nrtMergeCopyEndCount =
      Counter.builder()
          .name("nrt_merge_copy_end_count")
          .help("Number of merge copies ended")
          .labelNames("index")
          .build();

  public static final Counter nrtAckedCopyMB =
      Counter.builder()
          .name("nrt_acked_copy_mb")
          .help("Total acked data copied.")
          .labelNames("index")
          .build();

  public static final Gauge indexTimestampSec =
      Gauge.builder()
          .name("nrt_index_timestamp_sec")
          .help("Timestamp (epoch seconds) of the current index version.")
          .labelNames("index")
          .build();

  public static final Summary pageCacheSyncTime =
      Summary.builder()
          .name("nrt_page_cache_sync_time_ms")
          .help(
              "Time to write back dirty pages before dropping them from the page cache (ms), per"
                  + " batch of files.")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index", "trigger")
          .build();
  public static final Summary pageCacheDropTime =
      Summary.builder()
          .name("nrt_page_cache_drop_time_ms")
          .help("Time to drop pages from the page cache (ms), per batch of files.")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index", "trigger")
          .build();
  public static final Counter pageCacheEvictRangeBytes =
      Counter.builder()
          .name("nrt_page_cache_evict_range_bytes")
          .help(
              "Bytes in index file ranges dropped from the page cache. Pages in a range that were"
                  + " not resident, or are mapped by a reader, are counted but not dropped.")
          .labelNames("index", "trigger")
          .build();
  public static final Summary pageCachePreloadTime =
      Summary.builder()
          .name("nrt_page_cache_preload_time_ms")
          .help(
              "Time to preload compound file ranges into the page cache (ms), per batch of files.")
          .quantile(0.5, 0.05)
          .quantile(0.95, 0.01)
          .quantile(0.99, 0.01)
          .labelNames("index", "trigger")
          .build();
  public static final Counter pageCachePreloadedBytes =
      Counter.builder()
          .name("nrt_page_cache_preloaded_bytes")
          .help("Bytes of compound file ranges preloaded into the page cache.")
          .labelNames("index", "trigger")
          .build();
  public static final Counter pageCachePreloadFailures =
      Counter.builder()
          .name("nrt_page_cache_preload_failure_count")
          .help("Number of compound files that failed to be preloaded into the page cache.")
          .labelNames("index", "trigger")
          .build();
  public static final Counter pageCacheEvictionFailures =
      Counter.builder()
          .name("nrt_page_cache_eviction_failure_count")
          .help("Number of index files that failed to be dropped from the page cache.")
          .labelNames("index", "trigger")
          .build();

  /**
   * Add all nrt metrics to the collector registry.
   *
   * @param registry collector registry
   */
  public static void register(PrometheusRegistry registry) {
    registry.register(searcherVersion);
    registry.register(nrtPrimaryPointCount);
    registry.register(nrtPrimaryMergeTime);
    registry.register(nrtPointFailure);
    registry.register(nrtPointStaleSkip);
    registry.register(nrtPointSize);
    registry.register(nrtPointTime);
    registry.register(nrtMergeFailure);
    registry.register(nrtMergeSize);
    registry.register(nrtMergeTime);
    registry.register(nrtMergeCopyStartCount);
    registry.register(nrtMergeCopyEndCount);
    registry.register(nrtAckedCopyMB);
    registry.register(indexTimestampSec);
    registry.register(pageCacheSyncTime);
    registry.register(pageCacheDropTime);
    registry.register(pageCacheEvictRangeBytes);
    registry.register(pageCacheEvictionFailures);
    registry.register(pageCachePreloadTime);
    registry.register(pageCachePreloadedBytes);
    registry.register(pageCachePreloadFailures);
  }
}
