/*
 * Copyright 2026 Yelp Inc.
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
package com.yelp.nrtsearch.server.search;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.MoreExecutors;
import com.yelp.nrtsearch.server.facet.DrillSidewaysImpl;
import com.yelp.nrtsearch.server.facet.FacetTopDocs;
import com.yelp.nrtsearch.server.grpc.DeadlineUtils;
import com.yelp.nrtsearch.server.grpc.FacetResult;
import com.yelp.nrtsearch.server.grpc.ProfileResult;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.CompositeFieldValue;
import com.yelp.nrtsearch.server.grpc.TotalHits;
import com.yelp.nrtsearch.server.handler.SearchHandler;
import com.yelp.nrtsearch.server.handler.stream.SearchStreamHandler;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.rescore.RescoreTask;
import com.yelp.nrtsearch.server.search.SearchCutoffWrapper.CollectionTimeoutException;
import com.yelp.nrtsearch.server.search.multiretriever.blender.score.BlendedScoreDoc;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import org.apache.lucene.facet.DrillDownQuery;
import org.apache.lucene.facet.DrillSideways;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;

/**
 * Steps of a search request that are shared by the unary {@link SearchHandler} and the streaming
 * {@link SearchStreamHandler}: running the query, running facets, blending multi-retriever results,
 * writing hits to the response, and fetching field values.
 *
 * <p>These operate on a {@link SearchContext} and hold no state of their own, so a handler can run
 * them without holding a reference to another handler.
 */
public class SearchExecutionUtils {
  private static final ExecutorService DIRECT_EXECUTOR = MoreExecutors.newDirectExecutorService();

  private SearchExecutionUtils() {}

  /**
   * Runs {@link org.apache.lucene.search.IndexSearcher#search} against the search context query and
   * collector, unwrapping any {@link CollectionTimeoutException} from the call stack.
   */
  public static SearcherResult executeSearch(IndexSearcher searcher, SearchContext searchContext)
      throws IOException {
    try {
      return searcher.search(
          searchContext.getQuery(), searchContext.getCollector().getWrappedManager());
    } catch (RuntimeException e) {
      CollectionTimeoutException timeoutException = findTimeoutException(e);
      if (timeoutException != null) {
        throw new CollectionTimeoutException(timeoutException.getMessage(), e);
      }
      throw e;
    }
  }

  /**
   * Builds a {@link DrillSidewaysImpl}, executes the search, writes facet results to the response
   * builder, and returns the {@link SearcherResult} from the drill sideways pass.
   *
   * @param profileResultBuilder if not null, the drill down query is reported in it. It is built
   *     here, from the final query, so for a multi retriever request this is after blending.
   * @param topDocsForSample top docs to use for {@link FacetTopDocs#facetTopDocsSample}. Pass the
   *     pre-blended hits for multi-retriever queries (where ranking is already determined), or
   *     {@code null} to use the top docs produced by this search (single-retriever path).
   */
  public static SearcherResult runDrillSidewaysSearch(
      SearcherTaxonomyManager.SearcherAndTaxonomy s,
      IndexState indexState,
      ShardState shardState,
      SearchContext searchContext,
      SearchRequest searchRequest,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResultBuilder,
      TopDocs topDocsForSample)
      throws IOException {
    DrillDownQuery ddq = new DrillDownQuery(indexState.getFacetsConfig(), searchContext.getQuery());
    if (profileResultBuilder != null) {
      profileResultBuilder.setDrillDownQuery(ddq.toString());
    }
    List<FacetResult> grpcFacetResults = new ArrayList<>();
    // Run the drill sideways search on the direct executor to run subtasks in the
    // current (grpc) thread. If we use the search thread pool for this, it can cause a
    // deadlock trying to execute the dependent parallel search tasks. Since we do not
    // currently add additional drill down definitions, there will only be one drill
    // sideways task per query.
    DrillSideways drillS =
        new DrillSidewaysImpl(
            s.searcher(),
            indexState.getFacetsConfig(),
            s.taxonomyReader(),
            searchRequest.getFacetsList(),
            s,
            indexState,
            shardState,
            searchContext.getQueryFields(),
            grpcFacetResults,
            DIRECT_EXECUTOR,
            diagnostics);
    DrillSideways.ConcurrentDrillSidewaysResult<SearcherResult> drillResult;
    try {
      drillResult = drillS.search(ddq, searchContext.getCollector().getWrappedManager());
    } catch (RuntimeException e) {
      // DrillSideways wraps exceptions in a few layers; unwrap timeouts so the top-level
      // exception type is consistent with the non-facets path.
      CollectionTimeoutException timeoutException = findTimeoutException(e);
      if (timeoutException != null) {
        throw new CollectionTimeoutException(timeoutException.getMessage(), e);
      }
      throw e;
    }
    SearcherResult searcherResult = drillResult.collectorResult;
    searchContext.getResponseBuilder().addAllFacetResult(grpcFacetResults);
    searchContext
        .getResponseBuilder()
        .addAllFacetResult(
            FacetTopDocs.facetTopDocsSample(
                topDocsForSample != null ? topDocsForSample : searcherResult.getTopDocs(),
                searchRequest.getFacetsList(),
                indexState,
                s.searcher(),
                diagnostics));
    return searcherResult;
  }

  /**
   * Run the recall phase of a search: find the top hits and run the aggregations (facets and
   * collectors), filling the collector results and the timeout flags of the response. Dispatches
   * between the multi-retriever recall and the plain query recall, which are separate paths.
   *
   * @param hitsToLog number of hits to log to account for when sizing a multi-retriever blend
   *     window. See {@link MultiRetrieverSearch#recall}.
   * @param handlerName name of the calling handler, for deadline check labels
   * @return hits found by the recall phase
   */
  public static TopDocs recall(
      SearchContext searchContext,
      SearcherTaxonomyManager.SearcherAndTaxonomy s,
      IndexState indexState,
      ShardState shardState,
      SearchRequest searchRequest,
      ExecutorService searchExecutor,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResultBuilder,
      int hitsToLog,
      String handlerName)
      throws IOException, InterruptedException {
    long searchStartTime = System.nanoTime();

    boolean multiRetriever = searchContext.getMultiRetrieverContext() != null;
    TopDocs hits;
    if (multiRetriever) {
      hits =
          MultiRetrieverSearch.recall(
              searchContext,
              s,
              indexState,
              shardState,
              searchRequest,
              searchExecutor,
              diagnostics,
              profileResultBuilder,
              hitsToLog,
              handlerName);
    } else {
      hits =
          executeQueryRecall(
              searchContext,
              s,
              indexState,
              shardState,
              searchRequest,
              diagnostics,
              profileResultBuilder);
    }

    diagnostics.setFirstPassSearchTimeMs(((System.nanoTime() - searchStartTime) / 1000000.0));

    DeadlineUtils.checkDeadline(handlerName + ": post recall", diagnostics, "SEARCH");

    if (profileResultBuilder != null && !multiRetriever) {
      searchContext.getCollector().maybeAddProfiling(profileResultBuilder);
    }
    return hits;
  }

  /** Recall for a request without retrievers: run the context query with the context collector. */
  private static TopDocs executeQueryRecall(
      SearchContext searchContext,
      SearcherTaxonomyManager.SearcherAndTaxonomy s,
      IndexState indexState,
      ShardState shardState,
      SearchRequest searchRequest,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResultBuilder)
      throws IOException {
    SearcherResult searcherResult;
    if (!searchRequest.getFacetsList().isEmpty()) {
      searcherResult =
          runDrillSidewaysSearch(
              s,
              indexState,
              shardState,
              searchContext,
              searchRequest,
              diagnostics,
              profileResultBuilder,
              null);
    } else {
      searcherResult = executeSearch(s.searcher(), searchContext);
    }
    searchContext.getResponseBuilder().putAllCollectorResults(searcherResult.getCollectorResults());
    searchContext.getResponseBuilder().setHitTimeout(searchContext.getCollector().hadTimeout());
    searchContext
        .getResponseBuilder()
        .setTerminatedEarly(searchContext.getCollector().terminatedEarly());
    return searcherResult.getTopDocs();
  }

  /**
   * Apply the top level rescorers of the search context to the hits, in order, recording the time
   * each took in the diagnostics.
   *
   * @param handlerName name of the calling handler, for deadline check labels
   * @return rescored hits, or the given hits if there are no rescorers
   */
  public static TopDocs rescore(
      SearchContext searchContext,
      TopDocs hits,
      SearchResponse.Diagnostics.Builder diagnostics,
      String handlerName)
      throws IOException {
    if (searchContext.getRescorers().isEmpty()) {
      return hits;
    }
    long rescoreStartTime = System.nanoTime();
    for (RescoreTask rescorer : searchContext.getRescorers()) {
      long startNS = System.nanoTime();
      hits = rescorer.rescore(hits, searchContext);
      long endNS = System.nanoTime();
      diagnostics.putRescorersTimeMs(rescorer.getName(), (endNS - startNS) / 1000000.0);
      DeadlineUtils.checkDeadline(
          handlerName + ": post " + rescorer.getName(), diagnostics, "SEARCH");
    }
    diagnostics.setRescoreTimeMs(((System.nanoTime() - rescoreStartTime) / 1000000.0));
    return hits;
  }

  /**
   * Add {@link com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.Builder}s to the context {@link
   * SearchResponse.Builder} for each of the query hits. Populate the builders with the lucene doc
   * id and ranking info.
   *
   * @param context search context
   * @param hits hits from query
   */
  public static void setResponseHits(SearchContext context, TopDocs hits) {
    TotalHits totalHits =
        TotalHits.newBuilder()
            .setRelation(TotalHits.Relation.valueOf(hits.totalHits.relation().name()))
            .setValue(hits.totalHits.value())
            .build();
    context.getResponseBuilder().setTotalHits(totalHits);
    for (int hitIndex = 0; hitIndex < hits.scoreDocs.length; hitIndex++) {
      var hitResponse = context.getResponseBuilder().addHitsBuilder();
      ScoreDoc hit = hits.scoreDocs[hitIndex];
      hitResponse.setLuceneDocId(hit.doc);
      if (context.getMultiRetrieverContext() != null) {
        // Expose per-retriever scores.
        if (!Float.isNaN(hit.score)) {
          hitResponse.setScore(hit.score);
        }
        if (hit instanceof BlendedScoreDoc blendedHit) {
          for (Map.Entry<String, ScoreDoc> entry : blendedHit.getScoreDocs().entrySet()) {
            if (!Float.isNaN(entry.getValue().score)) {
              hitResponse.putRetrieverScores(entry.getKey(), entry.getValue().score);
            }
          }
        }
      } else {
        context.getCollector().fillHitRanking(hitResponse, hit);
      }
    }
  }

  /**
   * Fetch/compute field values for the top hits. This operation may be done in parallel, based on
   * the setting for the fetch thread pool. In addition to filling hit fields, any query {@link
   * FetchTasks.FetchTask}s are executed.
   *
   * @param searchContext search parameters
   * @throws IOException on error reading index data
   * @throws ExecutionException on error when performing parallel fetch
   * @throws InterruptedException if parallel fetch is interrupted
   */
  public static void fetchFields(SearchContext searchContext)
      throws IOException, ExecutionException, InterruptedException {
    fetchFields(searchContext, false);
  }

  /**
   * Fetch/compute field values for the top hits. This operation may be done in parallel, based on
   * the setting for the fetch thread pool. In addition to filling hit fields, any query {@link
   * FetchTasks.FetchTask}s are executed.
   *
   * @param searchContext search parameters
   * @param skipLogging if true, do not run the {@link
   *     com.yelp.nrtsearch.server.logging.HitsLoggerFetchTask} for the fetched hits. Used by the
   *     query-then-fetch streaming search flow, which fetches the union of the documents to return
   *     and the documents to log, and then logs the requested subset of them itself.
   * @throws IOException on error reading index data
   * @throws ExecutionException on error when performing parallel fetch
   * @throws InterruptedException if parallel fetch is interrupted
   */
  public static void fetchFields(SearchContext searchContext, boolean skipLogging)
      throws IOException, ExecutionException, InterruptedException {
    if (searchContext.getResponseBuilder().getHitsBuilderList().isEmpty()) {
      // call log even when there is no hits.
      // HitsLogger implementation should decide what to log or not when there is no hits.
      if (!skipLogging && searchContext.getFetchTasks().getHitsLoggerFetchTask() != null) {
        searchContext
            .getFetchTasks()
            .getHitsLoggerFetchTask()
            .processAllHits(searchContext, Collections.emptyList());
      }
      return;
    }

    // sort hits by lucene doc id
    List<Hit.Builder> hitBuilders =
        new ArrayList<>(searchContext.getResponseBuilder().getHitsBuilderList());
    hitBuilders.sort(Comparator.comparing(Hit.Builder::getLuceneDocId));

    IndexState.ParallelFetchConfig parallelFetchConfig =
        searchContext.getIndexState().getParallelFetchConfig();

    if (parallelFetchConfig.parallelFetchByField()
        && parallelFetchConfig.maxParallelism() > 1
        && searchContext.getRetrieveFields().keySet().size()
            > parallelFetchConfig.parallelFetchChunkSize()) {
      // Fetch fields in parallel

      List<LeafReaderContext> leaves =
          searchContext.getSearcherAndTaxonomy().searcher().getIndexReader().leaves();
      List<LeafReaderContext> hitIdToLeaves = new ArrayList<>();
      for (int hitIndex = 0; hitIndex < hitBuilders.size(); ++hitIndex) {
        var hitResponse = hitBuilders.get(hitIndex);
        LeafReaderContext leaf =
            leaves.get(ReaderUtil.subIndex(hitResponse.getLuceneDocId(), leaves));
        hitIdToLeaves.add(hitIndex, leaf);
      }
      List<String> fields = new ArrayList<>(searchContext.getRetrieveFields().keySet());

      // parallelism is min of maxParallelism and fields.size() / parallelFetchChunkSize
      // round up
      int parallelism =
          Math.min(
              parallelFetchConfig.maxParallelism(),
              (fields.size() + parallelFetchConfig.parallelFetchChunkSize() - 1)
                  / parallelFetchConfig.parallelFetchChunkSize());
      List<List<String>> fieldsChunks =
          Lists.partition(fields, (fields.size() + parallelism - 1) / parallelism);
      List<Future<List<Map<String, CompositeFieldValue>>>> futures = new ArrayList<>();

      // Only parallel by fields here, which should work well for doc values and virtual fields
      // For row based stored fields, we should do it by hit id.
      // Stored fields are not widely used for NRTSearch (not recommended for memory usage)
      for (List<String> fieldsChunk : fieldsChunks) {
        futures.add(
            parallelFetchConfig
                .fetchExecutor()
                .submit(
                    new SearchHandler.FillFieldsTask(
                        searchContext.getSearcherAndTaxonomy().searcher(),
                        hitIdToLeaves,
                        hitBuilders,
                        fieldsChunk,
                        searchContext)));
      }
      for (Future<List<Map<String, CompositeFieldValue>>> future : futures) {
        List<Map<String, CompositeFieldValue>> values = future.get();
        for (int hitIndex = 0; hitIndex < hitBuilders.size(); ++hitIndex) {
          var hitResponse = hitBuilders.get(hitIndex);
          hitResponse.putAllFields(values.get(hitIndex));
        }
      }

      // execute per hit fetch tasks
      for (int hitIndex = 0; hitIndex < hitBuilders.size(); ++hitIndex) {
        var hitResponse = hitBuilders.get(hitIndex);
        LeafReaderContext leaf = hitIdToLeaves.get(hitIndex);
        if (searchContext.isExplain()) {
          hitResponse.setExplain(
              searchContext
                  .getSearcherAndTaxonomy()
                  .searcher()
                  .explain(searchContext.getQuery(), hitResponse.getLuceneDocId())
                  .toString());
        }
        searchContext.getFetchTasks().processHit(searchContext, leaf, hitResponse);
      }
    } else if (!parallelFetchConfig.parallelFetchByField()
        && parallelFetchConfig.maxParallelism() > 1
        && hitBuilders.size() > parallelFetchConfig.parallelFetchChunkSize()) {
      // Fetch docs in parallel

      // parallelism is min of maxParallelism and hitsBuilder.size() / parallelFetchChunkSize
      // round up
      int parallelism =
          Math.min(
              parallelFetchConfig.maxParallelism(),
              (hitBuilders.size() + parallelFetchConfig.parallelFetchChunkSize() - 1)
                  / parallelFetchConfig.parallelFetchChunkSize());
      List<List<Hit.Builder>> docChunks =
          Lists.partition(hitBuilders, (hitBuilders.size() + parallelism - 1) / parallelism);

      // process each document chunk in parallel
      List<Future<?>> futures = new ArrayList<>();
      for (List<Hit.Builder> docChunk : docChunks) {
        futures.add(
            parallelFetchConfig
                .fetchExecutor()
                .submit(
                    new SearchHandler.FillDocsTask(
                        searchContext, docChunk, searchContext.getQuery())));
      }
      for (Future<?> future : futures) {
        future.get();
      }
      // no need to run the per hit fetch tasks here, since they were done in the FillDocsTask
    } else {
      // single threaded fetch
      SearchHandler.FillDocsTask fillDocsTask =
          new SearchHandler.FillDocsTask(searchContext, hitBuilders, searchContext.getQuery());
      fillDocsTask.run();
    }

    // execute all hits fetch tasks
    searchContext
        .getFetchTasks()
        .processAllHits(
            searchContext, searchContext.getResponseBuilder().getHitsBuilderList(), skipLogging);
  }

  /**
   * Find an instance of {@link CollectionTimeoutException} in the cause path of an exception.
   *
   * @return found exception instance or null
   */
  private static CollectionTimeoutException findTimeoutException(Throwable e) {
    if (e instanceof CollectionTimeoutException) {
      return (CollectionTimeoutException) e;
    }
    if (e.getCause() != null) {
      return findTimeoutException(e.getCause());
    }
    return null;
  }
}
