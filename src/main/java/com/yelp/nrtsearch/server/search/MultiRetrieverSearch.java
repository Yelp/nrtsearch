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

import static com.yelp.nrtsearch.server.search.KnnUtils.buildAndResolveKnnQuery;

import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.doc.SharedDocContext;
import com.yelp.nrtsearch.server.field.FieldDef;
import com.yelp.nrtsearch.server.grpc.Blender;
import com.yelp.nrtsearch.server.grpc.DeadlineUtils;
import com.yelp.nrtsearch.server.grpc.KnnQuery;
import com.yelp.nrtsearch.server.grpc.ProfileResult;
import com.yelp.nrtsearch.server.grpc.QuerySortField;
import com.yelp.nrtsearch.server.grpc.Retriever;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.TextRetriever;
import com.yelp.nrtsearch.server.grpc.TotalHits;
import com.yelp.nrtsearch.server.handler.SearchHandler;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.monitoring.SearchResponseCollector;
import com.yelp.nrtsearch.server.search.collectors.CollectorCreatorContext;
import com.yelp.nrtsearch.server.search.collectors.DocCollector;
import com.yelp.nrtsearch.server.search.multiretriever.MultiRetrieverContext;
import com.yelp.nrtsearch.server.search.multiretriever.RetrieverContext;
import com.yelp.nrtsearch.server.search.multiretriever.RetrieverQuery;
import com.yelp.nrtsearch.server.search.multiretriever.blender.BlenderCreator;
import com.yelp.nrtsearch.server.search.multiretriever.blender.BlenderOperation;
import com.yelp.nrtsearch.server.search.multiretriever.blender.score.BlendedScoreDoc;
import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;

/**
 * The multi-retriever path of a search: validates the request, builds its retrievers and rewrites
 * their queries, runs and blends them, then runs the aggregations (facets and collectors) against
 * the union query.
 *
 * <p>Holds no state of its own. The shared phases of the handlers are in {@link
 * SearchExecutionUtils}.
 */
public class MultiRetrieverSearch {
  /**
   * Prefix of the keys under which per-retriever scores are put in the shared doc context. For
   * retriever {@code "text"} the key is {@code "retriever_text"}.
   */
  public static final String RETRIEVER_KEY_PREFIX = "retriever_";

  private MultiRetrieverSearch() {}

  /** Return value of {@link #executeMultiRetriever}. */
  public record Result(TopDocs topDocs, boolean hadTimeout, boolean terminatedEarly) {}

  /**
   * Run the recall phase of a multi-retriever search: execute and blend the retrievers, expose the
   * per-retriever scores to the shared doc context, then run the aggregations. Fills the collector
   * results and the timeout flags of the response, and the aggregation profile.
   *
   * @param hitsToLog number of hits to log to account for when sizing the blend window. Normally
   *     {@link SearchContext#getHitsToLog()}, but the query-then-fetch streaming search flow builds
   *     its context with an unbounded logging limit, so it passes the limit from the request
   *     instead.
   * @param handlerName name of the calling handler, for deadline check labels
   * @return blended hits, with the total hits of the aggregation pass if one ran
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
    Result multiRetrieverResult =
        executeMultiRetriever(
            searchContext,
            s.searcher(),
            searchExecutor,
            diagnostics,
            profileResultBuilder,
            hitsToLog,
            handlerName);
    TopDocs hits = multiRetrieverResult.topDocs();

    DeadlineUtils.checkDeadline(
        handlerName + ": post multi-retriever recall", diagnostics, "SEARCH");

    populateRetrieverScores(hits, searchContext.getSharedDocContext());

    // Run aggregations (facets + collectors) against the union query after blending.
    // Note: facet counts reflect the full match set of the union query, not the recalled
    // top-K per retriever. For KNN retrievers this is equivalent (KnnFloatVectorQuery is
    // inherently bounded to k). For text retrievers, counts may include documents beyond
    // the topHits recall window if the underlying query matches more docs than topHits.
    boolean hasFacets = !searchRequest.getFacetsList().isEmpty();
    boolean hasCollectors = searchRequest.getCollectorsCount() > 0;
    boolean hasAggregations = hasFacets || hasCollectors;
    if (hasFacets) {
      SearcherResult searcherResult =
          SearchExecutionUtils.runDrillSidewaysSearch(
              s,
              indexState,
              shardState,
              searchContext,
              searchRequest,
              diagnostics,
              profileResultBuilder,
              hits);
      searchContext
          .getResponseBuilder()
          .putAllCollectorResults(searcherResult.getCollectorResults());
      hits = new TopDocs(searcherResult.getTopDocs().totalHits, hits.scoreDocs);
    } else if (hasCollectors) {
      SearcherResult searcherResult =
          SearchExecutionUtils.executeSearch(s.searcher(), searchContext);
      searchContext
          .getResponseBuilder()
          .putAllCollectorResults(searcherResult.getCollectorResults());
      hits = new TopDocs(searcherResult.getTopDocs().totalHits, hits.scoreDocs);
    }

    searchContext
        .getResponseBuilder()
        .setHitTimeout(
            multiRetrieverResult.hadTimeout() || searchContext.getCollector().hadTimeout());
    searchContext
        .getResponseBuilder()
        .setTerminatedEarly(
            multiRetrieverResult.terminatedEarly()
                || searchContext.getCollector().terminatedEarly());

    if (profileResultBuilder != null && hasAggregations) {
      searchContext
          .getCollector()
          .maybeAddProfiling(
              profileResultBuilder
                  .getMultiRetrieverProfileResultBuilder()
                  .getAggregationProfileResultBuilder());
    }
    return hits;
  }

  /**
   * Write per-retriever scores from blended hits into the shared doc context. For retriever {@code
   * "text"}, the key {@code "retriever_text"} is set on each document's context map, accessible in
   * JS scripts as {@code _shared_retriever_text} and in ScoreScript subclasses via {@code
   * getSharedDocContext().get("retriever_text")}.
   */
  public static void populateRetrieverScores(TopDocs hits, SharedDocContext sharedDocContext) {
    for (ScoreDoc scoreDoc : hits.scoreDocs) {
      if (scoreDoc instanceof BlendedScoreDoc blended) {
        Map<String, Object> ctx = sharedDocContext.getContext(scoreDoc.doc);
        for (Map.Entry<String, ScoreDoc> entry : blended.getScoreDocs().entrySet()) {
          ctx.put(RETRIEVER_KEY_PREFIX + entry.getKey(), (double) entry.getValue().score);
        }
      }
    }
  }

  /**
   * Execute per-retriever searches in parallel, apply optional per-retriever L1 rescoring, then
   * blend the results into a single ranked TopDocs.
   *
   * @param searchExecutor executor to run the per-retriever searches on
   * @param hitsToLog number of hits to log to account for when sizing the blend window. Normally
   *     {@link SearchContext#getHitsToLog()}, but the query-then-fetch streaming search flow builds
   *     its context with an unbounded logging limit, so it passes the limit from the request
   *     instead.
   * @param handlerName name of the calling handler, for deadline check labels
   */
  static Result executeMultiRetriever(
      SearchContext searchContext,
      IndexSearcher searcher,
      ExecutorService searchExecutor,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResultBuilder,
      int hitsToLog,
      String handlerName)
      throws InterruptedException {
    MultiRetrieverContext multiRetrieverContext = searchContext.getMultiRetrieverContext();
    LinkedHashMap<String, RetrieverContext> retrieverContexts =
        new LinkedHashMap<>(multiRetrieverContext.getRetrieverContextMap());

    record RetrieverResult(
        TopDocs topDocs,
        double searchTimeMs,
        double rescoreTimeMs,
        boolean hadTimeout,
        boolean terminatedEarly,
        long finishNanos) {}

    // KNN rewrites were submitted while building the context and already started the clock. For
    // other requests the collection tasks submitted below are the first retriever tasks.
    long retrievalStartNanos =
        multiRetrieverContext.getRetrievalStartNanos().orElseGet(System::nanoTime);

    LinkedHashMap<String, Future<RetrieverResult>> retrieverFutures = new LinkedHashMap<>();
    for (Map.Entry<String, RetrieverContext> entry : retrieverContexts.entrySet()) {
      String name = entry.getKey();
      RetrieverContext retrieverContext = entry.getValue();
      retrieverFutures.put(
          name,
          searchExecutor.submit(
              () -> {
                DocCollector docCollector = retrieverContext.getDocCollector();
                long searchStart = System.nanoTime();
                SearcherResult result =
                    searcher.search(retrieverContext.getQuery(), docCollector.getWrappedManager());
                TopDocs topDocs = result.getTopDocs();
                double searchTimeMs = (System.nanoTime() - searchStart) / 1_000_000.0;

                double rescoreTimeMs = 0;
                if (retrieverContext.getRescoreTask() != null) {
                  long rescoreStart = System.nanoTime();
                  topDocs = retrieverContext.getRescoreTask().rescore(topDocs, searchContext);
                  rescoreTimeMs = (System.nanoTime() - rescoreStart) / 1_000_000.0;
                  topDocs =
                      SearchHandler.getHitsFromOffset(topDocs, 0, retrieverContext.getTopHits());
                }
                return new RetrieverResult(
                    topDocs,
                    searchTimeMs,
                    rescoreTimeMs,
                    docCollector.hadTimeout(),
                    docCollector.terminatedEarly(),
                    System.nanoTime());
              }));
    }

    // Compute the blend window to cover rescorer windows and hits to log.
    // L2 rescorer then trims to the final topHits window.
    int blendTopHits =
        DocCollector.computeNumHitsToCollect(
            searchContext.getStartHit(),
            searchContext.getTopHits(),
            hitsToLog,
            searchContext.getRescorers());

    LinkedHashMap<String, RetrieverResult> retrieverResults = new LinkedHashMap<>();
    boolean anyRetrieverHadTimeout = false;
    boolean anyRetrieverTerminatedEarly = false;
    long retrievalWallNanos = 0;
    for (Map.Entry<String, Future<RetrieverResult>> entry : retrieverFutures.entrySet()) {
      String name = entry.getKey();
      try {
        RetrieverResult result = entry.getValue().get();
        retrieverResults.put(name, result);
        // The wall time ends when the last retriever finished, whatever order it is awaited in
        retrievalWallNanos =
            Math.max(retrievalWallNanos, result.finishNanos() - retrievalStartNanos);
        anyRetrieverHadTimeout |= result.hadTimeout();
        anyRetrieverTerminatedEarly |= result.terminatedEarly();
      } catch (ExecutionException e) {
        Throwable cause = e.getCause() != null ? e.getCause() : e;
        throw new RuntimeException("Retriever '" + name + "' failed: " + cause.getMessage(), cause);
      }
    }

    SearchResponseCollector.updateRetrievalWallTime(
        searchContext.getIndexState().getName(),
        searchContext.getIndexState().getVerboseMetrics(),
        retrievalWallNanos / 1_000_000.0);

    DeadlineUtils.checkDeadline(handlerName + ": post retriever recall", diagnostics, "SEARCH");

    LinkedHashMap<String, TopDocs> retrieverTopDocs = new LinkedHashMap<>();
    retrieverResults.forEach((name, result) -> retrieverTopDocs.put(name, result.topDocs()));

    long blendStartTime = System.nanoTime();
    Blender blender = multiRetrieverContext.getBlender();
    float minScore = blender.hasMinScore() ? blender.getMinScore() : BlenderOperation.NO_MIN_SCORE;
    TopDocs blendedHits =
        multiRetrieverContext
            .getBlenderOperation()
            .blend(retrieverTopDocs, retrieverContexts, 0, blendTopHits, minScore);
    double blenderTimeMs = (System.nanoTime() - blendStartTime) / 1_000_000.0;

    // Populate per-retriever diagnostics
    SearchResponse.Diagnostics.MultiRetrieverDiagnostics.Builder multiRetrieverDiagnosticsBuilder =
        diagnostics.getMultiRetrieverDiagnosticsBuilder();
    for (Map.Entry<String, RetrieverResult> entry : retrieverResults.entrySet()) {
      String name = entry.getKey();
      RetrieverResult retrieverResult = entry.getValue();
      RetrieverContext.RetrieverType type = retrieverContexts.get(name).getRetrieverType();
      org.apache.lucene.search.TotalHits luceneTotalHits = retrieverResult.topDocs().totalHits;
      TotalHits totalHits =
          TotalHits.newBuilder()
              .setRelation(TotalHits.Relation.valueOf(luceneTotalHits.relation().name()))
              .setValue(luceneTotalHits.value())
              .build();
      SearchResponse.Diagnostics.RetrieverDiagnostics.Builder retrieverDiagBuilder;
      if (type == RetrieverContext.RetrieverType.KNN) {
        // Preserve vectorDiagnostics already set by SearchRequestProcessor, then add timing
        retrieverDiagBuilder =
            multiRetrieverDiagnosticsBuilder
                .getRetrieverDiagnosticsOrDefault(
                    name, SearchResponse.Diagnostics.RetrieverDiagnostics.getDefaultInstance())
                .toBuilder()
                .setSearchTimeMs(retrieverResult.searchTimeMs());
      } else {
        retrieverDiagBuilder =
            SearchResponse.Diagnostics.RetrieverDiagnostics.newBuilder()
                .setSearchTimeMs(retrieverResult.searchTimeMs());
      }
      if (retrieverResult.rescoreTimeMs() > 0) {
        retrieverDiagBuilder.setRescoreTimeMs(retrieverResult.rescoreTimeMs());
      }
      retrieverDiagBuilder.setTotalHits(totalHits);
      retrieverDiagBuilder.setHitTimeout(retrieverResult.hadTimeout());
      retrieverDiagBuilder.setTerminatedEarly(retrieverResult.terminatedEarly());
      multiRetrieverDiagnosticsBuilder.putRetrieverDiagnostics(name, retrieverDiagBuilder.build());
    }
    multiRetrieverDiagnosticsBuilder.setBlenderTimeMs(blenderTimeMs);

    // Add per-retriever profiling stats
    if (profileResultBuilder != null) {
      ProfileResult.MultiRetrieverProfileResult.Builder multiRetrieverProfileBuilder =
          profileResultBuilder.getMultiRetrieverProfileResultBuilder();
      for (Map.Entry<String, RetrieverContext> entry : retrieverContexts.entrySet()) {
        String name = entry.getKey();
        ProfileResult.Builder retrieverProfile =
            multiRetrieverProfileBuilder
                .getRetrieverProfileResultsOrDefault(name, ProfileResult.getDefaultInstance())
                .toBuilder();
        entry.getValue().getDocCollector().maybeAddProfiling(retrieverProfile);
        multiRetrieverProfileBuilder.putRetrieverProfileResults(name, retrieverProfile.build());
      }
    }

    return new Result(blendedHits, anyRetrieverHadTimeout, anyRetrieverTerminatedEarly);
  }

  /**
   * Check that the request can be run as a multi-retriever request.
   *
   * @throws IllegalArgumentException if the request has settings that are not supported together
   *     with retrievers
   */
  static void validate(SearchRequest searchRequest) {
    if (searchRequest.getMultiRetriever().getRetrieversList().isEmpty()) {
      throw new IllegalArgumentException("MultiRetriever request must have at least one retriever");
    }
    if (searchRequest.hasQuery()) {
      throw new IllegalArgumentException(
          "Query should not be set along with a MultiRetriever request");
    }
    if (!searchRequest.getQueryText().isEmpty()) {
      throw new IllegalArgumentException(
          "QueryText should not be set along with a MultiRetriever request");
    }
    if (searchRequest.getKnnCount() != 0) {
      throw new IllegalArgumentException(
          "Knn Query should not be set along with a MultiRetriever request");
    }
    if (searchRequest.hasQuerySort()) {
      throw new IllegalArgumentException("QuerySort is not supported with MultiRetriever requests");
    }
    Blender blender = searchRequest.getMultiRetriever().getBlender();
    if (blender.hasMinScore()) {
      if (blender.getMinScore() < 0) {
        throw new IllegalArgumentException("Blender min_score must be a non-negative number");
      }
      // Scoreless raw merge assigns score 0 to every hit, so a threshold is meaningless there.
      if (blender.getBlenderTypeCase() == Blender.BlenderTypeCase.SCORELESSRAWMERGE) {
        throw new IllegalArgumentException(
            "Blender min_score is not supported with scorelessRawMerge blender");
      }
    }
  }

  /**
   * Build every retriever of the request and rewrite its query.
   *
   * @return context holding every retriever, with its rewritten query set
   */
  static MultiRetrieverContext buildMultiRetrieverContext(
      SearchRequest searchRequest,
      IndexState indexState,
      ShardState shardState,
      SearcherAndTaxonomy searcherAndTaxonomy,
      Map<String, FieldDef> queryFields,
      DocLookup docLookup,
      SharedDocContext sharedDocContext,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResult)
      throws IOException {
    ExecutorService retrieverExecutor = indexState.getGlobalState().getRetrieverExecutor();
    boolean doProfile = profileResult != null;
    MultiRetrieverContext.Builder multiRetrieverContextBuilder = MultiRetrieverContext.newBuilder();
    ProfileResult.MultiRetrieverProfileResult.Builder multiRetrieverProfileResult =
        doProfile ? ProfileResult.MultiRetrieverProfileResult.newBuilder() : null;
    SearchResponse.Diagnostics.MultiRetrieverDiagnostics.Builder multiRetrieverDiagnostics =
        SearchResponse.Diagnostics.MultiRetrieverDiagnostics.newBuilder();

    // Submit all KNN rewrites upfront so they run in parallel while text retrievers are processed
    IndexSearcher searcher = searcherAndTaxonomy.searcher();
    Map<String, Future<KnnUtils.KnnResolveResult>> knnFutures = new HashMap<>();
    // The retrieval clock starts when the first retriever task is submitted, which is here if there
    // is a KNN retriever. Otherwise the first collection task starts it in executeMultiRetriever.
    OptionalLong retrievalStartNanos = OptionalLong.empty();
    for (Retriever retriever : searchRequest.getMultiRetriever().getRetrieversList()) {
      if (retriever.getRetrieverTypeCase() == Retriever.RetrieverTypeCase.KNNRETRIEVER) {
        if (retrievalStartNanos.isEmpty()) {
          retrievalStartNanos = OptionalLong.of(System.nanoTime());
        }
        KnnQuery knnQuery = retriever.getKnnRetriever().getKnnQuery();
        knnFutures.put(
            retriever.getName(),
            retrieverExecutor.submit(
                () -> buildAndResolveKnnQuery(knnQuery, indexState, searcher)));
      }
    }

    for (Retriever retriever : searchRequest.getMultiRetriever().getRetrieversList()) {
      RetrieverQuery retrieverQuery;
      int topHits;
      ProfileResult.Builder retrieverProfileResult = doProfile ? ProfileResult.newBuilder() : null;
      RetrieverContext.Builder retrieverContextBuilder =
          RetrieverContext.newBuilder(retriever.getName()).boost(retriever.getBoost());

      switch (retriever.getRetrieverTypeCase()) {
        case TEXTRETRIEVER -> {
          retrieverContextBuilder.retrieverType(RetrieverContext.RetrieverType.TEXT);
          TextRetriever textRetriever = retriever.getTextRetriever();
          String nestedQueryPath =
              textRetriever.getQueryNestedPath().isEmpty()
                  ? IndexState.resolveQueryNestedPath("", docLookup)
                  : IndexState.resolveQueryNestedPath(
                      textRetriever.getQueryNestedPath(), docLookup);
          retrieverQuery =
              new RetrieverQuery(
                  SearchRequestProcessor.extractQuery(
                      indexState,
                      "",
                      textRetriever.getQuery(),
                      nestedQueryPath,
                      docLookup,
                      sharedDocContext));
          Query rewritten = retrieverQuery.rewrite(searcher);
          if (doProfile) {
            retrieverProfileResult.setParsedQuery(retrieverQuery.getParsedQuery().toString());
            retrieverProfileResult.setRewrittenQuery(rewritten.toString());
          }
          if (textRetriever.getTopHits() <= 0) {
            throw new IllegalArgumentException("TextRetriever topHits must be > 0");
          }
          topHits = textRetriever.getTopHits();
        }
        case KNNRETRIEVER -> {
          retrieverContextBuilder.retrieverType(RetrieverContext.RetrieverType.KNN);
          KnnUtils.KnnResolveResult result;
          try {
            result = knnFutures.get(retriever.getName()).get();
          } catch (ExecutionException | InterruptedException e) {
            throw new IOException(
                "KNN retriever '" + retriever.getName() + "' failed to execute: " + e.getMessage(),
                e);
          }
          retrieverQuery = result.retrieverQuery();
          multiRetrieverDiagnostics.putRetrieverDiagnostics(
              retriever.getName(),
              SearchResponse.Diagnostics.RetrieverDiagnostics.newBuilder()
                  .setVectorDiagnostics(result.vectorDiagnostics())
                  .build());
          topHits = retriever.getKnnRetriever().getKnnQuery().getK();
        }
        default ->
            throw new IllegalArgumentException(
                "Unsupported Retriever Type: " + retriever.getRetrieverTypeCase());
      }

      retrieverContextBuilder.retrieverQuery(retrieverQuery).topHits(topHits);
      int numHitsToCollect = computeRetrieverNumHitsToCollect(topHits, retriever);
      if (retriever.hasRescorer()) {
        retrieverContextBuilder.rescoreTask(
            SearchRequestProcessor.buildRescoreTask(
                indexState,
                searcher,
                retriever.getRescorer(),
                retriever.getName() + "_rescorer",
                sharedDocContext));
      }

      CollectorCreatorContext.Builder collectorContextBuilder =
          CollectorCreatorContext.newBuilder(indexState)
              .withDisallowPartialResults(searchRequest.getDisallowPartialResults())
              .withQueryFields(queryFields)
              .withSearcherAndTaxonomy(searcherAndTaxonomy)
              .withShardState(shardState)
              .withNumHitsToCollect(numHitsToCollect)
              .withTerminateAfterMaxRecallCount(searchRequest.getTerminateAfterMaxRecallCount())
              .withTimeoutSec(searchRequest.getTimeoutSec())
              .withTimeoutCheckEvery(searchRequest.getTimeoutCheckEvery())
              .withTerminateAfter(searchRequest.getTerminateAfter())
              .withProfile(searchRequest.getProfile());
      if (retriever.hasSortedFields()
          && !retriever.getSortedFields().getSortedFieldsList().isEmpty()) {
        collectorContextBuilder.withQuerySort(
            QuerySortField.newBuilder().setFields(retriever.getSortedFields()).build());
      }
      CollectorCreatorContext collectorCreatorContext = collectorContextBuilder.build();

      retrieverContextBuilder.docCollector(
          SearchRequestProcessor.buildDocCollector(collectorCreatorContext));
      multiRetrieverContextBuilder.addRetrieverContext(retrieverContextBuilder.build());
      if (doProfile) {
        multiRetrieverProfileResult.putRetrieverProfileResults(
            retriever.getName(), retrieverProfileResult.build());
      }
    }
    Blender blenderProto = searchRequest.getMultiRetriever().getBlender();
    BlenderOperation blenderOperation =
        BlenderCreator.getInstance().getBlenderOperation(blenderProto);
    multiRetrieverContextBuilder.blenderOperation(blenderOperation).blender(blenderProto);
    retrievalStartNanos.ifPresent(multiRetrieverContextBuilder::retrievalStartNanos);
    MultiRetrieverContext multiRetrieverContext = multiRetrieverContextBuilder.build();
    diagnostics.setMultiRetrieverDiagnostics(multiRetrieverDiagnostics);
    if (doProfile) {
      profileResult.setMultiRetrieverProfileResult(multiRetrieverProfileResult.build());
    }
    return multiRetrieverContext;
  }

  static int computeRetrieverNumHitsToCollect(int topHits, Retriever retriever) {
    if (retriever.hasRescorer()) {
      int windowSize = retriever.getRescorer().getWindowSize();
      if (windowSize > topHits) {
        return windowSize;
      }
    }
    return topHits;
  }
}
