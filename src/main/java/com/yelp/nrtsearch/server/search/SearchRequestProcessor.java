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
package com.yelp.nrtsearch.server.search;

import static com.yelp.nrtsearch.server.search.KnnUtils.buildKnnQuery;
import static com.yelp.nrtsearch.server.search.KnnUtils.resolveKnnQueryAndBoost;

import com.google.common.base.Suppliers;
import com.yelp.nrtsearch.server.doc.DefaultSharedDocContext;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.doc.SharedDocContext;
import com.yelp.nrtsearch.server.field.FieldDef;
import com.yelp.nrtsearch.server.field.IndexableFieldDef;
import com.yelp.nrtsearch.server.field.ObjectFieldDef;
import com.yelp.nrtsearch.server.field.RuntimeFieldDef;
import com.yelp.nrtsearch.server.field.VirtualFieldDef;
import com.yelp.nrtsearch.server.grpc.*;
import com.yelp.nrtsearch.server.grpc.QueryRescorer;
import com.yelp.nrtsearch.server.grpc.Rescorer;
import com.yelp.nrtsearch.server.highlights.HighlightFetchTask;
import com.yelp.nrtsearch.server.highlights.HighlighterService;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.innerhit.InnerHitContext;
import com.yelp.nrtsearch.server.innerhit.InnerHitContext.InnerHitContextBuilder;
import com.yelp.nrtsearch.server.innerhit.InnerHitFetchTask;
import com.yelp.nrtsearch.server.logging.HitsLoggerFetchTask;
import com.yelp.nrtsearch.server.query.QueryContext;
import com.yelp.nrtsearch.server.query.QueryNodeMapper;
import com.yelp.nrtsearch.server.rescore.QueryRescore;
import com.yelp.nrtsearch.server.rescore.RescoreOperation;
import com.yelp.nrtsearch.server.rescore.RescoreTask;
import com.yelp.nrtsearch.server.rescore.RescorerCreator;
import com.yelp.nrtsearch.server.rescore.ScriptRescore;
import com.yelp.nrtsearch.server.script.RuntimeScript;
import com.yelp.nrtsearch.server.script.ScoreScript;
import com.yelp.nrtsearch.server.script.ScriptFactoryContext;
import com.yelp.nrtsearch.server.script.ScriptService;
import com.yelp.nrtsearch.server.search.collectors.AdditionalCollectorManager;
import com.yelp.nrtsearch.server.search.collectors.CollectorCreator;
import com.yelp.nrtsearch.server.search.collectors.CollectorCreatorContext;
import com.yelp.nrtsearch.server.search.collectors.DocCollector;
import com.yelp.nrtsearch.server.search.collectors.HitCountCollector;
import com.yelp.nrtsearch.server.search.collectors.MyTopSuggestDocsCollector;
import com.yelp.nrtsearch.server.search.collectors.RelevanceCollector;
import com.yelp.nrtsearch.server.search.collectors.SortFieldCollector;
import com.yelp.nrtsearch.server.search.multiretriever.MultiRetrieverContext;
import com.yelp.nrtsearch.server.utils.ScriptParamsUtils;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.queryparser.classic.MultiFieldQueryParser;
import org.apache.lucene.queryparser.classic.QueryParserBase;
import org.apache.lucene.queryparser.simple.SimpleQueryParser;
import org.apache.lucene.search.*;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.util.QueryBuilder;

/**
 * Class to process a {@link SearchRequest} grpc message into the data structures required for
 * search. Produces a {@link SearchContext} usable to perform search operations.
 */
public class SearchRequestProcessor {
  /**
   * By default we count hits accurately up to 1000. This makes sure that we don't spend most time
   * on computing hit counts
   */
  public static final int TOTAL_HITS_THRESHOLD = 1000;

  public static final String WILDCARD = "*";

  private static final QueryNodeMapper QUERY_NODE_MAPPER = QueryNodeMapper.getInstance();

  private SearchRequestProcessor() {}

  /**
   * Create a {@link SearchContext} representing the given {@link SearchRequest} and index/searcher
   * state.
   *
   * @param searchRequest grpc request message
   * @param indexState index state
   * @param shardState shard state
   * @param searcherAndTaxonomy index searcher
   * @param profileResult container message for returned debug info
   * @return context info needed to execute the search query
   * @throws IOException if query rewrite fails
   */
  public static SearchContext buildContextForRequest(
      SearchRequest searchRequest,
      IndexState indexState,
      ShardState shardState,
      SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResult,
      boolean warming)
      throws IOException {
    return buildContextForRequest(
        searchRequest,
        indexState,
        shardState,
        searcherAndTaxonomy,
        diagnostics,
        profileResult,
        warming,
        false);
  }

  /**
   * Create a {@link SearchContext} representing the given {@link SearchRequest} and index/searcher
   * state.
   *
   * @param searchRequest grpc request message
   * @param indexState index state
   * @param shardState shard state
   * @param searcherAndTaxonomy index searcher
   * @param profileResult container message for returned debug info
   * @param warming set to true if the index is being warmed
   * @param logAllFetchedHits if true, and the request enables logging, the {@link
   *     HitsLoggerFetchTask} is built with a hits to log limit of {@link Integer#MAX_VALUE} so that
   *     it logs every hit it is given instead of the top {@link
   *     com.yelp.nrtsearch.server.grpc.LoggingHits#getHitsToLog()} of them. Used by the
   *     query-then-fetch streaming search flow, which selects the documents to log from a ranking
   *     merged across all shards, one this shard's local hits to log limit would cut arbitrarily.
   *     The limit still applies to the number of hits collected, and a limit of 0 still disables
   *     logging.
   * @return context info needed to execute the search query
   * @throws IOException if query rewrite fails
   */
  public static SearchContext buildContextForRequest(
      SearchRequest searchRequest,
      IndexState indexState,
      ShardState shardState,
      SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResult,
      boolean warming,
      boolean logAllFetchedHits)
      throws IOException {

    SearchContext.Builder contextBuilder = SearchContext.newBuilder();
    ContextBuildInputs inputs =
        setUpContextBuildInputs(
            contextBuilder,
            searchRequest,
            indexState,
            shardState,
            searcherAndTaxonomy,
            diagnostics,
            profileResult,
            logAllFetchedHits,
            warming);
    // The two kinds of request are built by separate paths. Each decides when to run the steps it
    // shares with the other, such as buildCollector and buildFetchTasksAndRescorers.
    if (searchRequest.hasMultiRetriever()) {
      return buildMultiRetrieverRequestContext(contextBuilder, inputs);
    }
    return buildPlainRequestContext(contextBuilder, inputs);
  }

  /**
   * Inputs for building a {@link SearchContext} in {@link SearchRequestProcessor}: the request, the
   * index and searcher it runs against, the output containers, and the field lookups that every
   * build path uses. Nothing in it depends on the query of the request. It only exists while the
   * context is being built and is not used by the search handlers.
   *
   * @param logAllFetchedHits see {@link SearchRequestProcessor#buildContextForRequest}
   * @param queryFields fields usable by the query, including the request virtual and runtime fields
   * @param rootQueryNestedPath nested path that the root query is applied to
   */
  private record ContextBuildInputs(
      SearchRequest searchRequest,
      IndexState indexState,
      ShardState shardState,
      SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResult,
      boolean logAllFetchedHits,
      Map<String, FieldDef> queryFields,
      DocLookup docLookup,
      String rootQueryNestedPath,
      SharedDocContext sharedDocContext) {}

  /**
   * Set the parts of the context that only depend on the request and the searcher, not on the
   * query, and collect what the rest of the build needs into a {@link ContextBuildInputs}.
   */
  private static ContextBuildInputs setUpContextBuildInputs(
      SearchContext.Builder contextBuilder,
      SearchRequest searchRequest,
      IndexState indexState,
      ShardState shardState,
      SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy,
      SearchResponse.Diagnostics.Builder diagnostics,
      ProfileResult.Builder profileResult,
      boolean logAllFetchedHits,
      boolean warming) {
    SearchResponse.Builder responseBuilder = SearchResponse.newBuilder();
    SharedDocContext sharedDocContext = new DefaultSharedDocContext();

    contextBuilder
        .setIndexState(indexState)
        .setShardState(shardState)
        .setSearcherAndTaxonomy(searcherAndTaxonomy)
        .setResponseBuilder(responseBuilder)
        .setSharedDocContext(sharedDocContext)
        .setTimestampSec(System.currentTimeMillis() / 1000)
        .setStartHit(searchRequest.getStartHit())
        .setTopHits(searchRequest.getTopHits())
        .setExplain(searchRequest.getExplain())
        .setWarming(warming);

    BitSetProducer parentBitSetProducer = null;
    Function<String, BitSetProducer> childPathFilterLookup = null;

    if (indexState.hasNestedChildFields()) {
      parentBitSetProducer = indexState.getParentBitSetProducer();

      Map<String, Query> userChildFilters = parseChildFilters(searchRequest, indexState);

      Map<String, BitSetProducer> perRequestFilterCache = new ConcurrentHashMap<>();

      final SearcherTaxonomyManager.SearcherAndTaxonomy finalSearcherAndTaxonomy =
          searcherAndTaxonomy;

      childPathFilterLookup =
          (fieldName) -> {
            String nestedPath = IndexState.getFieldBaseNestedPath(fieldName, indexState);
            if (nestedPath == null) {
              return null;
            }
            return perRequestFilterCache.computeIfAbsent(
                nestedPath,
                path -> {
                  Query userFilter = userChildFilters.get(path);
                  if (userFilter != null) {
                    try {
                      Query pathQuery =
                          QueryNodeMapper.getInstance().getNestedPathQuery(indexState, path);
                      Query combined =
                          new BooleanQuery.Builder()
                              .add(pathQuery, BooleanClause.Occur.FILTER)
                              .add(userFilter, BooleanClause.Occur.FILTER)
                              .build();
                      combined = finalSearcherAndTaxonomy.searcher().rewrite(combined);
                      return new QueryBitSetProducer(combined);
                    } catch (IOException e) {
                      throw new RuntimeException(
                          "Failed to build child path filter for: " + path, e);
                    }
                  }
                  return indexState.getPathBitSetProducer(path);
                });
          };
    }

    // We do this to make the searcher available to scripting engines, by adding it to the
    // DocLookup. It would be better to change the script factory interface to take a
    // context object containing these objects separately. We should consider making
    // these changes in a future minor version.
    DocLookup indexLookupWithSearcher =
        new DocLookup(
            indexState::getField,
            () -> indexState.getAllFields().keySet(),
            searcherAndTaxonomy,
            parentBitSetProducer,
            childPathFilterLookup);

    Map<String, FieldDef> queryVirtualFields =
        getVirtualFields(indexLookupWithSearcher, searchRequest, sharedDocContext);
    Map<String, FieldDef> queryRuntimeFields =
        getRuntimeFields(indexLookupWithSearcher, searchRequest);

    Map<String, FieldDef> queryFields = new HashMap<>(queryVirtualFields);

    addToQueryFields(queryFields, queryRuntimeFields);
    addIndexFields(indexState, queryFields);
    contextBuilder.setQueryFields(Collections.unmodifiableMap(queryFields));

    Map<String, FieldDef> retrieveFields =
        getRetrieveFields(searchRequest.getRetrieveFieldsList(), queryFields);
    contextBuilder.setRetrieveFields(Collections.unmodifiableMap(retrieveFields));

    DocLookup docLookup =
        new DocLookup(
            queryFields::get,
            queryFields::keySet,
            searcherAndTaxonomy,
            parentBitSetProducer,
            childPathFilterLookup);
    contextBuilder.setDocLookup(docLookup);
    String rootQueryNestedPath =
        IndexState.resolveQueryNestedPath(searchRequest.getQueryNestedPath(), docLookup);
    contextBuilder.setQueryNestedPath(rootQueryNestedPath);

    return new ContextBuildInputs(
        searchRequest,
        indexState,
        shardState,
        searcherAndTaxonomy,
        diagnostics,
        profileResult,
        logAllFetchedHits,
        queryFields,
        docLookup,
        rootQueryNestedPath,
        sharedDocContext);
  }

  /**
   * Build the context of a request without retrievers. The query is parsed, rewritten and combined
   * with the legacy knn queries before the context is built.
   */
  private static SearchContext buildPlainRequestContext(
      SearchContext.Builder contextBuilder, ContextBuildInputs inputs) throws IOException {
    Query query = buildPlainQuery(inputs);
    contextBuilder.setCollector(buildCollector(inputs, false));
    Supplier<Query> finalQuery = () -> query;
    contextBuilder.setFinalQuery(finalQuery);
    buildFetchTasksAndRescorers(contextBuilder, inputs, finalQuery);
    return buildContext(contextBuilder);
  }

  /**
   * Build the context of a multi-retriever request. The retriever queries are parsed here and
   * rewritten later, by the task of each retriever when the retrievers run. The final query is the
   * union of their rewritten queries, built on first read after blending. The collector only
   * aggregates: ranking is done by the blender.
   */
  private static SearchContext buildMultiRetrieverRequestContext(
      SearchContext.Builder contextBuilder, ContextBuildInputs inputs) throws IOException {
    MultiRetrieverSearch.validate(inputs.searchRequest());
    MultiRetrieverContext multiRetrieverContext =
        MultiRetrieverSearch.buildMultiRetrieverContext(
            inputs.searchRequest(),
            inputs.indexState(),
            inputs.shardState(),
            inputs.searcherAndTaxonomy(),
            inputs.queryFields(),
            inputs.docLookup(),
            inputs.sharedDocContext(),
            inputs.profileResult());
    contextBuilder.setMultiRetrieverContext(multiRetrieverContext);
    contextBuilder.setCollector(buildCollector(inputs, true));
    // The final query is the union of the retrievers' rewritten queries. It is built on first
    // read, which is after blending. Nothing here reads it. memoize does not cache a failed read,
    // so the union is only fixed once every retriever has its final state.
    Supplier<Query> finalQuery = Suppliers.memoize(multiRetrieverContext::unionRewrittenQueries);
    contextBuilder.setFinalQuery(finalQuery);
    buildFetchTasksAndRescorers(contextBuilder, inputs, finalQuery);
    return buildContext(contextBuilder);
  }

  /**
   * Parse and rewrite the query of a request without retrievers, and combine it with the legacy knn
   * queries.
   */
  private static Query buildPlainQuery(ContextBuildInputs inputs) throws IOException {
    SearchRequest searchRequest = inputs.searchRequest();
    IndexState indexState = inputs.indexState();
    SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy = inputs.searcherAndTaxonomy();
    SearchResponse.Diagnostics.Builder diagnostics = inputs.diagnostics();
    ProfileResult.Builder profileResult = inputs.profileResult();
    DocLookup docLookup = inputs.docLookup();
    SharedDocContext sharedDocContext = inputs.sharedDocContext();
    String rootQueryNestedPath = inputs.rootQueryNestedPath();
    Query query =
        extractQuery(
            indexState,
            searchRequest.getQueryText(),
            searchRequest.getQuery(),
            rootQueryNestedPath,
            docLookup,
            sharedDocContext);

    if (profileResult != null) {
      profileResult.setParsedQuery(query.toString());
    }

    query = searcherAndTaxonomy.searcher().rewrite(query);
    if (profileResult != null) {
      profileResult.setRewrittenQuery(query.toString());
    }

    // build and execute vector queries and combine results with main query
    if (!searchRequest.getKnnList().isEmpty()) {
      List<Query> knnQueries = new ArrayList<>();
      List<Float> knnBoosts = new ArrayList<>();
      for (KnnQuery knnQuery : searchRequest.getKnnList()) {
        knnQueries.add(buildKnnQuery(knnQuery, indexState));
        knnBoosts.add(knnQuery.getBoost() > 0 ? knnQuery.getBoost() : 1.0f);
      }

      BooleanQuery.Builder queryBuilder = new BooleanQuery.Builder();
      // Add main query if specified, otherwise this is a pure vector search
      if (!searchRequest.getQueryText().isEmpty() || searchRequest.hasQuery()) {
        queryBuilder.add(query, BooleanClause.Occur.SHOULD);
      }

      // Add vector query results
      for (int i = 0; i < knnQueries.size(); ++i) {
        SearchResponse.Diagnostics.VectorDiagnostics.Builder vectorDiagnostics =
            SearchResponse.Diagnostics.VectorDiagnostics.newBuilder();
        Query resolvedKnnQuery =
            resolveKnnQueryAndBoost(
                knnQueries.get(i),
                knnBoosts.get(i),
                searcherAndTaxonomy.searcher(),
                vectorDiagnostics);
        diagnostics.addVectorDiagnostics(vectorDiagnostics);
        queryBuilder.add(resolvedKnnQuery, BooleanClause.Occur.SHOULD);
      }
      query = queryBuilder.build();
    }
    return query;
  }

  /**
   * Build the collector of the context.
   *
   * @param aggregationOnly if true the collector only aggregates and collects no hits, as when the
   *     hits are ranked by the blender
   */
  private static DocCollector buildCollector(ContextBuildInputs inputs, boolean aggregationOnly) {
    CollectorCreatorContext.Builder collectorContextBuilder =
        CollectorCreatorContext.newBuilder(inputs.indexState())
            .withShardState(inputs.shardState())
            .withQueryFields(inputs.queryFields())
            .withSearcherAndTaxonomy(inputs.searcherAndTaxonomy())
            .withRequest(inputs.searchRequest());
    if (aggregationOnly) {
      collectorContextBuilder.withNumHitsToCollect(0);
    }
    return buildDocCollector(collectorContextBuilder.build());
  }

  /** Build the context, and give its collector access to it. */
  private static SearchContext buildContext(SearchContext.Builder contextBuilder) {
    SearchContext searchContext = contextBuilder.build(true);
    // Give underlying collectors access to the search context
    searchContext.getCollector().setSearchContext(searchContext);
    return searchContext;
  }

  /**
   * Set the fetch tasks, the rescorers and the extra context. None of them reads the final query
   * while the context is built: the highlight task only holds the supplier, and reads it when a
   * highlighter needs it, which is after blending for multi-retriever requests.
   */
  private static void buildFetchTasksAndRescorers(
      SearchContext.Builder contextBuilder, ContextBuildInputs inputs, Supplier<Query> finalQuery)
      throws IOException {
    SearchRequest searchRequest = inputs.searchRequest();
    IndexState indexState = inputs.indexState();

    Highlight highlight = searchRequest.getHighlight();
    HighlightFetchTask highlightFetchTask = null;
    if (!highlight.getFieldsList().isEmpty()) {
      highlightFetchTask =
          new HighlightFetchTask(
              indexState, finalQuery, HighlighterService.getInstance(), highlight);
    }

    HitsLoggerFetchTask hitsLoggerFetchTask = null;
    if (searchRequest.hasLoggingHits()) {
      LoggingHits loggingHits = searchRequest.getLoggingHits();
      if (inputs.logAllFetchedHits() && loggingHits.getHitsToLog() > 0) {
        loggingHits = loggingHits.toBuilder().setHitsToLog(Integer.MAX_VALUE).build();
      }
      hitsLoggerFetchTask = new HitsLoggerFetchTask(loggingHits);
    }

    List<InnerHitFetchTask> innerHitFetchTasks = null;
    if (searchRequest.getInnerHitsCount() > 0) {
      innerHitFetchTasks = new ArrayList<>(searchRequest.getInnerHitsCount());
      for (Entry<String, InnerHit> entry : searchRequest.getInnerHitsMap().entrySet()) {
        innerHitFetchTasks.add(
            new InnerHitFetchTask(
                buildInnerHitContext(
                    indexState,
                    inputs.shardState(),
                    inputs.queryFields(),
                    inputs.searcherAndTaxonomy(),
                    inputs.rootQueryNestedPath(),
                    entry.getKey(),
                    entry.getValue(),
                    searchRequest.getExplain(),
                    inputs.docLookup())));
      }
    }

    // Top-level rescorers are applied post-blending for multi-retriever requests
    // Each retriever has an optional L1 rescorer before blending
    contextBuilder.setRescorers(
        getRescorers(
            indexState,
            inputs.searcherAndTaxonomy().searcher(),
            searchRequest.getRescorersList(),
            inputs.sharedDocContext()));

    contextBuilder.setFetchTasks(
        new FetchTasks(
            searchRequest.getFetchTasksList(),
            highlightFetchTask,
            innerHitFetchTasks,
            hitsLoggerFetchTask));
    contextBuilder.setExtraContext(new ConcurrentHashMap<>());
  }

  /**
   * Parses any virtualFields, which define dynamic (expression) fields for this one request.
   *
   * @throws IllegalArgumentException if there are multiple virtual fields with the same name
   */
  private static Map<String, FieldDef> getVirtualFields(
      DocLookup docLookup, SearchRequest searchRequest, SharedDocContext sharedDocContext) {
    if (searchRequest.getVirtualFieldsList().isEmpty()) {
      return new HashMap<>();
    }

    Map<String, FieldDef> virtualFields = new HashMap<>();
    for (VirtualField vf : searchRequest.getVirtualFieldsList()) {
      if (virtualFields.containsKey(vf.getName())) {
        throw new IllegalArgumentException(
            "Multiple definitions of Virtual field: " + vf.getName());
      }
      ScoreScript.Factory factory =
          ScriptService.getInstance().compile(vf.getScript(), ScoreScript.CONTEXT);
      Map<String, Object> params = ScriptParamsUtils.decodeParams(vf.getScript().getParamsMap());
      FieldDef virtualField =
          new VirtualFieldDef(
              vf.getName(),
              factory.newFactory(
                  ScriptFactoryContext.builder(params, docLookup)
                      .sharedDocContext(sharedDocContext)
                      .build()));
      virtualFields.put(vf.getName(), virtualField);
    }
    return virtualFields;
  }

  /**
   * Parses any runtimeFields, which define dynamic (expression) fields for this one request.
   *
   * @throws IllegalArgumentException if there are multiple runtime fields with the same name
   */
  private static Map<String, FieldDef> getRuntimeFields(
      DocLookup docLookup, SearchRequest searchRequest) {
    if (searchRequest.getRuntimeFieldsList().isEmpty()) {
      return Map.of();
    }

    Map<String, FieldDef> runtimeFields = new HashMap<>();
    for (RuntimeField vf : searchRequest.getRuntimeFieldsList()) {
      if (runtimeFields.containsKey(vf.getName())) {
        throw new IllegalArgumentException(
            "Multiple definitions of runtime field: " + vf.getName());
      }
      RuntimeScript.Factory factory =
          ScriptService.getInstance().compile(vf.getScript(), RuntimeScript.CONTEXT);
      Map<String, Object> params = ScriptParamsUtils.decodeParams(vf.getScript().getParamsMap());
      RuntimeScript.SegmentFactory segmentFactory = factory.newFactory(params, docLookup);
      FieldDef runtimeField = new RuntimeFieldDef(vf.getName(), segmentFactory);
      runtimeFields.put(vf.getName(), runtimeField);
    }
    return runtimeFields;
  }

  /**
   * Get map of fields that need to be retrieved for the given request. Also used to resolve the
   * intermediate field list of a query-then-fetch stream, which is filled on the ranking phase
   * response instead of the final one.
   *
   * @param fieldList fields to retrieve
   * @param queryFields all valid fields for this query
   * @return map of all fields to retrieve
   * @throws IllegalArgumentException if a field does not exist, or is not retrievable
   */
  public static Map<String, FieldDef> getRetrieveFields(
      List<String> fieldList, Map<String, FieldDef> queryFields) {
    Map<String, FieldDef> retrieveFields = new HashMap<>();
    if (fieldList.size() == 1 && fieldList.get(0).equals(WILDCARD)) {
      for (Entry<String, FieldDef> entry : queryFields.entrySet()) {
        if (isRetrievable(entry.getValue())) {
          retrieveFields.put(entry.getKey(), entry.getValue());
        }
      }
      return retrieveFields;
    }
    for (String field : fieldList) {
      FieldDef fieldDef = queryFields.get(field);
      if (fieldDef == null) {
        throw new IllegalArgumentException("RetrieveFields: " + field + " does not exist");
      }
      if (!isRetrievable(fieldDef)) {
        throw new IllegalArgumentException(
            "RetrieveFields: "
                + field
                + " is not retrievable, must be stored"
                + " or have doc values enabled");
      }
      retrieveFields.put(field, fieldDef);
    }
    return retrieveFields;
  }

  /**
   * Add index fields to given query fields map.
   *
   * @param queryFields mutable current map of query fields
   * @param otherFields fields to add to query fields
   * @throws IllegalArgumentException if any index field already exists
   */
  private static void addToQueryFields(
      Map<String, FieldDef> queryFields, Map<String, FieldDef> otherFields) {
    for (String key : otherFields.keySet()) {
      FieldDef current = queryFields.put(key, otherFields.get(key));
      if (current != null) {
        throw new IllegalArgumentException("QueryFields: " + key + " specified multiple times");
      }
    }
  }

  /**
   * Add index fields to given query fields map.
   *
   * @param indexState state for query index
   * @param queryFields mutable current map of query fields
   * @throws IllegalArgumentException if any index field already exists
   */
  private static void addIndexFields(IndexState indexState, Map<String, FieldDef> queryFields) {
    for (Map.Entry<String, FieldDef> entry : indexState.getAllFields().entrySet()) {
      FieldDef current = queryFields.put(entry.getKey(), entry.getValue());
      if (current != null) {
        throw new IllegalArgumentException(
            "QueryFields: " + entry.getKey() + " specified multiple times");
      }
    }
  }

  /** If a field's value can be retrieved */
  private static boolean isRetrievable(FieldDef fieldDef) {
    if (fieldDef instanceof VirtualFieldDef || fieldDef instanceof RuntimeFieldDef) {
      return true;
    }
    if (fieldDef instanceof IndexableFieldDef) {
      IndexableFieldDef indexableFieldDef = (IndexableFieldDef) fieldDef;
      return indexableFieldDef.hasDocValues() || indexableFieldDef.isStored();
    }
    return false;
  }

  /**
   * Get the lucene {@link Query} represented by this request.
   *
   * @param state index state
   * @param queryText query in text
   * @param query query in query objects
   * @param queryNestedPath queryNestedPath to query nested fields directly
   * @return lucene query
   */
  static Query extractQuery(
      IndexState state,
      String queryText,
      com.yelp.nrtsearch.server.grpc.Query query,
      String queryNestedPath,
      DocLookup docLookup,
      SharedDocContext sharedDocContext) {
    Query q;
    if (!queryText.isEmpty()) {
      QueryBuilder queryParser = createQueryParser(state, null);

      try {
        q = parseQuery(queryParser, queryText);
      } catch (Exception e) {
        throw new IllegalArgumentException(
            String.format("could not parse queryText: %s", queryText));
      }
    } else {
      QueryContext queryContext =
          new QueryContext(docLookup, state.getGlobalState(), sharedDocContext);
      q = QUERY_NODE_MAPPER.getQuery(query, queryContext);
    }

    if (state.hasNestedChildFields()) {
      return QUERY_NODE_MAPPER.applyQueryNestedPath(q, state, queryNestedPath);
    }
    return q;
  }

  /** If field is non-null it overrides any specified defaultField. */
  private static QueryBuilder createQueryParser(IndexState state, String field) {
    // TODO: Support "queryParser" field provided by user e.g.
    // MultiFieldQueryParser,
    // SimpleQueryParser, classic
    List<String> fields;
    if (field != null) {
      fields = Collections.singletonList(field);
    } else {
      // Default to MultiFieldQueryParser over all indexed fields:
      fields = state.getIndexedAnalyzedFields();
    }
    return new MultiFieldQueryParser(fields.toArray(new String[0]), state.searchAnalyzer);
  }

  /** Build lucene {@link Query} from text expression */
  private static Query parseQuery(QueryBuilder qp, String text)
      throws org.apache.lucene.queryparser.classic.ParseException {
    if (qp instanceof QueryParserBase) {
      return ((QueryParserBase) qp).parse(text);
    } else {
      return ((SimpleQueryParser) qp).parse(text);
    }
  }

  /**
   * Build {@link DocCollector} to provide the {@link org.apache.lucene.search.CollectorManager} for
   * collecting hits for this query.
   *
   * @return collector
   */
  static DocCollector buildDocCollector(CollectorCreatorContext collectorCreatorContext) {
    List<AdditionalCollectorManager<? extends Collector, ? extends CollectorResult>>
        additionalCollectors =
            collectorCreatorContext.getCollectors().entrySet().stream()
                .map(
                    e ->
                        CollectorCreator.getInstance()
                            .createCollectorManager(
                                collectorCreatorContext, e.getKey(), e.getValue()))
                .collect(Collectors.toList());

    DocCollector docCollector;
    int numHitsToCollect = collectorCreatorContext.getNumHitsToCollect();
    // If we don't need hits, just count recalled docs
    if (numHitsToCollect == 0) {
      docCollector = new HitCountCollector(collectorCreatorContext, additionalCollectors);
    } else if (collectorCreatorContext.getQuery() != null
        && collectorCreatorContext.getQuery().hasCompletionQuery()) {
      docCollector = new MyTopSuggestDocsCollector(collectorCreatorContext, additionalCollectors);
    } else if (collectorCreatorContext.getQuerySort() != null
        && !collectorCreatorContext.getQuerySort().getFields().getSortedFieldsList().isEmpty()) {
      docCollector = new SortFieldCollector(collectorCreatorContext, additionalCollectors);
    } else {
      docCollector = new RelevanceCollector(collectorCreatorContext, additionalCollectors);
    }
    return docCollector;
  }

  /** Builds a single RescoreTask from a Rescorer proto. */
  static RescoreTask buildRescoreTask(
      IndexState indexState,
      IndexSearcher searcher,
      Rescorer rescorer,
      String defaultRescorerName,
      SharedDocContext sharedDocContext)
      throws IOException {
    String rescorerName = rescorer.getName();
    RescoreOperation rescoreOperation;

    if (rescorer.hasQueryRescorer()) {
      QueryRescorer queryRescorer = rescorer.getQueryRescorer();
      QueryContext queryContext =
          new QueryContext(indexState.docLookup, indexState.getGlobalState(), sharedDocContext);
      Query query = QUERY_NODE_MAPPER.getQuery(queryRescorer.getRescoreQuery(), queryContext);
      query = searcher.rewrite(query);

      rescoreOperation =
          QueryRescore.newBuilder()
              .setQuery(query)
              .setQueryWeight(queryRescorer.getQueryWeight())
              .setRescoreQueryWeight(queryRescorer.getRescoreQueryWeight())
              .build();
    } else if (rescorer.hasPluginRescorer()) {
      PluginRescorer plugin = rescorer.getPluginRescorer();
      rescoreOperation = RescorerCreator.getInstance().createRescorer(plugin);
    } else if (rescorer.hasScriptRescorer()) {
      com.yelp.nrtsearch.server.grpc.Script script = rescorer.getScriptRescorer().getScript();
      ScoreScript.Factory factory =
          ScriptService.getInstance().compile(script, ScoreScript.CONTEXT);
      Map<String, Object> params = ScriptParamsUtils.decodeParams(script.getParamsMap());
      DocLookup docLookup = indexState.docLookup;
      ScriptFactoryContext scriptFactoryContext =
          ScriptFactoryContext.builder(params, docLookup)
              .sharedDocContext(sharedDocContext)
              .build();
      rescoreOperation = new ScriptRescore(factory, scriptFactoryContext);
    } else {
      throw new IllegalArgumentException(
          "Rescorer should define one of: QueryRescorer, PluginRescorer, ScriptRescorer");
    }

    return RescoreTask.newBuilder()
        .setRescoreOperation(rescoreOperation)
        .setWindowSize(rescorer.getWindowSize())
        .setName(
            rescorerName != null && !rescorerName.isEmpty() ? rescorerName : defaultRescorerName)
        .build();
  }

  /** Parses rescorers defined in this search request. */
  private static List<RescoreTask> getRescorers(
      IndexState indexState,
      IndexSearcher searcher,
      List<Rescorer> rescorerList,
      SharedDocContext sharedDocContext)
      throws IOException {
    List<RescoreTask> rescorers = new ArrayList<>();
    for (int i = 0; i < rescorerList.size(); ++i) {
      rescorers.add(
          buildRescoreTask(
              indexState,
              searcher,
              rescorerList.get(i),
              String.format("rescorer_%d", i),
              sharedDocContext));
    }
    return rescorers;
  }

  /** build the {@link InnerHitContext}. */
  private static InnerHitContext buildInnerHitContext(
      IndexState indexState,
      ShardState shardState,
      Map<String, FieldDef> queryFields,
      SearcherAndTaxonomy searcherAndTaxonomy,
      String parentQueryNestedPath,
      String innerHitName,
      InnerHit innerHit,
      boolean explain,
      DocLookup docLookup) {
    // Do not apply nestedPath here. This is query is used to create a shared
    // weight.
    Query childQuery =
        extractQuery(indexState, "", innerHit.getInnerQuery(), null, docLookup, null);
    return InnerHitContextBuilder.Builder()
        .withInnerHitName(innerHitName)
        .withQuery(childQuery)
        .withParentQueryNestedPath(parentQueryNestedPath)
        .withQueryNestedPath(innerHit.getQueryNestedPath())
        .withStartHit(innerHit.getStartHit())
        .withTopHits(innerHit.getTopHits())
        .withIndexState(indexState)
        .withShardState(shardState)
        .withSearcherAndTaxonomy(searcherAndTaxonomy)
        .withRetrieveFields(getRetrieveFields(innerHit.getRetrieveFieldsList(), queryFields))
        .withQueryFields(queryFields)
        .withQuerySort(innerHit.hasQuerySort() ? innerHit.getQuerySort() : null)
        .withHighlightFetchTask(
            innerHit.hasHighlight()
                ? new HighlightFetchTask(
                    indexState,
                    childQuery,
                    HighlighterService.getInstance(),
                    innerHit.getHighlight())
                : null)
        .withExplain(explain)
        .build(true);
  }

  private static Map<String, Query> parseChildFilters(
      SearchRequest searchRequest, IndexState indexState) {
    if (searchRequest.getChildFiltersList().isEmpty()) {
      return Map.of();
    }

    Map<String, Query> userChildFilters = new HashMap<>();
    for (ChildFilter childFilter : searchRequest.getChildFiltersList()) {
      String path = childFilter.getPath();
      if (path.isEmpty()) {
        throw new IllegalArgumentException("ChildFilter path must not be empty");
      }
      if (!childFilter.hasFilter()) {
        throw new IllegalArgumentException(
            "ChildFilter must have a filter query for path: " + path);
      }

      FieldDef fieldDef = indexState.getField(path);
      if (!(fieldDef instanceof ObjectFieldDef objectFieldDef) || !objectFieldDef.isNestedDoc()) {
        throw new IllegalArgumentException(
            "ChildFilter path must be a nested object field: " + path);
      }

      if (userChildFilters.containsKey(path)) {
        throw new IllegalArgumentException("Duplicate ChildFilter for path: " + path);
      }

      Query filterQuery = QUERY_NODE_MAPPER.getQuery(childFilter.getFilter(), indexState);
      userChildFilters.put(path, filterQuery);
    }
    return userChildFilters;
  }
}
