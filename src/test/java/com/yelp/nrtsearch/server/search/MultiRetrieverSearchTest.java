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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.google.protobuf.BoolValue;
import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.Blender;
import com.yelp.nrtsearch.server.grpc.BooleanClause;
import com.yelp.nrtsearch.server.grpc.BooleanQuery;
import com.yelp.nrtsearch.server.grpc.Collector;
import com.yelp.nrtsearch.server.grpc.Facet;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.FunctionFilterQuery;
import com.yelp.nrtsearch.server.grpc.FunctionScoreQuery;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.KnnQuery;
import com.yelp.nrtsearch.server.grpc.KnnRetriever;
import com.yelp.nrtsearch.server.grpc.LiveSettingsV2Request;
import com.yelp.nrtsearch.server.grpc.MatchQuery;
import com.yelp.nrtsearch.server.grpc.MultiRetrieverRequest;
import com.yelp.nrtsearch.server.grpc.ProfileResult;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.QueryRescorer;
import com.yelp.nrtsearch.server.grpc.QuerySortField;
import com.yelp.nrtsearch.server.grpc.Rescorer;
import com.yelp.nrtsearch.server.grpc.Retriever;
import com.yelp.nrtsearch.server.grpc.ScorelessRawMergeBlender;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.grpc.SortFields;
import com.yelp.nrtsearch.server.grpc.SortType;
import com.yelp.nrtsearch.server.grpc.TermsCollector;
import com.yelp.nrtsearch.server.grpc.TextRetriever;
import com.yelp.nrtsearch.server.grpc.TotalHits;
import com.yelp.nrtsearch.server.grpc.VirtualField;
import com.yelp.nrtsearch.server.grpc.WeightedRrfBlender;
import com.yelp.nrtsearch.server.grpc.WeightedScoreOrderBlender;
import com.yelp.nrtsearch.server.monitoring.SearchResponseCollector;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.ScriptPlugin;
import com.yelp.nrtsearch.server.script.ScoreScript;
import com.yelp.nrtsearch.server.script.ScriptContext;
import com.yelp.nrtsearch.server.script.ScriptEngine;
import com.yelp.nrtsearch.server.script.ScriptFactoryContext;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.DoubleValues;
import org.junit.Test;

public class MultiRetrieverSearchTest extends ServerTestCase {

  private static final double SCORE_DELTA = 1e-5;
  // Max RRF score a doc can get from a single retriever with k=60: 1/(60+1)
  private static final double RRF_RANK1_K60 = 1.0 / 61.0;

  /** Above any single-retriever RRF score (max 1/61) and below any two-retriever score. */
  private static final float RRF_TWO_RETRIEVER_MIN_SCORE = 0.02f;

  private static final long KNN_FILTER_SLEEP_MS = 100;

  @Override
  protected String getExtraConfig() {
    // The overlap test needs the retriever pool to run two tasks at once, whatever the CPU count of
    // the host
    return String.join("\n", "threadPoolConfiguration:", "  retriever:", "    maxThreads: 4");
  }

  @Override
  protected List<Plugin> getPlugins(com.yelp.nrtsearch.server.config.NrtsearchConfig config) {
    return Collections.singletonList(new SlowFilterPlugin());
  }

  /** Provides a filter script that sleeps once per segment, to slow down a kNN rewrite. */
  static class SlowFilterPlugin extends Plugin implements ScriptPlugin {
    @Override
    public Iterable<ScriptEngine> getScriptEngines(List<ScriptContext<?>> contexts) {
      return List.of(new SlowFilterEngine(), new FailingFilterEngine());
    }
  }

  static class SlowFilterEngine implements ScriptEngine {
    @Override
    public String getLang() {
      return "slow_filter";
    }

    @Override
    public <T> T compile(String source, ScriptContext<T> context) {
      ScoreScript.Factory factory = SlowFilterFactory::new;
      return context.factoryClazz.cast(factory);
    }
  }

  static class SlowFilterFactory extends ScoreScript.SegmentFactory {
    private final ScriptFactoryContext factoryContext;

    SlowFilterFactory(ScriptFactoryContext factoryContext) {
      super(factoryContext);
      this.factoryContext = factoryContext;
    }

    @Override
    public boolean needs_score() {
      return false;
    }

    @Override
    public DoubleValues newInstance(LeafReaderContext ctx, DoubleValues scores) {
      try {
        Thread.sleep(KNN_FILTER_SLEEP_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new RuntimeException(e);
      }
      return new ScoreScript(factoryContext, ctx, scores) {
        @Override
        public double execute() {
          return 1.0;
        }
      };
    }
  }

  /** Provides a filter and score script that always fails, to fail a retriever. */
  static class FailingFilterEngine implements ScriptEngine {
    @Override
    public String getLang() {
      return "failing_filter";
    }

    @Override
    public <T> T compile(String source, ScriptContext<T> context) {
      ScoreScript.Factory factory =
          factoryContext -> new FailingFilterFactory(factoryContext, source);
      return context.factoryClazz.cast(factory);
    }
  }

  static class FailingFilterFactory extends ScoreScript.SegmentFactory {
    private final String source;

    FailingFilterFactory(ScriptFactoryContext factoryContext, String source) {
      super(factoryContext);
      this.source = source;
    }

    @Override
    public boolean needs_score() {
      return false;
    }

    @Override
    public DoubleValues newInstance(LeafReaderContext ctx, DoubleValues scores) {
      if ("status".equals(source)) {
        throw Status.INVALID_ARGUMENT.withDescription("injected status").asRuntimeException();
      }
      throw new IllegalStateException("injected failure");
    }
  }

  @Override
  public FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/search/registerFieldsMultiRetriever.json");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();
    for (int i = 1; i <= 10; i++) {
      docs.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields("id", MultiValuedField.newBuilder().addValue(String.valueOf(i)).build())
              .putFields(
                  "doc_id", MultiValuedField.newBuilder().addValue(String.valueOf(i)).build())
              .putFields(
                  "text_field",
                  MultiValuedField.newBuilder().addValue("test document " + i).build())
              .putFields(
                  "vector_field",
                  MultiValuedField.newBuilder()
                      .addValue(String.format("[%f, %f, %f]", i * 0.1f, i * 0.2f, i * 0.3f))
                      .build())
              .putFields(
                  "category", MultiValuedField.newBuilder().addValue(i <= 5 ? "a" : "b").build())
              .putFields(
                  "int_field", MultiValuedField.newBuilder().addValue(String.valueOf(i)).build())
              .build());
    }
    addDocuments(docs.stream());
  }

  private SearchRequest.Builder baseRequest() {
    return SearchRequest.newBuilder()
        .setIndexName(DEFAULT_TEST_INDEX)
        .setStartHit(0)
        .setTopHits(10);
  }

  private Retriever textRetriever(int topHits) {
    return Retriever.newBuilder()
        .setName("text")
        .setTextRetriever(
            TextRetriever.newBuilder()
                .setQuery(
                    Query.newBuilder()
                        .setMatchQuery(
                            MatchQuery.newBuilder().setField("text_field").setQuery("test").build())
                        .build())
                .setTopHits(topHits)
                .build())
        .build();
  }

  private Retriever knnRetriever(int k) {
    return Retriever.newBuilder()
        .setName("knn")
        .setKnnRetriever(
            KnnRetriever.newBuilder()
                .setKnnQuery(
                    KnnQuery.newBuilder()
                        .setField("vector_field")
                        .addAllQueryVector(List.of(0.1f, 0.2f, 0.3f))
                        .setNumCandidates(10)
                        .setK(k)
                        .build())
                .build())
        .build();
  }

  /** Two-retriever (text + KNN, k=10) request with WeightedRRF blending at rankConstant=60. */
  private MultiRetrieverRequest twoRetrieverRrf() {
    return MultiRetrieverRequest.newBuilder()
        .addRetrievers(textRetriever(10))
        .addRetrievers(knnRetriever(10))
        .setBlender(
            Blender.newBuilder()
                .setWeightedRrf(WeightedRrfBlender.newBuilder().setRankConstant(60).build())
                .build())
        .build();
  }

  /** Text (10 hits) + KNN (k=5) with WeightedRRF at rankConstant=60 and the given min_score. */
  private MultiRetrieverRequest twoRetrieverRrfWithMinScore(float minScore) {
    return MultiRetrieverRequest.newBuilder()
        .addRetrievers(textRetriever(10))
        .addRetrievers(knnRetriever(5))
        .setBlender(
            Blender.newBuilder()
                .setWeightedRrf(WeightedRrfBlender.newBuilder().setRankConstant(60).build())
                .setMinScore(minScore)
                .build())
        .build();
  }

  /** Facet over the "category" field, returning up to {@code topN} labels. */
  private static Facet categoryFacet(int topN) {
    return Facet.newBuilder().setName("category_facet").setDim("category").setTopN(topN).build();
  }

  /** Terms collector over the "category" field returning up to {@code size} buckets. */
  private static Collector categoryTermsCollector(int size) {
    return Collector.newBuilder()
        .setTerms(TermsCollector.newBuilder().setField("category").setSize(size).build())
        .build();
  }

  /**
   * Rescorer that replaces every hit's score with {@code constant} (queryWeight=0 drops original).
   */
  private static Rescorer constantScoreRescorer(double constant, int windowSize, String name) {
    return Rescorer.newBuilder()
        .setName(name)
        .setWindowSize(windowSize)
        .setQueryRescorer(
            QueryRescorer.newBuilder()
                .setQueryWeight(0.0f)
                .setRescoreQueryWeight(1.0f)
                .setRescoreQuery(
                    Query.newBuilder()
                        .setFunctionScoreQuery(
                            FunctionScoreQuery.newBuilder()
                                .setScript(
                                    Script.newBuilder()
                                        .setLang("js")
                                        .setSource(String.valueOf(constant))))
                        .build()))
        .build();
  }

  @SuppressWarnings("ResultOfMethodCallIgnored")
  private void assertSearchError(SearchRequest request, String expectedMessage) {
    try {
      getGrpcServer().getBlockingStub().search(request);
      fail("Expected error");
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains(expectedMessage));
    }
  }

  private static Set<Integer> docIds(SearchResponse response) {
    Set<Integer> ids = new HashSet<>();
    for (Hit hit : response.getHitsList()) ids.add(hit.getLuceneDocId());
    return ids;
  }

  @Test
  public void testValidationErrors() {
    MultiRetrieverRequest oneRetriever =
        MultiRetrieverRequest.newBuilder().addRetrievers(textRetriever(5)).build();

    assertSearchError(
        baseRequest().setMultiRetriever(MultiRetrieverRequest.newBuilder().build()).build(),
        "MultiRetriever request must have at least one retriever");
    assertSearchError(
        baseRequest()
            .setQuery(
                Query.newBuilder()
                    .setMatchQuery(
                        MatchQuery.newBuilder().setField("text_field").setQuery("test").build())
                    .build())
            .setMultiRetriever(oneRetriever)
            .build(),
        "Query should not be set along with a MultiRetriever request");
    assertSearchError(
        baseRequest().setQueryText("test").setMultiRetriever(oneRetriever).build(),
        "QueryText should not be set along with a MultiRetriever request");
    assertSearchError(
        baseRequest()
            .addKnn(
                KnnQuery.newBuilder()
                    .setField("vector_field")
                    .addAllQueryVector(List.of(0.1f, 0.2f, 0.3f))
                    .setNumCandidates(10)
                    .setK(5)
                    .build())
            .setMultiRetriever(oneRetriever)
            .build(),
        "Knn Query should not be set along with a MultiRetriever request");
    assertSearchError(
        baseRequest()
            .setQuerySort(
                QuerySortField.newBuilder()
                    .setFields(
                        SortFields.newBuilder()
                            .addSortedFields(SortType.newBuilder().setFieldName("doc_id").build())
                            .build())
                    .build())
            .setMultiRetriever(oneRetriever)
            .build(),
        "QuerySort is not supported with MultiRetriever requests");
    assertSearchError(
        baseRequest()
            .setMultiRetriever(
                MultiRetrieverRequest.newBuilder()
                    .addRetrievers(textRetriever(5))
                    .setBlender(Blender.newBuilder().build())
                    .build())
            .build(),
        "Unsupported blender type");
    assertSearchError(
        baseRequest()
            .setMultiRetriever(
                MultiRetrieverRequest.newBuilder()
                    .addRetrievers(textRetriever(5))
                    .setBlender(
                        Blender.newBuilder()
                            .setWeightedRrf(WeightedRrfBlender.newBuilder().setRankConstant(60))
                            .setMinScore(-0.1f)
                            .build())
                    .build())
            .build(),
        "Blender min_score must be a non-negative number");
    assertSearchError(
        baseRequest()
            .setMultiRetriever(
                MultiRetrieverRequest.newBuilder()
                    .addRetrievers(textRetriever(5))
                    .setBlender(
                        Blender.newBuilder()
                            .setScorelessRawMerge(ScorelessRawMergeBlender.newBuilder().build())
                            .setMinScore(0.5f)
                            .build())
                    .build())
            .build(),
        "Blender min_score is not supported with scorelessRawMerge blender");
    assertSearchError(
        baseRequest()
            .setMultiRetriever(
                MultiRetrieverRequest.newBuilder()
                    .addRetrievers(textRetriever(5))
                    .setBlender(
                        Blender.newBuilder()
                            .setScorelessRawMerge(ScorelessRawMergeBlender.newBuilder().build())
                            .setMinScore(0f)
                            .build())
                    .build())
            .build(),
        "Blender min_score is not supported with scorelessRawMerge blender");
  }

  @Test
  public void testFacetsWithMultiRetriever() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(twoRetrieverRrf())
                    .addFacets(categoryFacet(5))
                    .build());

    assertEquals(1, response.getFacetResultCount());
    assertEquals("category_facet", response.getFacetResult(0).getName());
    // All 10 docs matched (union of both retrievers), 5 each in category "a" and "b"
    assertEquals(2, response.getFacetResult(0).getLabelValuesCount());
    assertEquals(5, response.getFacetResult(0).getLabelValues(0).getValue(), 0);
    assertEquals(5, response.getFacetResult(0).getLabelValues(1).getValue(), 0);
    assertEquals(10, response.getTotalHits().getValue());
    assertEquals(TotalHits.Relation.EQUAL_TO, response.getTotalHits().getRelation());
  }

  @Test
  public void testCollectorsWithMultiRetriever() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(twoRetrieverRrf())
                    .putCollectors("category_terms", categoryTermsCollector(10))
                    .build());

    assertTrue(response.getCollectorResultsMap().containsKey("category_terms"));
    // Both categories should appear across all 10 docs
    assertEquals(
        2,
        response
            .getCollectorResultsMap()
            .get("category_terms")
            .getBucketResult()
            .getBucketsCount());
    assertEquals(10, response.getTotalHits().getValue());
    assertEquals(TotalHits.Relation.EQUAL_TO, response.getTotalHits().getRelation());
  }

  @Test
  public void testFacetsAndCollectorsTogetherWithMultiRetriever() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(twoRetrieverRrf())
                    .addFacets(categoryFacet(5))
                    .putCollectors("category_terms", categoryTermsCollector(10))
                    .build());

    // Facets populated
    assertEquals(1, response.getFacetResultCount());
    assertEquals("category_facet", response.getFacetResult(0).getName());
    assertEquals(2, response.getFacetResult(0).getLabelValuesCount());
    // Collectors populated in the same pass
    assertTrue(response.getCollectorResultsMap().containsKey("category_terms"));
    assertEquals(
        2,
        response
            .getCollectorResultsMap()
            .get("category_terms")
            .getBucketResult()
            .getBucketsCount());
    assertEquals(10, response.getTotalHits().getValue());
    assertEquals(TotalHits.Relation.EQUAL_TO, response.getTotalHits().getRelation());
  }

  @Test
  public void testFacetsWithSampleTopDocsWithMultiRetriever() {
    // sampleTopDocs=10 covers all blended hits; both categories ("odd" for docs 1-5, "even" for
    // docs 6-10) appear. This confirms counts are drawn from the blended TopDocs, not the full
    // index (which would still yield 2 labels, but via DrillSideways rather than
    // facetTopDocsSample).
    SearchResponse fullSampleResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .setMultiRetriever(twoRetrieverRrf())
                    .addFacets(
                        Facet.newBuilder()
                            .setName("category_facet")
                            .setDim("category")
                            .setTopN(5)
                            .setSampleTopDocs(10))
                    .build());
    assertEquals(1, fullSampleResponse.getFacetResultCount());
    assertEquals("category_facet", fullSampleResponse.getFacetResult(0).getName());
    assertEquals(2, fullSampleResponse.getFacetResult(0).getLabelValuesCount());

    // sampleTopDocs=1 restricts counting to a single blended hit, so only 1 label can appear,
    // regardless of which doc ranks first. This confirms the sample window is actually bounded.
    SearchResponse singleSampleResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .setMultiRetriever(twoRetrieverRrf())
                    .addFacets(
                        Facet.newBuilder()
                            .setName("category_facet")
                            .setDim("category")
                            .setTopN(5)
                            .setSampleTopDocs(1))
                    .build());
    assertEquals(1, singleSampleResponse.getFacetResultCount());
    assertEquals("category_facet", singleSampleResponse.getFacetResult(0).getName());
    assertEquals(1, singleSampleResponse.getFacetResult(0).getLabelValuesCount());
  }

  @Test
  public void testTotalHitsWithoutAggregation() {
    // Without facets or collectors, totalHits should come from the blender recall window
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(baseRequest().setMultiRetriever(twoRetrieverRrf()).build());

    assertEquals(10, response.getTotalHits().getValue());
    assertEquals(
        TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, response.getTotalHits().getRelation());
  }

  @Test
  public void testProfilingWithNoAggregationDoesNotEmitAggregationProfileResult() {
    // A profiled multi-retriever request with no facets and no collectors must not produce an
    // aggregationProfileResult sub-message — calling getAggregationProfileResultBuilder()
    // unconditionally would stamp an empty proto message into the serialized response.
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(baseRequest().setMultiRetriever(twoRetrieverRrf()).setProfile(true).build());

    assertTrue(response.hasProfileResult());
    assertTrue(response.getProfileResult().hasMultiRetrieverProfileResult());
    assertFalse(
        response.getProfileResult().getMultiRetrieverProfileResult().hasAggregationProfileResult());
  }

  /**
   * Single text retriever, k=60. Score at rank r = 1/(60+r) exactly. All 10 docs match "test",
   * returned in strictly descending score order with doc_id field populated.
   */
  @Test
  public void testTextOnlyRrfScores() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .addRetrieveFields("doc_id")
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60))
                                    .build())
                            .build())
                    .build());

    assertEquals(10, response.getHitsCount());
    assertEquals(10, response.getTotalHits().getValue());
    assertEquals(10, docIds(response).size());

    List<Hit> hits = response.getHitsList();
    double prevScore = Double.MAX_VALUE;
    for (int i = 0; i < hits.size(); i++) {
      double score = hits.get(i).getScore();
      assertEquals(1.0 / (60 + i + 1), score, SCORE_DELTA);
      assertTrue(score < prevScore);
      prevScore = score;
      assertFalse(hits.get(i).getFieldsOrThrow("doc_id").getFieldValueList().isEmpty());
    }
  }

  /**
   * Text (10 hits) + KNN (k=5). All KNN hits are also text hits → 10 unique docs. Docs appearing in
   * both retrievers get contributions from two sources, so their RRF score > 1/(60+1) (the max from
   * a single retriever). The top 5 must therefore be the 5 KNN docs.
   */
  @Test
  public void testTextAndKnnRrfScoresAndOrdering() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .addRetrieveFields("doc_id")
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60))
                                    .build())
                            .build())
                    .build());

    assertEquals(10, response.getHitsCount());
    assertEquals(10, docIds(response).size());

    List<Hit> hits = response.getHitsList();
    for (int i = 0; i < hits.size(); i++) {
      assertTrue(hits.get(i).getScore() > 0);
      if (i > 0) assertTrue(hits.get(i).getScore() <= hits.get(i - 1).getScore());
      assertFalse(hits.get(i).getFieldsOrThrow("doc_id").getFieldValueList().isEmpty());
    }
    for (int i = 0; i < 5; i++) assertTrue(hits.get(i).getScore() > RRF_RANK1_K60);
    for (int i = 5; i < 10; i++) assertTrue(hits.get(i).getScore() <= RRF_RANK1_K60);

    // Top-5 docs appear in both retrievers → both retriever scores present
    for (int i = 0; i < 5; i++) {
      assertTrue(hits.get(i).getRetrieverScoresMap().containsKey("text"));
      assertTrue(hits.get(i).getRetrieverScoresMap().containsKey("knn"));
      assertTrue(hits.get(i).getRetrieverScoresMap().get("text") > 0);
      assertEquals(1.0, hits.get(i).getRetrieverScoresMap().get("knn"), SCORE_DELTA);
    }
    // Bottom-5 docs appear only in the text retriever → only "text" score present
    for (int i = 5; i < 10; i++) {
      assertTrue(hits.get(i).getRetrieverScoresMap().containsKey("text"));
      assertFalse(hits.get(i).getRetrieverScoresMap().containsKey("knn"));
    }
  }

  /**
   * KNN-only, cosine=1.0 for all docs (parallel vectors), boost=1. WeightedScoreOrder MAX produces
   * score=1.0 for every hit. k=5 → exactly 5 unique hits.
   */
  @Test
  public void testKnnWeightedScoreOrderScores() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(WeightedScoreOrderBlender.ScoreMode.MAX)
                                            .build())
                                    .build())
                            .build())
                    .build());

    assertEquals(5, response.getHitsCount());
    assertEquals(5, docIds(response).size());
    for (Hit hit : response.getHitsList()) assertEquals(1.0, hit.getScore(), SCORE_DELTA);
  }

  /**
   * Text (10 hits) + KNN (k=5) under RRF. Docs in both retrievers score at least 1/70 + 1/65
   * (~0.0297); text-only docs score at most 1/61 (~0.0164). A min_score of 0.02 keeps only the 5
   * docs present in both retrievers, and totalHits reflects the filtered count.
   */
  @Test
  public void testMinScoreKeepsOnlyMultiRetrieverHits() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .setMultiRetriever(twoRetrieverRrfWithMinScore(RRF_TWO_RETRIEVER_MIN_SCORE))
                    .build());

    assertEquals(5, response.getHitsCount());
    assertEquals(5, response.getTotalHits().getValue());
    assertEquals(5, docIds(response).size());
    for (Hit hit : response.getHitsList()) {
      assertTrue(hit.getScore() > RRF_RANK1_K60);
      assertTrue(hit.getRetrieverScoresMap().containsKey("text"));
      assertTrue(hit.getRetrieverScoresMap().containsKey("knn"));
    }
  }

  /** The blender applies min_score before pagination, so startHit offsets into the filtered set. */
  @Test
  public void testMinScoreAppliedBeforePagination() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setStartHit(2)
                    .setTopHits(10)
                    .setMultiRetriever(twoRetrieverRrfWithMinScore(RRF_TWO_RETRIEVER_MIN_SCORE))
                    .build());

    assertEquals(3, response.getHitsCount());
    assertEquals(5, response.getTotalHits().getValue());
    for (Hit hit : response.getHitsList()) assertTrue(hit.getScore() > RRF_RANK1_K60);
  }

  /**
   * min_score filters only the ranked hits. Facets run over the full union query, so counts still
   * cover all 10 docs, and totalHits reflects the aggregation pass rather than the filtered hits.
   */
  @Test
  public void testMinScoreDoesNotAffectFacets() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(twoRetrieverRrfWithMinScore(RRF_TWO_RETRIEVER_MIN_SCORE))
                    .addFacets(categoryFacet(5))
                    .build());

    assertEquals(5, response.getHitsCount());
    assertEquals(1, response.getFacetResultCount());
    assertEquals(2, response.getFacetResult(0).getLabelValuesCount());
    assertEquals(5, response.getFacetResult(0).getLabelValues(0).getValue(), 0);
    assertEquals(5, response.getFacetResult(0).getLabelValues(1).getValue(), 0);
    assertEquals(10, response.getTotalHits().getValue());
  }

  /** A min_score above every blended score drops all hits and reports totalHits = 0. */
  @Test
  public void testMinScoreAboveAllScoresDropsAllHits() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(WeightedScoreOrderBlender.ScoreMode.MAX)
                                            .build())
                                    .setMinScore(1.5f)
                                    .build())
                            .build())
                    .build());

    assertEquals(0, response.getHitsCount());
    assertEquals(0, response.getTotalHits().getValue());
  }

  /**
   * A FILTER-only boolean query scores every hit 0. Because min_score is inclusive, an explicit
   * min_score of 0 keeps all of them, while any positive threshold drops them all.
   */
  @Test
  public void testMinScoreZeroKeepsZeroScoreHits() {
    Retriever filterOnlyRetriever =
        Retriever.newBuilder()
            .setName("filter")
            .setTextRetriever(
                TextRetriever.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setBooleanQuery(
                                BooleanQuery.newBuilder()
                                    .addClauses(
                                        BooleanClause.newBuilder()
                                            .setOccur(BooleanClause.Occur.FILTER)
                                            .setQuery(
                                                Query.newBuilder()
                                                    .setMatchQuery(
                                                        MatchQuery.newBuilder()
                                                            .setField("text_field")
                                                            .setQuery("test")
                                                            .build())
                                                    .build()))))
                    .setTopHits(10)
                    .build())
            .build();

    for (float minScore : new float[] {0f, 0.01f}) {
      SearchResponse response =
          getGrpcServer()
              .getBlockingStub()
              .search(
                  baseRequest()
                      .setMultiRetriever(
                          MultiRetrieverRequest.newBuilder()
                              .addRetrievers(filterOnlyRetriever)
                              .setBlender(
                                  Blender.newBuilder()
                                      .setWeightedScoreOrder(
                                          WeightedScoreOrderBlender.newBuilder()
                                              .setScoreMode(WeightedScoreOrderBlender.ScoreMode.MAX)
                                              .build())
                                      .setMinScore(minScore)
                                      .build())
                              .build())
                      .build());

      int expected = minScore == 0f ? 10 : 0;
      assertEquals(expected, response.getHitsCount());
      assertEquals(expected, response.getTotalHits().getValue());
      for (Hit hit : response.getHitsList()) assertEquals(0.0, hit.getScore(), SCORE_DELTA);
    }
  }

  /** Deduplicates across retrievers and assigns score=0 to all hits. */
  @Test
  public void testScorelessRawMerge() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setScorelessRawMerge(
                                        ScorelessRawMergeBlender.newBuilder().build())
                                    .build())
                            .build())
                    .build());

    assertEquals(10, response.getHitsCount());
    assertEquals(10, docIds(response).size());
    for (Hit hit : response.getHitsList()) assertEquals(0.0, hit.getScore(), SCORE_DELTA);
  }

  /**
   * L1 rescorer on the text retriever replaces all scores with 7.0 before blending.
   * WeightedScoreOrder MAX with boost=1 sees post-L1 scores, so every blended hit must have
   * score=7.0.
   */
  @Test
  public void testL1RescorerAppliedBeforeBlend() {
    Retriever textWithL1 =
        Retriever.newBuilder()
            .setName("text")
            .setTextRetriever(
                TextRetriever.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery("test")
                                    .build())
                            .build())
                    .setTopHits(10)
                    .build())
            .setRescorer(constantScoreRescorer(7.0, 10, "l1_text"))
            .build();

    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textWithL1)
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(WeightedScoreOrderBlender.ScoreMode.MAX)
                                            .build())
                                    .build())
                            .build())
                    .build());

    assertEquals(10, response.getHitsCount());
    for (Hit hit : response.getHitsList()) assertEquals(7.0, hit.getScore(), SCORE_DELTA);
    // L1 rescorer timing must appear in per-retriever diagnostics
    SearchResponse.Diagnostics.RetrieverDiagnostics textDiag =
        response
            .getDiagnostics()
            .getMultiRetrieverDiagnostics()
            .getRetrieverDiagnosticsOrThrow("text");
    assertTrue(textDiag.getRescoreTimeMs() > 0);
    assertEquals(10, textDiag.getTotalHits().getValue());
  }

  /**
   * L2 rescorer on the SearchRequest runs post-blend. Constant score=3.0 replaces every blended
   * hit's score. Rescorer timing must appear in diagnostics.
   */
  @Test
  public void testL2RescorerAppliedPostBlend() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .addRescorers(constantScoreRescorer(3.0, 20, "l2_rescorer"))
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60))
                                    .build())
                            .build())
                    .build());

    assertEquals(10, response.getHitsCount());
    for (Hit hit : response.getHitsList()) assertEquals(3.0, hit.getScore(), SCORE_DELTA);
    assertTrue(response.getDiagnostics().getRescorersTimeMsMap().containsKey("l2_rescorer"));
    assertTrue(response.getDiagnostics().getRescoreTimeMs() >= 0);
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testMultiRetrieverDiagnostics() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60))
                                    .build())
                            .build())
                    .build());

    assertTrue(response.getDiagnostics().hasMultiRetrieverDiagnostics());
    SearchResponse.Diagnostics.MultiRetrieverDiagnostics diag =
        response.getDiagnostics().getMultiRetrieverDiagnostics();

    SearchResponse.Diagnostics.RetrieverDiagnostics textDiag =
        diag.getRetrieverDiagnosticsOrThrow("text");
    // Text retriever: searchTimeMs and totalHits populated by handler
    assertTrue(textDiag.getSearchTimeMs() >= 0);
    assertEquals(10, textDiag.getTotalHits().getValue());

    SearchResponse.Diagnostics.RetrieverDiagnostics knnDiag =
        diag.getRetrieverDiagnosticsOrThrow("knn");
    // KNN retriever: timing and totalHits from handler. The deprecated vectorDiagnostics is no
    // longer populated.
    assertFalse(knnDiag.hasVectorDiagnostics());
    assertTrue(knnDiag.getSearchTimeMs() >= 0);
    assertEquals(5, knnDiag.getTotalHits().getValue());

    assertTrue(diag.getBlenderTimeMs() >= 0);
    assertTrue(response.getDiagnostics().getFirstPassSearchTimeMs() >= 0);
  }

  /** Count and sum of the retrieval wall time metric of the test index. */
  private record WallStats(long count, double sum) {}

  private static WallStats retrievalWallStats() {
    return SearchResponseCollector.searchStageLatencyMs.collect().getDataPoints().stream()
        .filter(
            dp ->
                DEFAULT_TEST_INDEX.equals(dp.getLabels().get("index"))
                    && "multi_retriever_recall_wall".equals(dp.getLabels().get("stage")))
        .findFirst()
        .map(dp -> new WallStats(dp.getCount(), dp.getSum()))
        .orElse(new WallStats(0, 0));
  }

  private void setVerboseMetrics(boolean verbose) {
    getGrpcServer()
        .getBlockingStub()
        .liveSettingsV2(
            LiveSettingsV2Request.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setLiveSettings(
                    IndexLiveSettings.newBuilder()
                        .setVerboseMetrics(BoolValue.newBuilder().setValue(verbose).build())
                        .build())
                .build());
  }

  private SearchRequest rrfRequest(Retriever... retrievers) {
    MultiRetrieverRequest.Builder multiRetriever = MultiRetrieverRequest.newBuilder();
    for (Retriever retriever : retrievers) {
      multiRetriever.addRetrievers(retriever);
    }
    return baseRequest()
        .setMultiRetriever(
            multiRetriever
                .setBlender(
                    Blender.newBuilder()
                        .setWeightedRrf(WeightedRrfBlender.newBuilder().setRankConstant(60))
                        .build())
                .build())
        .build();
  }

  /** Text retriever whose collection sleeps once per segment, like the slow kNN filter. */
  private Retriever slowTextRetriever() {
    return Retriever.newBuilder()
        .setName("text")
        .setTextRetriever(
            TextRetriever.newBuilder()
                .setQuery(
                    Query.newBuilder()
                        .setFunctionFilterQuery(
                            FunctionFilterQuery.newBuilder()
                                .setScript(
                                    Script.newBuilder().setLang("slow_filter").setSource("sleep")))
                        .build())
                .setTopHits(10)
                .build())
        .build();
  }

  private Retriever slowKnnRetriever() {
    return knnRetrieverWithFilter("slow_filter", "sleep");
  }

  /** KNN retriever whose filter is a script of the given language, run in the kNN rewrite. */
  private Retriever knnRetrieverWithFilter(String lang, String source) {
    KnnRetriever knnRetriever = knnRetriever(5).getKnnRetriever();
    return knnRetriever(5).toBuilder()
        .setKnnRetriever(
            knnRetriever.toBuilder()
                .setKnnQuery(
                    knnRetriever.getKnnQuery().toBuilder()
                        .setFilter(
                            Query.newBuilder()
                                .setFunctionFilterQuery(
                                    FunctionFilterQuery.newBuilder()
                                        .setScript(
                                            Script.newBuilder().setLang(lang).setSource(source)))
                                .build())))
        .build();
  }

  /**
   * Text retriever whose collection runs a script that fails, like a script that throws. The source
   * "status" makes it fail with a status exception.
   */
  private Retriever failingTextRetriever(String source) {
    return Retriever.newBuilder()
        .setName("text")
        .setTextRetriever(
            TextRetriever.newBuilder()
                .setQuery(
                    Query.newBuilder()
                        .setFunctionFilterQuery(
                            FunctionFilterQuery.newBuilder()
                                .setScript(
                                    Script.newBuilder()
                                        .setLang("failing_filter")
                                        .setSource(source)))
                        .build())
                .setTopHits(10)
                .build())
        .build();
  }

  /** Text retriever whose L1 rescorer runs a script that fails. */
  private Retriever failingL1TextRetriever() {
    Rescorer failingRescorer =
        Rescorer.newBuilder()
            .setName("l1_fail")
            .setWindowSize(10)
            .setQueryRescorer(
                QueryRescorer.newBuilder()
                    .setQueryWeight(0.0f)
                    .setRescoreQueryWeight(1.0f)
                    .setRescoreQuery(
                        Query.newBuilder()
                            .setFunctionScoreQuery(
                                FunctionScoreQuery.newBuilder()
                                    .setScript(
                                        Script.newBuilder()
                                            .setLang("failing_filter")
                                            .setSource("fail"))))
                    .build())
            .build();
    return textRetriever(10).toBuilder().setRescorer(failingRescorer).build();
  }

  @Test
  public void testKnnRetrieverFailureNamesRetriever() {
    assertSearchError(
        rrfRequest(textRetriever(10), knnRetrieverWithFilter("failing_filter", "fail")),
        "Retriever 'knn' failed");
  }

  @Test
  public void testTextRetrieverSearchFailureNamesRetriever() {
    assertSearchError(
        rrfRequest(failingTextRetriever("fail"), knnRetriever(5)), "Retriever 'text' failed");
  }

  @Test
  public void testRetrieverStatusExceptionKeepsStatus() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(rrfRequest(failingTextRetriever("status"), knnRetriever(5)));
      fail("Expected error");
    } catch (StatusRuntimeException e) {
      // A status exception from a retriever must reach the client as it is, not as INTERNAL
      assertEquals(Status.Code.INVALID_ARGUMENT, e.getStatus().getCode());
      assertTrue(e.getMessage().contains("injected status"));
      // and still names the retriever
      assertTrue(e.getMessage().contains("Retriever 'text' failed"));
    }
  }

  @Test
  public void testTextRetrieverL1FailureNamesRetriever() {
    assertSearchError(
        rrfRequest(failingL1TextRetriever(), knnRetriever(5)), "Retriever 'text' failed");
  }

  @Test
  @SuppressWarnings("deprecation")
  public void testRewriteTimeReportedForTextAndKnn() {
    SearchResponse response =
        getGrpcServer().getBlockingStub().search(rrfRequest(textRetriever(10), slowKnnRetriever()));
    SearchResponse.Diagnostics.MultiRetrieverDiagnostics diagnostics =
        response.getDiagnostics().getMultiRetrieverDiagnostics();

    SearchResponse.Diagnostics.RetrieverDiagnostics textDiag =
        diagnostics.getRetrieverDiagnosticsOrThrow("text");
    assertTrue(textDiag.getRewriteTimeMs() >= 0);
    assertFalse(textDiag.hasVectorDiagnostics());

    SearchResponse.Diagnostics.RetrieverDiagnostics knnDiag =
        diagnostics.getRetrieverDiagnosticsOrThrow("knn");
    // The kNN rewrite is the vector search, which is slowed by the filter script
    assertTrue(knnDiag.getRewriteTimeMs() >= KNN_FILTER_SLEEP_MS);
  }

  @Test
  public void testVectorTotalVisitedMatchLegacyKnn() {
    for (int k : new int[] {2, 5}) {
      SearchResponse multi = getGrpcServer().getBlockingStub().search(rrfRequest(knnRetriever(k)));
      SearchResponse legacy =
          getGrpcServer()
              .getBlockingStub()
              .search(
                  baseRequest().addKnn(knnRetriever(k).getKnnRetriever().getKnnQuery()).build());
      SearchResponse.Diagnostics.RetrieverDiagnostics knnDiag =
          multi
              .getDiagnostics()
              .getMultiRetrieverDiagnostics()
              .getRetrieverDiagnosticsOrThrow("knn");
      // The retriever returns k hits, while the vector search reports its own total
      assertEquals(k, knnDiag.getTotalHits().getValue());
      assertEquals(
          legacy.getDiagnostics().getVectorDiagnostics(0).getTotalHits(),
          knnDiag.getVectorTotalVisited());
    }
  }

  @Test
  public void testVectorTotalVisitedNotSetForTextRetriever() {
    SearchResponse response =
        getGrpcServer().getBlockingStub().search(rrfRequest(textRetriever(10), knnRetriever(5)));
    SearchResponse.Diagnostics.MultiRetrieverDiagnostics diagnostics =
        response.getDiagnostics().getMultiRetrieverDiagnostics();
    assertFalse(diagnostics.getRetrieverDiagnosticsOrThrow("text").hasVectorTotalVisited());
    assertTrue(diagnostics.getRetrieverDiagnosticsOrThrow("knn").hasVectorTotalVisited());
  }

  @Test
  public void testRetrievalWallTimeMetric() {
    setVerboseMetrics(true);
    try {
      WallStats before = retrievalWallStats();
      getGrpcServer().getBlockingStub().search(rrfRequest(textRetriever(10), knnRetriever(5)));
      WallStats after = retrievalWallStats();
      assertEquals(before.count() + 1, after.count());
      assertTrue(after.sum() > before.sum());
    } finally {
      setVerboseMetrics(false);
    }
  }

  @Test
  public void testRetrievalWallTimeMetricWithoutKnn() {
    setVerboseMetrics(true);
    try {
      WallStats before = retrievalWallStats();
      getGrpcServer().getBlockingStub().search(rrfRequest(textRetriever(10)));
      WallStats after = retrievalWallStats();
      // The clock starts when the retriever tasks are submitted
      assertEquals(before.count() + 1, after.count());
      assertTrue(after.sum() > before.sum());
    } finally {
      setVerboseMetrics(false);
    }
  }

  @Test
  public void testRetrievalWallTimeMetricIncludesKnnRewrite() {
    setVerboseMetrics(true);
    try {
      WallStats before = retrievalWallStats();
      SearchResponse response =
          getGrpcServer()
              .getBlockingStub()
              .search(rrfRequest(textRetriever(10), slowKnnRetriever()));
      WallStats after = retrievalWallStats();
      // The sleep happens in the kNN rewrite, so the wall time only covers it if the rewrite is
      // part of the retriever task
      assertTrue(
          response
                  .getDiagnostics()
                  .getMultiRetrieverDiagnostics()
                  .getRetrieverDiagnosticsOrThrow("knn")
                  .getRewriteTimeMs()
              >= KNN_FILTER_SLEEP_MS);
      assertEquals(before.count() + 1, after.count());
      assertTrue(after.sum() - before.sum() >= KNN_FILTER_SLEEP_MS);
    } finally {
      setVerboseMetrics(false);
    }
  }

  @Test
  public void testTextRetrieverDoesNotWaitForKnnRewrite() {
    setVerboseMetrics(true);
    try {
      WallStats before = retrievalWallStats();
      SearchResponse response =
          getGrpcServer()
              .getBlockingStub()
              .search(rrfRequest(slowTextRetriever(), slowKnnRetriever()));
      WallStats after = retrievalWallStats();
      SearchResponse.Diagnostics.MultiRetrieverDiagnostics diagnostics =
          response.getDiagnostics().getMultiRetrieverDiagnostics();
      double knnRewriteMs = diagnostics.getRetrieverDiagnosticsOrThrow("knn").getRewriteTimeMs();
      double textCollectMs = diagnostics.getRetrieverDiagnosticsOrThrow("text").getSearchTimeMs();
      assertTrue(knnRewriteMs >= KNN_FILTER_SLEEP_MS);
      assertTrue(textCollectMs >= KNN_FILTER_SLEEP_MS);

      // If the text collection waited for the kNN rewrite, the retrieval would take the sum of the
      // two. Running in parallel, it takes about the longer of them.
      double wallMs = after.sum() - before.sum();
      double shorterMs = Math.min(knnRewriteMs, textCollectMs);
      assertTrue(
          "wall " + wallMs + "ms, kNN rewrite " + knnRewriteMs + "ms, text " + textCollectMs + "ms",
          wallMs < knnRewriteMs + textCollectMs - shorterMs / 2);
    } finally {
      setVerboseMetrics(false);
    }
  }

  @Test
  public void testRetrievalWallTimeMetricNotRecordedWithoutVerboseMetrics() {
    WallStats before = retrievalWallStats();
    getGrpcServer().getBlockingStub().search(rrfRequest(textRetriever(10), knnRetriever(5)));
    assertEquals(before.count(), retrievalWallStats().count());
  }

  @Test
  public void testProfilingPopulatesPerRetrieverResults() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setProfile(true)
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textRetriever(10))
                            .addRetrievers(knnRetriever(5))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60))
                                    .build())
                            .build())
                    .build());

    assertTrue(response.hasProfileResult());
    ProfileResult profile = response.getProfileResult();
    assertTrue(profile.hasMultiRetrieverProfileResult());
    assertTrue(
        profile
            .getMultiRetrieverProfileResult()
            .getRetrieverProfileResultsMap()
            .containsKey("text"));
    assertTrue(
        profile
            .getMultiRetrieverProfileResult()
            .getRetrieverProfileResultsMap()
            .containsKey("knn"));

    ProfileResult textProfile =
        profile.getMultiRetrieverProfileResult().getRetrieverProfileResultsOrThrow("text");
    assertFalse(textProfile.getParsedQuery().isEmpty());
    assertFalse(textProfile.getRewrittenQuery().isEmpty());
  }

  @Test
  public void testComputeRetrieverNumHitsToCollect() {
    Retriever noRescorer = textRetriever(500);
    assertEquals(500, MultiRetrieverSearch.computeRetrieverNumHitsToCollect(500, noRescorer));

    // Rescorer windowSize > topHits: numHitsToCollect = windowSize
    Retriever withLargeWindow =
        textRetriever(500).toBuilder().setRescorer(constantScoreRescorer(7.0, 15000, "l1")).build();
    assertEquals(
        15000, MultiRetrieverSearch.computeRetrieverNumHitsToCollect(500, withLargeWindow));

    // Rescorer windowSize <= topHits: numHitsToCollect = topHits
    Retriever withSmallWindow =
        textRetriever(500).toBuilder().setRescorer(constantScoreRescorer(7.0, 100, "l1")).build();
    assertEquals(500, MultiRetrieverSearch.computeRetrieverNumHitsToCollect(500, withSmallWindow));
  }

  @Test
  public void testL1RescorerTruncatesToTopHitsBeforeBlend() {
    // topHits=3, rescorer windowSize=10
    // truncate to topHits=3 before blending
    Retriever textWithLargeWindow =
        textRetriever(3).toBuilder()
            .setRescorer(constantScoreRescorer(7.0, 10, "l1_large_window"))
            .build();

    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .setTopHits(10)
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(textWithLargeWindow)
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(WeightedScoreOrderBlender.ScoreMode.MAX)
                                            .build())
                                    .build())
                            .build())
                    .build());

    assertEquals(3, response.getHitsCount());
  }

  @Test
  public void testJsonMultiRetrieverRrfRequest() throws Exception {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(getSearchRequestFromResourceFile("/search/multiRetrieverRrfRequest.json"));

    assertEquals(10, response.getHitsCount());
    assertEquals(10, docIds(response).size());
    List<Hit> hits = response.getHitsList();
    for (int i = 0; i < hits.size(); i++) {
      assertTrue(hits.get(i).getScore() > 0);
      if (i > 0) assertTrue(hits.get(i).getScore() <= hits.get(i - 1).getScore());
      assertFalse(hits.get(i).getFieldsOrThrow("doc_id").getFieldValueList().isEmpty());
      assertFalse(hits.get(i).getFieldsOrThrow("text_field").getFieldValueList().isEmpty());
    }
    for (int i = 0; i < 5; i++) assertTrue(hits.get(i).getScore() > RRF_RANK1_K60);
    for (int i = 5; i < 10; i++) assertTrue(hits.get(i).getScore() <= RRF_RANK1_K60);
  }

  @Test
  public void testSortedFieldsRetriever() {
    Retriever sortedTextRetriever =
        Retriever.newBuilder()
            .setName("sorted_text")
            .setTextRetriever(
                TextRetriever.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery("test")
                                    .build())
                            .build())
                    .setTopHits(5)
                    .build())
            .setSortedFields(
                SortFields.newBuilder()
                    .addSortedFields(SortType.newBuilder().setFieldName("doc_id").build())
                    .build())
            .build();

    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .addRetrieveFields("doc_id")
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(sortedTextRetriever)
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60).build())
                                    .build())
                            .build())
                    .build());

    // top-5 by doc_id lexicographic ascending: "1","10","2","3","4"
    assertEquals(5, response.getHitsCount());
    List<String> hitDocIds = new ArrayList<>();
    for (Hit hit : response.getHitsList()) {
      hitDocIds.add(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
    }
    assertEquals(List.of("1", "10", "2", "3", "4"), hitDocIds);
    // sortedFields should NOT be populated on the response (sort is retrieval-only)
    for (Hit hit : response.getHitsList()) {
      assertTrue(hit.getSortedFieldsMap().isEmpty());
    }
  }

  @Test
  public void testSortedFieldsRetrieverWithVirtualField() {
    // Virtual field: (int_field * 7) % 11 produces a pseudo-random permutation:
    // int_field: 1→7, 2→3, 3→10, 4→6, 5→2, 6→9, 7→5, 8→1, 9→8, 10→4
    // Ascending sort top-5: doc8(1), doc5(2), doc2(3), doc10(4), doc7(5)
    Retriever sortedRetriever =
        Retriever.newBuilder()
            .setName("sorted_text")
            .setTextRetriever(
                TextRetriever.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery("test")
                                    .build())
                            .build())
                    .setTopHits(5)
                    .build())
            .setSortedFields(
                SortFields.newBuilder()
                    .addSortedFields(SortType.newBuilder().setFieldName("virtual_sort").build())
                    .build())
            .build();

    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .addRetrieveFields("doc_id")
                    .addVirtualFields(
                        VirtualField.newBuilder()
                            .setName("virtual_sort")
                            .setScript(
                                Script.newBuilder()
                                    .setLang("js")
                                    .setSource("(int_field * 7) % 11")
                                    .build())
                            .build())
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(sortedRetriever)
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60).build())
                                    .build())
                            .build())
                    .build());

    assertEquals(5, response.getHitsCount());
    List<String> hitDocIds = new ArrayList<>();
    for (Hit hit : response.getHitsList()) {
      hitDocIds.add(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
    }
    assertEquals(List.of("8", "5", "2", "10", "7"), hitDocIds);
  }

  @Test
  public void testSortedFieldsRetrieverWithTieBreaker() {
    // Primary sort: category ascending ("a" < "b")
    // Tie-breaker: int_field descending (reverse=true)
    // category "a" docs: int_field 1,2,3,4,5 → descending: 5,4,3,2,1
    // category "b" docs: int_field 6,7,8,9,10 → descending: 10,9,8,7,6
    // Top-5: doc5, doc4, doc3, doc2, doc1 (all in category "a", sorted by int_field desc)
    Retriever sortedRetriever =
        Retriever.newBuilder()
            .setName("sorted_text")
            .setTextRetriever(
                TextRetriever.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery("test")
                                    .build())
                            .build())
                    .setTopHits(5)
                    .build())
            .setSortedFields(
                SortFields.newBuilder()
                    .addSortedFields(SortType.newBuilder().setFieldName("category").build())
                    .addSortedFields(
                        SortType.newBuilder().setFieldName("int_field").setReverse(true).build())
                    .build())
            .build();

    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                baseRequest()
                    .addRetrieveFields("doc_id")
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(sortedRetriever)
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedRrf(
                                        WeightedRrfBlender.newBuilder().setRankConstant(60).build())
                                    .build())
                            .build())
                    .build());

    assertEquals(5, response.getHitsCount());
    List<String> hitDocIds = new ArrayList<>();
    for (Hit hit : response.getHitsList()) {
      hitDocIds.add(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
    }
    assertEquals(List.of("5", "4", "3", "2", "1"), hitDocIds);
  }
}
