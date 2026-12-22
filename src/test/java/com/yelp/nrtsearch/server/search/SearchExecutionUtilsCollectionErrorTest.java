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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.Facet;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.FunctionScoreQuery;
import com.yelp.nrtsearch.server.grpc.MatchAllQuery;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.handler.SearchHandler;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.ScriptPlugin;
import com.yelp.nrtsearch.server.script.ScoreScript;
import com.yelp.nrtsearch.server.script.ScriptContext;
import com.yelp.nrtsearch.server.script.ScriptEngine;
import com.yelp.nrtsearch.server.script.ScriptFactoryContext;
import com.yelp.nrtsearch.server.search.SearchCutoffWrapper.CollectionTimeoutException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.DoubleValues;
import org.junit.Test;

/**
 * Searches where document collection fails, either from a collection timeout or from an error in
 * scoring, with and without facets.
 */
public class SearchExecutionUtilsCollectionErrorTest extends ServerTestCase {
  private static final int NUM_DOCS = 20;
  private static final int SEGMENT_CHUNK = 5;
  private static final long SLEEP_MS = 20;
  private static final double TIMEOUT_SEC = 0.001;
  private static final String SCRIPT_ERROR = "test score script failure";

  @Override
  public FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/registerFieldsTimeout.json");
  }

  @Override
  protected List<Plugin> getPlugins(NrtsearchConfig configuration) {
    return Collections.singletonList(new TestScriptPlugin());
  }

  @Override
  public void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    List<AddDocumentRequest> chunk = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; ++id) {
      chunk.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields(
                  "doc_id",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id))
                      .build())
              .putFields(
                  "int_score",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id))
                      .build())
              .putFields(
                  "int_field",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id))
                      .build())
              .putFields(
                  "sorted_doc_values_facet_field",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id % 2))
                      .build())
              .build());
      if (chunk.size() == SEGMENT_CHUNK) {
        addDocuments(chunk.stream());
        chunk.clear();
        writer.commit();
      }
    }
  }

  static class TestScriptPlugin extends Plugin implements ScriptPlugin {
    @Override
    public Iterable<ScriptEngine> getScriptEngines(List<ScriptContext<?>> contexts) {
      return Collections.singletonList(new TestScriptEngine());
    }
  }

  static class TestScriptEngine implements ScriptEngine {
    @Override
    public String getLang() {
      return "collection_error_test";
    }

    @Override
    public <T> T compile(String source, ScriptContext<T> context) {
      ScoreScript.Factory factory =
          (ScriptFactoryContext ctx) -> new TestScriptFactory(ctx, source);
      return context.factoryClazz.cast(factory);
    }
  }

  static class TestScriptFactory extends ScoreScript.SegmentFactory {
    private final ScriptFactoryContext factoryContext;
    private final String source;

    TestScriptFactory(ScriptFactoryContext factoryContext, String source) {
      super(factoryContext);
      this.factoryContext = factoryContext;
      this.source = source;
    }

    @Override
    public boolean needs_score() {
      return false;
    }

    @Override
    public DoubleValues newInstance(LeafReaderContext ctx, DoubleValues scores) {
      return new ScoreScript(factoryContext, ctx, scores) {
        @Override
        public double execute() {
          switch (source) {
            case "slow":
              try {
                Thread.sleep(SLEEP_MS);
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
              }
              return 1.0;
            case "fail":
              throw new IllegalStateException(SCRIPT_ERROR);
            default:
              throw new IllegalArgumentException("Unknown script: " + source);
          }
        }
      };
    }
  }

  private static Query scriptQuery(String source) {
    return Query.newBuilder()
        .setFunctionScoreQuery(
            FunctionScoreQuery.newBuilder()
                .setScript(Script.newBuilder().setLang("collection_error_test").setSource(source))
                .setQuery(Query.newBuilder().setMatchAllQuery(MatchAllQuery.newBuilder())))
        .build();
  }

  private static SearchRequest.Builder timeoutRequest(boolean disallowPartialResults) {
    return SearchRequest.newBuilder()
        .setIndexName(DEFAULT_TEST_INDEX)
        .setTopHits(NUM_DOCS)
        .addRetrieveFields("doc_id")
        .setQuery(scriptQuery("slow"))
        .setTimeoutSec(TIMEOUT_SEC)
        .setTimeoutCheckEvery(1)
        .setDisallowPartialResults(disallowPartialResults);
  }

  private static Facet facet() {
    return Facet.newBuilder().setDim("sorted_doc_values_facet_field").setTopN(10).build();
  }

  private static SearchHandler searchHandler() {
    return new SearchHandler(getGlobalState());
  }

  private static void assertTimeoutException(SearchRequest request) {
    CollectionTimeoutException e =
        assertThrows(
            CollectionTimeoutException.class, () -> searchHandler().getSearchResponse(request));
    assertEquals(
        "Search collection exceeded timeout of " + TIMEOUT_SEC + "s", e.getMessage().trim());
    // the exception from collection is kept as the cause
    assertNotNull(e.getCause());
    Throwable cause = e.getCause();
    while (cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertTrue(cause instanceof CollectionTimeoutException);
  }

  @Test
  public void testTimeoutDisallowPartialResults() {
    assertTimeoutException(timeoutRequest(true).build());
  }

  @Test
  public void testTimeoutDisallowPartialResultsWithFacets() {
    assertTimeoutException(timeoutRequest(true).addFacets(facet()).build());
  }

  @Test
  public void testTimeoutDisallowPartialResultsGrpc() {
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () -> getGrpcServer().getBlockingStub().search(timeoutRequest(true).build()));
    assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
    assertTrue(
        e.getStatus().getDescription(),
        e.getStatus().getDescription().contains("Search collection exceeded timeout"));
  }

  @Test
  public void testTimeoutPartialResults() {
    SearchResponse response =
        getGrpcServer().getBlockingStub().search(timeoutRequest(false).build());
    assertTrue(response.getHitTimeout());
    assertTrue(response.getHitsCount() < NUM_DOCS);
    assertTrue(response.getTotalHits().getValue() < NUM_DOCS);
  }

  @Test
  public void testTimeoutPartialResultsWithFacets() {
    SearchResponse response =
        getGrpcServer().getBlockingStub().search(timeoutRequest(false).addFacets(facet()).build());
    assertTrue(response.getHitTimeout());
    assertTrue(response.getHitsCount() < NUM_DOCS);
    assertEquals(1, response.getFacetResultCount());
  }

  @Test
  public void testProfileWithFacets() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(NUM_DOCS)
                    .setQuery(Query.newBuilder().setMatchAllQuery(MatchAllQuery.newBuilder()))
                    .addFacets(facet())
                    .setProfile(true)
                    .build());
    assertEquals(NUM_DOCS, response.getHitsCount());
    assertEquals(1, response.getFacetResultCount());
    String drillDownQuery = response.getProfileResult().getDrillDownQuery();
    assertTrue(drillDownQuery, drillDownQuery.contains("*:*"));
  }

  @Test
  public void testNoTimeout() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(NUM_DOCS)
                    .addRetrieveFields("doc_id")
                    .setQuery(scriptQuery("slow"))
                    .setTimeoutSec(1000)
                    .setTimeoutCheckEvery(1)
                    .setDisallowPartialResults(true)
                    .build());
    assertFalse(response.getHitTimeout());
    assertEquals(NUM_DOCS, response.getHitsCount());
    assertEquals(NUM_DOCS, response.getTotalHits().getValue());
  }

  private static void assertScriptError(SearchRequest request) {
    Exception e = assertThrows(Exception.class, () -> searchHandler().getSearchResponse(request));
    // not a timeout, so the exception is not rewrapped
    assertFalse(e instanceof CollectionTimeoutException);
    Throwable cause = e;
    while (cause.getCause() != null && !(cause instanceof IllegalStateException)) {
      cause = cause.getCause();
    }
    assertSame(IllegalStateException.class, cause.getClass());
    assertEquals(SCRIPT_ERROR, cause.getMessage());
  }

  @Test
  public void testScoringError() {
    assertScriptError(
        SearchRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .setTopHits(NUM_DOCS)
            .setQuery(scriptQuery("fail"))
            .build());
  }

  @Test
  public void testScoringErrorWithTimeout() {
    assertScriptError(
        SearchRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .setTopHits(NUM_DOCS)
            .setQuery(scriptQuery("fail"))
            .setTimeoutSec(1000)
            .setDisallowPartialResults(true)
            .build());
  }

  @Test
  public void testScoringErrorWithFacets() {
    assertScriptError(
        SearchRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .setTopHits(NUM_DOCS)
            .setQuery(scriptQuery("fail"))
            .addFacets(facet())
            .build());
  }

  @Test
  public void testScoringErrorGrpc() {
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () ->
                getGrpcServer()
                    .getBlockingStub()
                    .search(
                        SearchRequest.newBuilder()
                            .setIndexName(DEFAULT_TEST_INDEX)
                            .setTopHits(NUM_DOCS)
                            .setQuery(scriptQuery("fail"))
                            .build()));
    assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
    assertTrue(
        e.getStatus().getDescription(), e.getStatus().getDescription().contains(SCRIPT_ERROR));
  }
}
