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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import com.google.common.base.Suppliers;
import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.doc.DefaultSharedDocContext;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.Builder;
import com.yelp.nrtsearch.server.grpc.SearchResponse.SearchState;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.search.collectors.CollectorCreatorContext;
import com.yelp.nrtsearch.server.search.collectors.DocCollector;
import com.yelp.nrtsearch.server.search.multiretriever.MultiRetrieverContext;
import com.yelp.nrtsearch.server.search.multiretriever.RetrieverContext;
import com.yelp.nrtsearch.server.search.multiretriever.RetrieverQuery;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TopDocs;
import org.junit.Test;

public class SearchContextTest extends ServerTestCase {

  private static RetrieverQuery rewrittenQuery(Query parsed) throws IOException {
    RetrieverQuery retrieverQuery = new RetrieverQuery(parsed);
    retrieverQuery.rewrite(new IndexSearcher(new MultiReader()));
    return retrieverQuery;
  }

  public static class DummyCollector extends DocCollector {

    public DummyCollector(IndexState indexState) {
      super(
          CollectorCreatorContext.newBuilder(indexState)
              .withQueryFields(Collections.emptyMap())
              .withRequest(SearchRequest.newBuilder().build())
              .build(),
          Collections.emptyList());
    }

    @Override
    public CollectorManager<? extends Collector, ? extends TopDocs> getManager() {
      return null;
    }

    @Override
    public void fillHitRanking(Builder hitResponse, ScoreDoc scoreDoc) {}

    @Override
    public void fillLastHit(SearchState.Builder stateBuilder, ScoreDoc lastHit) {}
  }

  @Override
  protected List<String> getIndices() {
    return Collections.singletonList(DEFAULT_TEST_INDEX);
  }

  @Override
  public FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/registerFieldsBasic.json");
  }

  private SearchContext.Builder getCompleteBuilder() throws IOException {
    IndexState indexState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
    Query query = new MatchAllDocsQuery();
    return SearchContext.newBuilder()
        .setIndexState(indexState)
        .setShardState(indexState.getShard(0))
        .setSearcherAndTaxonomy(new SearcherAndTaxonomy(null, null))
        .setResponseBuilder(SearchResponse.newBuilder())
        .setTimestampSec(1)
        .setStartHit(0)
        .setTopHits(10)
        .setQueryFields(Collections.emptyMap())
        .setRetrieveFields(Collections.emptyMap())
        .setFinalQuery(() -> query)
        .setCollector(new DummyCollector(indexState))
        .setFetchTasks(new FetchTasks(Collections.emptyList()))
        .setRescorers(Collections.emptyList())
        .setDocLookup(indexState.docLookup)
        .setSharedDocContext(new DefaultSharedDocContext());
  }

  @Test
  public void testValid() throws Exception {
    getCompleteBuilder().build(true);
  }

  @Test
  public void testNoValidate() {
    SearchContext.newBuilder().build(false);
  }

  @Test(expected = NullPointerException.class)
  public void testEmpty() {
    SearchContext.newBuilder().build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingIndexState() throws Exception {
    getCompleteBuilder().setIndexState(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingShardState() throws Exception {
    getCompleteBuilder().setShardState(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingDocLookup() throws Exception {
    getCompleteBuilder().setDocLookup(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingSearcher() throws Exception {
    getCompleteBuilder().setSearcherAndTaxonomy(null).build(true);
  }

  @Test(expected = IllegalStateException.class)
  public void testMissingTimestamp() throws Exception {
    getCompleteBuilder().setTimestampSec(-1).build(true);
  }

  @Test(expected = IllegalStateException.class)
  public void testMissingStartHit() throws Exception {
    getCompleteBuilder().setStartHit(-1).build(true);
  }

  @Test(expected = IllegalStateException.class)
  public void testMissingTopHits() throws Exception {
    getCompleteBuilder().setTopHits(-1).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingQueryFields() throws Exception {
    getCompleteBuilder().setQueryFields(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingRetrieveFields() throws Exception {
    getCompleteBuilder().setRetrieveFields(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingFinalQuery() throws Exception {
    getCompleteBuilder().setFinalQuery(null).build(true);
  }

  @Test
  public void testGetQuery() throws Exception {
    Query query = new MatchAllDocsQuery();
    SearchContext context = getCompleteBuilder().setFinalQuery(() -> query).build(true);
    assertSame(query, context.getQuery());
    assertSame(query, context.getRewrittenQuery());
  }

  @Test
  public void testGetQueryBeforeRetrieversRewritten() throws Exception {
    IndexState indexState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
    RetrieverQuery retrieverQuery = new RetrieverQuery(new MatchAllDocsQuery());
    MultiRetrieverContext multiRetrieverContext =
        MultiRetrieverContext.newBuilder()
            .addRetrieverContext(
                RetrieverContext.newBuilder("r1")
                    .retrieverType(RetrieverContext.RetrieverType.TEXT)
                    .retrieverQuery(retrieverQuery)
                    .docCollector(new DummyCollector(indexState))
                    .build())
            .build();
    SearchContext context =
        getCompleteBuilder()
            .setFinalQuery(Suppliers.memoize(multiRetrieverContext::unionRewrittenQueries))
            .setMultiRetrieverContext(multiRetrieverContext)
            .build(true);

    // Not available until the retrievers are rewritten, and the failure is not cached
    assertThrows(IllegalStateException.class, context::getQuery);
    retrieverQuery.rewrite(new IndexSearcher(new MultiReader()));
    Query query = context.getQuery();
    assertSame(query, context.getQuery());
    assertSame(query, context.getRewrittenQuery());
  }

  @Test(expected = NullPointerException.class)
  public void testMissingCollector() throws Exception {
    getCompleteBuilder().setCollector(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingFetchTasks() throws Exception {
    getCompleteBuilder().setFetchTasks(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingRescorers() throws Exception {
    getCompleteBuilder().setRescorers(null).build(true);
  }

  @Test(expected = NullPointerException.class)
  public void testMissingSharedDocContext() throws Exception {
    getCompleteBuilder().setSharedDocContext(null).build(true);
  }

  @Test
  public void testWithMultiRetrieverContext() throws Exception {
    IndexState indexState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
    RetrieverContext retrieverContext =
        RetrieverContext.newBuilder("test_retriever")
            .retrieverType(RetrieverContext.RetrieverType.TEXT)
            .boost(1.0f)
            .retrieverQuery(rewrittenQuery(new MatchAllDocsQuery()))
            .docCollector(new DummyCollector(indexState))
            .build();

    MultiRetrieverContext multiRetrieverContext =
        MultiRetrieverContext.newBuilder().addRetrieverContext(retrieverContext).build();

    SearchContext context =
        getCompleteBuilder().setMultiRetrieverContext(multiRetrieverContext).build(true);

    assertNotNull(context.getMultiRetrieverContext());
    assertNotNull(context.getCollector());
    assertEquals(1, context.getMultiRetrieverContext().getRetrieverContextMap().size());
    assertSame(
        retrieverContext, context.getMultiRetrieverContext().getRetrieverContext("test_retriever"));
  }
}
