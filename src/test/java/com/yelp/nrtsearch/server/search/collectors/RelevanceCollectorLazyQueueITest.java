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
package com.yelp.nrtsearch.server.search.collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.LastHitInfo;
import com.yelp.nrtsearch.server.grpc.LiveSettingsRequest;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.TermQuery;
import com.yelp.nrtsearch.server.grpc.TotalHits;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.search.AdditionalOptions;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.NoMergePolicy;
import org.junit.Test;

/**
 * Searches through the server with the relevance collector queue preloaded (the default) and not
 * preloaded, which uses {@link org.apache.lucene.search.LazyQueueTopScoreDocCollectorManager}. The
 * results must be the same.
 */
public class RelevanceCollectorLazyQueueITest extends ServerTestCase {
  private static final int NUM_DOCS = 3000;
  private static final int SEGMENT_CHUNK = 500;

  @Override
  protected LiveSettingsRequest getLiveSettings(String name) {
    // one segment per slice, so searches run several slices
    return LiveSettingsRequest.newBuilder().setIndexName(name).setSliceMaxSegments(1).build();
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    List<AddDocumentRequest> chunk = new ArrayList<>();
    for (int i = 0; i < NUM_DOCS; i++) {
      // few distinct term frequency and length combinations, so there are many score ties
      StringBuilder text = new StringBuilder();
      for (int j = 0; j <= i % 3; j++) {
        text.append("vendor ");
      }
      for (int j = 0; j < i % 2; j++) {
        text.append("filler ");
      }
      if (i % 11 == 0) {
        text.append("special ");
      }
      chunk.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields(
                  "doc_id",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(i))
                      .build())
              .putFields(
                  "vendor_name",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(text.toString())
                      .build())
              .build());
      if (chunk.size() == SEGMENT_CHUNK) {
        addDocuments(chunk.stream());
        chunk.clear();
        writer.commit();
      }
    }
  }

  private static Query termQuery(String term) {
    return Query.newBuilder()
        .setTermQuery(TermQuery.newBuilder().setField("vendor_name").setTextValue(term))
        .build();
  }

  private static SearchRequest.Builder request(Query query, int topHits) {
    return SearchRequest.newBuilder()
        .setIndexName(DEFAULT_TEST_INDEX)
        .setTopHits(topHits)
        .addRetrieveFields("doc_id")
        .setQuery(query);
  }

  private static SearchResponse search(SearchRequest.Builder builder, boolean lazy) {
    SearchRequest.Builder copy = builder.clone();
    if (lazy) {
      copy.putAdditionalOptions(AdditionalOptions.PRELOAD_COLLECTOR_QUEUE.name(), "false");
    }
    return getGrpcServer().getBlockingStub().search(copy.build());
  }

  private static void assertSameHits(SearchResponse expected, SearchResponse actual) {
    assertEquals(expected.getHitsCount(), actual.getHitsCount());
    for (int i = 0; i < expected.getHitsCount(); i++) {
      SearchResponse.Hit e = expected.getHits(i);
      SearchResponse.Hit a = actual.getHits(i);
      assertEquals("hit " + i, e.getLuceneDocId(), a.getLuceneDocId());
      assertEquals(
          "hit " + i, Double.doubleToLongBits(e.getScore()), Double.doubleToLongBits(a.getScore()));
      assertEquals("hit " + i, e.getFieldsMap(), a.getFieldsMap());
    }
    assertEquals(
        expected.getSearchState().getLastHitInfo(), actual.getSearchState().getLastHitInfo());
  }

  /** Compare with exact hit counting, where the total hits must also match. */
  private static SearchResponse assertSameExact(SearchRequest.Builder builder) {
    builder.setTotalHitsThreshold(Integer.MAX_VALUE);
    SearchResponse expected = search(builder, false);
    SearchResponse actual = search(builder, true);
    assertSameHits(expected, actual);
    assertEquals(expected.getTotalHits(), actual.getTotalHits());
    assertEquals(TotalHits.Relation.EQUAL_TO, actual.getTotalHits().getRelation());
    return actual;
  }

  @Test
  public void testSlices() throws Exception {
    ShardState shardState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX).getShard(0);
    SearcherTaxonomyManager.SearcherAndTaxonomy s = shardState.acquire();
    try {
      int numLeaves = s.searcher().getIndexReader().leaves().size();
      assertTrue(numLeaves >= NUM_DOCS / SEGMENT_CHUNK);
      assertEquals(numLeaves, s.searcher().getSlices().length);
    } finally {
      shardState.release(s);
    }
  }

  @Test
  public void testSameHits() {
    for (String term : List.of("vendor", "special", "filler")) {
      for (int topHits : new int[] {1, 10, 100}) {
        SearchResponse response = assertSameExact(request(termQuery(term), topHits));
        assertEquals(topHits, response.getHitsCount());
      }
    }
  }

  @Test
  public void testSameHitsDefaultThreshold() {
    // the total hits are a lower bound that depends on the order slices run, so only compare hits
    for (int topHits : new int[] {1, 10, 100}) {
      SearchRequest.Builder builder = request(termQuery("vendor"), topHits);
      SearchResponse expected = search(builder, false);
      SearchResponse actual = search(builder, true);
      assertSameHits(expected, actual);
      assertTrue(actual.getTotalHits().getValue() >= 1000);
      assertTrue(actual.getTotalHits().getValue() <= NUM_DOCS);
    }
  }

  @Test
  public void testSameHitsSmallThreshold() {
    SearchRequest.Builder builder = request(termQuery("vendor"), 10).setTotalHitsThreshold(20);
    SearchResponse expected = search(builder, false);
    SearchResponse actual = search(builder, true);
    assertSameHits(expected, actual);
    assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, actual.getTotalHits().getRelation());
  }

  @Test
  public void testTopHitsLargerThanHitCount() {
    int count = (NUM_DOCS + 10) / 11;
    SearchResponse response = assertSameExact(request(termQuery("special"), count + 100));
    assertEquals(count, response.getHitsCount());
    assertEquals(count, response.getTotalHits().getValue());
  }

  @Test
  public void testNoHits() {
    SearchResponse response = assertSameExact(request(termQuery("missing"), 10));
    assertEquals(0, response.getHitsCount());
    assertEquals(0, response.getTotalHits().getValue());
  }

  @Test
  public void testSearchAfterPages() {
    // page through all the hits, which are mostly score ties
    LastHitInfo after = null;
    int seen = 0;
    int pageSize = 250;
    while (true) {
      SearchRequest.Builder builder = request(termQuery("vendor"), pageSize);
      if (after != null) {
        builder.setSearchAfter(after);
      }
      SearchResponse response = assertSameExact(builder);
      assertEquals(NUM_DOCS, response.getTotalHits().getValue());
      if (response.getHitsCount() == 0) {
        break;
      }
      seen += response.getHitsCount();
      after = response.getSearchState().getLastHitInfo();
    }
    assertEquals(NUM_DOCS, seen);
  }
}
