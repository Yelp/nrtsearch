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
package com.yelp.nrtsearch.server.query;

import static org.junit.Assert.assertEquals;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.MatchOperator;
import com.yelp.nrtsearch.server.grpc.MultiMatchQuery;
import com.yelp.nrtsearch.server.grpc.MultiMatchQuery.MatchType;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.RefreshRequest;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.index.ShardState;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.NoMergePolicy;
import org.junit.Test;

/**
 * Cross fields queries over an index with several segments, where some segments do not contain the
 * query term in every field. Results are compared to an index with the same documents in a single
 * segment.
 */
public class CrossFieldsMultiSegmentTest extends ServerTestCase {
  private static final String MULTI_SEGMENT_INDEX = "multi_segment_index";
  private static final String SINGLE_SEGMENT_INDEX = "single_segment_index";

  // doc_id, field1, field2
  // segment 0 has no "apple" in field2, segment 1 has no "apple" in field1, segment 2 has no
  // "apple" in either field for doc 4
  private static final List<List<String[]>> SEGMENTS =
      List.of(
          List.of(new String[] {"0", "apple", "banana"}, new String[] {"1", "apple pie", "cherry"}),
          List.of(
              new String[] {"2", "banana", "apple"}, new String[] {"3", "cherry", "apple apple"}),
          List.of(new String[] {"4", "banana", "cherry"}, new String[] {"5", "apple", "apple"}));

  @Override
  protected List<String> getIndices() {
    return List.of(MULTI_SEGMENT_INDEX, SINGLE_SEGMENT_INDEX);
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/search/query/registerFieldsCrossFields.json").toBuilder()
        .setIndexName(name)
        .build();
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    // keep the segments separate
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    if (name.equals(MULTI_SEGMENT_INDEX)) {
      for (List<String[]> segment : SEGMENTS) {
        addDocuments(segment.stream().map(doc -> toRequest(name, doc)));
        writer.commit();
        getGrpcServer()
            .getBlockingStub()
            .refresh(RefreshRequest.newBuilder().setIndexName(name).build());
      }
    } else {
      addDocuments(SEGMENTS.stream().flatMap(List::stream).map(doc -> toRequest(name, doc)));
    }
  }

  private static AddDocumentRequest toRequest(String index, String[] doc) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(doc[0]).build())
        .putFields("field1", MultiValuedField.newBuilder().addValue(doc[1]).build())
        .putFields("field2", MultiValuedField.newBuilder().addValue(doc[2]).build())
        .build();
  }

  private int numSegments(String index) throws IOException {
    ShardState shardState = getGlobalState().getIndexOrThrow(index).getShard(0);
    SearcherTaxonomyManager.SearcherAndTaxonomy s = shardState.acquire();
    try {
      return s.searcher().getIndexReader().leaves().size();
    } finally {
      shardState.release(s);
    }
  }

  @Test
  public void testSegmentCounts() throws IOException {
    assertEquals(3, numSegments(MULTI_SEGMENT_INDEX));
    assertEquals(1, numSegments(SINGLE_SEGMENT_INDEX));
  }

  @Test
  public void testTermMissingFromSegmentField() throws IOException {
    MultiMatchQuery query =
        MultiMatchQuery.newBuilder()
            .setQuery("apple")
            .setType(MatchType.CROSS_FIELDS)
            .addFields("field1")
            .addFields("field2")
            .build();
    assertSameResults(query, "0", "1", "2", "3", "5");
  }

  @Test
  public void testMultipleTermsMissingFromSegmentField() throws IOException {
    MultiMatchQuery query =
        MultiMatchQuery.newBuilder()
            .setQuery("apple cherry")
            .setType(MatchType.CROSS_FIELDS)
            .addFields("field1")
            .addFields("field2")
            .setOperator(MatchOperator.MUST)
            .build();
    assertSameResults(query, "1", "3");
  }

  @Test
  public void testTieBreakerAndBoost() throws IOException {
    MultiMatchQuery query =
        MultiMatchQuery.newBuilder()
            .setQuery("apple")
            .setType(MatchType.CROSS_FIELDS)
            .addFields("field1")
            .addFields("field2")
            .putFieldBoosts("field2", 2.0f)
            .setTieBreakerMultiplier(0.5f)
            .build();
    assertSameResults(query, "0", "1", "2", "3", "5");
  }

  private void assertSameResults(MultiMatchQuery query, String... expectedIds) throws IOException {
    assertEquals(3, numSegments(MULTI_SEGMENT_INDEX));
    Map<String, Double> multiSegmentScores = scoresById(doQuery(MULTI_SEGMENT_INDEX, query));
    Map<String, Double> singleSegmentScores = scoresById(doQuery(SINGLE_SEGMENT_INDEX, query));
    assertEquals(Set.of(expectedIds), multiSegmentScores.keySet());
    assertEquals(singleSegmentScores.keySet(), multiSegmentScores.keySet());
    for (Map.Entry<String, Double> entry : singleSegmentScores.entrySet()) {
      assertEquals(
          "score for doc " + entry.getKey(),
          entry.getValue(),
          multiSegmentScores.get(entry.getKey()),
          1e-6);
    }
  }

  private static Map<String, Double> scoresById(SearchResponse response) {
    Map<String, Double> scores = new HashMap<>();
    for (Hit hit : response.getHitsList()) {
      scores.put(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue(), hit.getScore());
    }
    return scores;
  }

  private SearchResponse doQuery(String index, MultiMatchQuery multiMatchQuery) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(index)
                .setTopHits(10)
                .addRetrieveFields("doc_id")
                .setQuery(Query.newBuilder().setMultiMatchQuery(multiMatchQuery).build())
                .build());
  }
}
