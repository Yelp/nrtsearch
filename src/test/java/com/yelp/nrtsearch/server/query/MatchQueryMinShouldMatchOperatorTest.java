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
import com.yelp.nrtsearch.server.grpc.MatchQuery;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Test;

/** Match queries with minimum_should_match combined with the SHOULD and MUST operators. */
public class MatchQueryMinShouldMatchOperatorTest extends ServerTestCase {
  private static final String FIELDS_JSON =
      """
      {
        "indexName": "test_index",
        "field": [
          {"name": "doc_id", "type": "_ID", "search": true, "storeDocValues": true},
          {"name": "text_field", "type": "TEXT", "search": true}
        ]
      }
      """;

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    return getFieldsFromJson(FIELDS_JSON);
  }

  @Override
  protected void initIndex(String name) throws Exception {
    addDocuments(
        Stream.of(
            doc(name, "1", "apple banana cherry"),
            doc(name, "2", "apple banana"),
            doc(name, "3", "apple"),
            doc(name, "4", "banana cherry"),
            doc(name, "5", "date")));
  }

  private static AddDocumentRequest doc(String index, String id, String text) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("text_field", MultiValuedField.newBuilder().addValue(text).build())
        .build();
  }

  @Test
  public void testMustIgnoresMinShouldMatch() {
    Set<String> expected = Set.of("1", "2");
    assertEquals(expected, searchIds("apple banana", MatchOperator.MUST, 0));
    assertEquals(expected, searchIds("apple banana", MatchOperator.MUST, 1));
    assertEquals(expected, searchIds("apple banana", MatchOperator.MUST, 2));
    assertEquals(expected, searchIds("apple banana", MatchOperator.MUST, 3));
  }

  @Test
  public void testMustThreeTermsIgnoresMinShouldMatch() {
    assertEquals(Set.of("1"), searchIds("apple banana cherry", MatchOperator.MUST, 1));
  }

  @Test
  public void testShouldEnforcesMinShouldMatch() {
    String text = "apple banana cherry";
    assertEquals(Set.of("1", "2", "3", "4"), searchIds(text, MatchOperator.SHOULD, 0));
    assertEquals(Set.of("1", "2", "3", "4"), searchIds(text, MatchOperator.SHOULD, 1));
    assertEquals(Set.of("1", "2", "4"), searchIds(text, MatchOperator.SHOULD, 2));
    assertEquals(Set.of("1"), searchIds(text, MatchOperator.SHOULD, 3));
  }

  private Set<String> searchIds(String text, MatchOperator operator, int minShouldMatch) {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(10)
                    .addRetrieveFields("doc_id")
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery(text)
                                    .setOperator(operator)
                                    .setMinimumNumberShouldMatch(minShouldMatch))
                            .build())
                    .build());
    return response.getHitsList().stream()
        .map(hit -> hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue())
        .collect(Collectors.toSet());
  }
}
