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

import static com.yelp.nrtsearch.server.search.collectors.MyTopSuggestDocsCollector.SUGGEST_KEY_FIELD_NAME;
import static org.junit.Assert.assertEquals;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.CompletionQuery;
import com.yelp.nrtsearch.server.grpc.CompletionQueryType;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Test;

/** Completion queries on an index with nested document fields. */
public class CompletionQueryNestedIndexTest extends ServerTestCase {
  private static final String NESTED_INDEX = "nested_index";
  private static final String FLAT_INDEX = "flat_index";

  private static final String SUGGEST_FIELDS =
      """
          {"name": "doc_id", "type": "_ID", "search": true, "store": true},
          {
            "name": "suggest_field",
            "type": "CONTEXT_SUGGEST",
            "storeDocValues": false,
            "multiValued": false,
            "store": true,
            "search": false
          }
      """;

  private static final String NESTED_FIELD =
      """
          ,{
            "name": "reviews",
            "type": "OBJECT",
            "nestedDoc": true,
            "multiValued": true,
            "childFields": [{"name": "text", "type": "TEXT", "search": true}]
          }
      """;

  @Override
  protected List<String> getIndices() {
    return List.of(NESTED_INDEX, FLAT_INDEX);
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    String fields = SUGGEST_FIELDS + (name.equals(NESTED_INDEX) ? NESTED_FIELD : "");
    return getFieldsFromJson("{\"indexName\": \"" + name + "\", \"field\": [" + fields + "]}");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    boolean nested = name.equals(NESTED_INDEX);
    addDocuments(
        Stream.of(
            doc(name, nested, "1", "Magical Pizza", "a", 59),
            doc(name, nested, "2", "Fantastic Pizza", "b", 121),
            doc(name, nested, "3", "Tasty Burger", "a", 34),
            doc(name, nested, "4", "Pizza Palace", "a", 80),
            doc(name, nested, "5", "Pizza Hut", "b", 10)));
  }

  private static AddDocumentRequest doc(
      String index, boolean nested, String id, String value, String context, int weight) {
    String suggest =
        String.format(
            "{\"value\":\"%s\",\"contexts\":[\"%s\"],\"weight\":%d}", value, context, weight);
    AddDocumentRequest.Builder builder =
        AddDocumentRequest.newBuilder()
            .setIndexName(index)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
            .putFields("suggest_field", MultiValuedField.newBuilder().addValue(suggest).build());
    if (nested) {
      builder.putFields(
          "reviews",
          MultiValuedField.newBuilder()
              .addValue("{\"text\": \"great " + value + "\"}")
              .addValue("{\"text\": \"good " + value + "\"}")
              .build());
    }
    return builder.build();
  }

  @Test
  public void testPrefixCompletion() {
    CompletionQuery query =
        CompletionQuery.newBuilder().setField("suggest_field").setText("Pizza").build();
    // ordered by weight
    List<String> expected = List.of("4:Pizza Palace", "5:Pizza Hut");
    assertEquals(expected, suggestions(FLAT_INDEX, query));
    assertEquals(expected, suggestions(NESTED_INDEX, query));
  }

  @Test
  public void testPrefixCompletionSingleHit() {
    CompletionQuery query =
        CompletionQuery.newBuilder().setField("suggest_field").setText("Fant").build();
    List<String> expected = List.of("2:Fantastic Pizza");
    assertEquals(expected, suggestions(FLAT_INDEX, query));
    assertEquals(expected, suggestions(NESTED_INDEX, query));
  }

  @Test
  public void testCompletionWithContext() {
    CompletionQuery.Builder query =
        CompletionQuery.newBuilder().setField("suggest_field").setText("Pizza");
    for (String index : List.of(FLAT_INDEX, NESTED_INDEX)) {
      assertEquals(
          List.of("4:Pizza Palace"), suggestions(index, query.clone().addContexts("a").build()));
      assertEquals(
          List.of("5:Pizza Hut"), suggestions(index, query.clone().addContexts("b").build()));
      assertEquals(List.of(), suggestions(index, query.clone().addContexts("c").build()));
    }
  }

  @Test
  public void testFuzzyCompletion() {
    CompletionQuery query =
        CompletionQuery.newBuilder()
            .setField("suggest_field")
            .setText("Tasti")
            .setQueryType(CompletionQueryType.FUZZY_QUERY)
            .build();
    List<String> expected = List.of("3:Tasty Burger");
    assertEquals(expected, suggestions(FLAT_INDEX, query));
    assertEquals(expected, suggestions(NESTED_INDEX, query));
  }

  private List<String> suggestions(String index, CompletionQuery completionQuery) {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(index)
                    .setTopHits(10)
                    .addRetrieveFields("doc_id")
                    .setQuery(Query.newBuilder().setCompletionQuery(completionQuery).build())
                    .build());
    return response.getHitsList().stream()
        .map(CompletionQueryNestedIndexTest::hitString)
        .collect(Collectors.toList());
  }

  private static String hitString(Hit hit) {
    return hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue()
        + ":"
        + hit.getFieldsOrThrow(SUGGEST_KEY_FIELD_NAME).getFieldValue(0).getTextValue();
  }
}
