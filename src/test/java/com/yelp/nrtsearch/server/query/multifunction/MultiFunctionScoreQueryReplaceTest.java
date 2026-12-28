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
package com.yelp.nrtsearch.server.query.multifunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.MatchQuery;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.BoostMode;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FunctionScoreMode;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.script.js.JsScriptEngine;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.Test;

/** Tests for BOOST_MODE_REPLACE with functions that do or do not read the inner query score. */
public class MultiFunctionScoreQueryReplaceTest extends ServerTestCase {
  private static final double DELTA = 0.00001;

  @Override
  protected List<String> getIndices() {
    return Collections.singletonList(DEFAULT_TEST_INDEX);
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/search/query/multifunction/registerFieldsMFSQ.json");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();
    docs.add(doc(name, "1", "apple banana", "1.0"));
    docs.add(doc(name, "2", "apple cherry cherry", "2.0"));
    docs.add(doc(name, "3", "banana cherry", "3.0"));
    docs.add(doc(name, "4", "apple apple durian", "4.0"));
    addDocuments(docs.stream());
  }

  private static AddDocumentRequest doc(String index, String id, String text, String value) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("text_field", MultiValuedField.newBuilder().addValue(text).build())
        .putFields("double_field", MultiValuedField.newBuilder().addValue(value).build())
        .build();
  }

  private static Query appleQuery() {
    return Query.newBuilder()
        .setMatchQuery(MatchQuery.newBuilder().setField("text_field").setQuery("apple").build())
        .build();
  }

  private static MultiFunctionScoreQuery.FilterFunction scriptFunction(String source) {
    return MultiFunctionScoreQuery.FilterFunction.newBuilder()
        .setScript(Script.newBuilder().setLang(JsScriptEngine.LANG).setSource(source).build())
        .build();
  }

  private static Query replaceQuery(List<MultiFunctionScoreQuery.FilterFunction> functions) {
    return Query.newBuilder()
        .setMultiFunctionScoreQuery(
            MultiFunctionScoreQuery.newBuilder()
                .setQuery(appleQuery())
                .addAllFunctions(functions)
                .setScoreMode(FunctionScoreMode.SCORE_MODE_MULTIPLY)
                .setBoostMode(BoostMode.BOOST_MODE_REPLACE)
                .build())
        .build();
  }

  private SearchResponse search(Query query, boolean explain) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(10)
                .addRetrieveFields("doc_id")
                .setExplain(explain)
                .setQuery(query)
                .build());
  }

  private static Map<String, Hit> hitsById(SearchResponse response) {
    Map<String, Hit> hits = new HashMap<>();
    for (Hit hit : response.getHitsList()) {
      hits.put(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue(), hit);
    }
    return hits;
  }

  private static double explainValue(String explain) {
    return Double.parseDouble(explain.substring(0, explain.indexOf(" = ")));
  }

  private void assertReplaceScores(
      List<MultiFunctionScoreQuery.FilterFunction> functions, double multiplier) {
    Map<String, Hit> innerHits = hitsById(search(appleQuery(), false));
    assertEquals(Set.of("1", "2", "4"), innerHits.keySet());

    for (boolean explain : new boolean[] {false, true}) {
      Map<String, Hit> hits = hitsById(search(replaceQuery(functions), explain));
      assertEquals(innerHits.keySet(), hits.keySet());
      for (Map.Entry<String, Hit> entry : innerHits.entrySet()) {
        double innerScore = entry.getValue().getScore();
        assertTrue(innerScore > 0);
        Hit hit = hits.get(entry.getKey());
        assertEquals(
            "score for doc " + entry.getKey(), innerScore * multiplier, hit.getScore(), DELTA);
        if (explain) {
          assertEquals(hit.getExplain(), hit.getScore(), explainValue(hit.getExplain()), DELTA);
        }
      }
    }
  }

  @Test
  public void testReplaceScriptUsesInnerScore() {
    assertReplaceScores(List.of(scriptFunction("_score")), 1.0);
  }

  @Test
  public void testReplaceScriptUsesInnerScoreWithOtherFunctions() {
    assertReplaceScores(
        List.of(
            MultiFunctionScoreQuery.FilterFunction.newBuilder().setWeight(3).build(),
            scriptFunction("_score * 2")),
        6.0);
  }

  @Test
  public void testReplaceWeightOnly() {
    Map<String, Hit> hits =
        hitsById(
            search(
                replaceQuery(
                    List.of(
                        MultiFunctionScoreQuery.FilterFunction.newBuilder().setWeight(3).build())),
                true));
    assertEquals(Set.of("1", "2", "4"), hits.keySet());
    for (Hit hit : hits.values()) {
      assertEquals(3.0, hit.getScore(), DELTA);
      assertEquals(hit.getExplain(), 3.0, explainValue(hit.getExplain()), DELTA);
    }
  }

  @Test
  public void testReplaceScriptWithoutScore() {
    Map<String, Hit> hits =
        hitsById(search(replaceQuery(List.of(scriptFunction("double_field"))), true));
    assertEquals(Set.of("1", "2", "4"), hits.keySet());
    for (Map.Entry<String, Hit> entry : hits.entrySet()) {
      double expected = Double.parseDouble(entry.getKey());
      assertEquals(expected, entry.getValue().getScore(), DELTA);
      assertEquals(expected, explainValue(entry.getValue().getExplain()), DELTA);
    }
  }

  @Test
  public void testFunctionNeedsScores() {
    assertFalse(new WeightFilterFunction(null, 2.0f).needsScores());
  }
}
