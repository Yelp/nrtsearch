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

/** Shared index and helpers for tests that run multi function score queries over real data. */
public abstract class MultiFunctionScoreQueryTestBase extends ServerTestCase {
  static final double DELTA = 0.00001;

  // San Francisco, used as the decay origin
  static final double ORIGIN_LAT = 37.7749;
  static final double ORIGIN_LON = -122.4194;

  @Override
  protected List<String> getIndices() {
    return Collections.singletonList(DEFAULT_TEST_INDEX);
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/search/query/multifunction/registerFieldsMFSQCoverage.json");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();
    // at the origin
    docs.add(doc(name, "1", "apple banana", "1.0", ORIGIN_LAT, ORIGIN_LON));
    // Oakland, about 13 km from the origin
    docs.add(doc(name, "2", "apple cherry", "2.0", 37.8044, -122.2712));
    // no geo value
    docs.add(doc(name, "3", "banana cherry", "3.0", null, null));
    // Los Angeles, about 559 km from the origin
    docs.add(doc(name, "4", "apple apple durian", "4.0", 34.0522, -118.2437));
    addDocuments(docs.stream());
  }

  private static AddDocumentRequest doc(
      String index, String id, String text, String doubleValue, Double lat, Double lon) {
    AddDocumentRequest.Builder builder =
        AddDocumentRequest.newBuilder()
            .setIndexName(index)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
            .putFields("text_field", MultiValuedField.newBuilder().addValue(text).build())
            .putFields("double_field", MultiValuedField.newBuilder().addValue(doubleValue).build());
    if (lat != null) {
      builder.putFields(
          "lat_lon_field",
          MultiValuedField.newBuilder()
              .addValue(Double.toString(lat))
              .addValue(Double.toString(lon))
              .build());
    }
    return builder.build();
  }

  static Query matchAll() {
    return Query.newBuilder().build();
  }

  static Query match(String text) {
    return Query.newBuilder()
        .setMatchQuery(MatchQuery.newBuilder().setField("text_field").setQuery(text).build())
        .build();
  }

  static Script script(String source) {
    return Script.newBuilder().setLang(JsScriptEngine.LANG).setSource(source).build();
  }

  static MultiFunctionScoreQuery.FilterFunction weightFunction(Query filter, float weight) {
    MultiFunctionScoreQuery.FilterFunction.Builder builder =
        MultiFunctionScoreQuery.FilterFunction.newBuilder().setWeight(weight);
    if (filter != null) {
      builder.setFilter(filter);
    }
    return builder.build();
  }

  static MultiFunctionScoreQuery.FilterFunction scriptFunction(
      Query filter, String source, float weight) {
    MultiFunctionScoreQuery.FilterFunction.Builder builder =
        MultiFunctionScoreQuery.FilterFunction.newBuilder()
            .setScript(script(source))
            .setWeight(weight);
    if (filter != null) {
      builder.setFilter(filter);
    }
    return builder.build();
  }

  static Query mfsq(
      Query inner,
      List<MultiFunctionScoreQuery.FilterFunction> functions,
      FunctionScoreMode scoreMode,
      BoostMode boostMode) {
    return mfsq(inner, functions, scoreMode, boostMode, 0, false);
  }

  static Query mfsq(
      Query inner,
      List<MultiFunctionScoreQuery.FilterFunction> functions,
      FunctionScoreMode scoreMode,
      BoostMode boostMode,
      float minScore,
      boolean minExcluded) {
    return Query.newBuilder()
        .setMultiFunctionScoreQuery(
            MultiFunctionScoreQuery.newBuilder()
                .setQuery(inner)
                .addAllFunctions(functions)
                .setScoreMode(scoreMode)
                .setBoostMode(boostMode)
                .setMinScore(minScore)
                .setMinExcluded(minExcluded)
                .build())
        .build();
  }

  SearchResponse search(Query query, boolean explain) {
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

  /** Get hit scores keyed by doc id. */
  static Map<String, Double> scoresById(SearchResponse response) {
    Map<String, Double> scores = new HashMap<>();
    for (Hit hit : response.getHitsList()) {
      scores.put(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue(), hit.getScore());
    }
    return scores;
  }

  /** Get hit explanations keyed by doc id. */
  static Map<String, String> explainById(SearchResponse response) {
    Map<String, String> explain = new HashMap<>();
    for (Hit hit : response.getHitsList()) {
      explain.put(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue(), hit.getExplain());
    }
    return explain;
  }

  static void assertScores(SearchResponse response, Map<String, Double> expected) {
    Map<String, Double> actual = scoresById(response);
    assertEquals(expected.keySet(), actual.keySet());
    for (Map.Entry<String, Double> entry : expected.entrySet()) {
      assertEquals(
          "score for doc " + entry.getKey(), entry.getValue(), actual.get(entry.getKey()), DELTA);
    }
  }

  /** The top level value of a string explanation, which starts with "<value> = <description>". */
  static double explainValue(String explain) {
    return Double.parseDouble(explain.substring(0, explain.indexOf(" = ")));
  }

  /** Verify every hit has an explanation whose value is the hit score. */
  static void assertExplainMatchesScore(SearchResponse response) {
    assertTrue(response.getHitsCount() > 0);
    for (Hit hit : response.getHitsList()) {
      String explain = hit.getExplain();
      assertEquals(explain, hit.getScore(), explainValue(explain), DELTA);
    }
  }
}
