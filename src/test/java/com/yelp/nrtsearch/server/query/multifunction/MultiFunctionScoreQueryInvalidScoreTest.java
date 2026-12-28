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
import static org.junit.Assert.assertThrows;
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
import com.yelp.nrtsearch.server.grpc.QuerySortField;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SortFields;
import com.yelp.nrtsearch.server.grpc.SortType;
import com.yelp.nrtsearch.server.script.js.JsScriptEngine;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import org.junit.Test;

/** Tests that search and explain both reject invalid multi function scores. */
public class MultiFunctionScoreQueryInvalidScoreTest extends ServerTestCase {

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
    addDocuments(
        List.of(
            AddDocumentRequest.newBuilder()
                .setIndexName(name)
                .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
                .putFields("text_field", MultiValuedField.newBuilder().addValue("apple").build())
                .putFields("double_field", MultiValuedField.newBuilder().addValue("1.0").build())
                .build())
            .stream());
  }

  private SearchResponse search(
      String scriptSource, BoostMode boostMode, boolean explain, boolean sortByField) {
    Query query =
        Query.newBuilder()
            .setMultiFunctionScoreQuery(
                MultiFunctionScoreQuery.newBuilder()
                    .setQuery(
                        Query.newBuilder()
                            .setMatchQuery(
                                MatchQuery.newBuilder()
                                    .setField("text_field")
                                    .setQuery("apple")
                                    .build())
                            .build())
                    .addFunctions(
                        MultiFunctionScoreQuery.FilterFunction.newBuilder()
                            .setScript(
                                Script.newBuilder()
                                    .setLang(JsScriptEngine.LANG)
                                    .setSource(scriptSource)
                                    .build())
                            .build())
                    .setScoreMode(FunctionScoreMode.SCORE_MODE_MULTIPLY)
                    .setBoostMode(boostMode)
                    .build())
            .build();
    SearchRequest.Builder builder =
        SearchRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .setTopHits(10)
            .addRetrieveFields("doc_id")
            .setExplain(explain)
            .setQuery(query);
    if (sortByField) {
      // sorting by a field means search does not compute scores, only explain does
      builder.setQuerySort(
          QuerySortField.newBuilder()
              .setFields(
                  SortFields.newBuilder()
                      .addSortedFields(SortType.newBuilder().setFieldName("double_field"))));
    }
    return getGrpcServer().getBlockingStub().search(builder.build());
  }

  private static void assertInvalidScore(StatusRuntimeException e, String invalidScore) {
    assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
    assertTrue(
        e.getMessage(),
        e.getMessage()
            .contains("multi function score query returned an invalid score: " + invalidScore));
  }

  private void assertSearchAndExplainFail(String scriptSource, String invalidScore) {
    // scored search fails, with or without explain
    for (boolean explain : new boolean[] {false, true}) {
      StatusRuntimeException e =
          assertThrows(
              StatusRuntimeException.class,
              () -> search(scriptSource, BoostMode.BOOST_MODE_REPLACE, explain, false));
      assertInvalidScore(e, invalidScore);
    }
    // search without scoring succeeds
    SearchResponse response = search(scriptSource, BoostMode.BOOST_MODE_REPLACE, false, true);
    assertEquals(1, response.getHitsCount());
    // explain computes the score, and must fail the same way
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () -> search(scriptSource, BoostMode.BOOST_MODE_REPLACE, true, true));
    assertInvalidScore(e, invalidScore);
  }

  @Test
  public void testNegativeScore() {
    assertSearchAndExplainFail("0 - 1", "-1.0");
  }

  @Test
  public void testNaNScore() {
    assertSearchAndExplainFail("sqrt(0 - 1)", "NaN");
  }

  @Test
  public void testValidScoreExplains() {
    for (boolean sortByField : new boolean[] {false, true}) {
      SearchResponse response = search("1", BoostMode.BOOST_MODE_REPLACE, true, sortByField);
      assertEquals(1, response.getHitsCount());
      String explain = response.getHits(0).getExplain();
      assertTrue(explain, explain.startsWith("1.0 = "));
    }
  }
}
