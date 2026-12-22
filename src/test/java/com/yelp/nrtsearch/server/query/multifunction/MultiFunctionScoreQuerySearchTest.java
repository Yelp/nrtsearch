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

import com.google.type.LatLng;
import com.yelp.nrtsearch.server.grpc.BooleanClause;
import com.yelp.nrtsearch.server.grpc.BooleanQuery;
import com.yelp.nrtsearch.server.grpc.MatchPhraseQuery;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.BoostMode;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.DecayFunction;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.DecayType;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FilterFunction;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FunctionScoreMode;
import com.yelp.nrtsearch.server.grpc.PrefixQuery;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.Map;
import org.junit.Test;

/** Multi function score query searches: rewriting, min score, pruning and invalid input. */
public class MultiFunctionScoreQuerySearchTest extends MultiFunctionScoreQueryTestBase {

  private static Query prefix(String prefix) {
    return Query.newBuilder()
        .setPrefixQuery(PrefixQuery.newBuilder().setField("text_field").setPrefix(prefix).build())
        .build();
  }

  private static Query phrase(String text) {
    return Query.newBuilder()
        .setMatchPhraseQuery(
            MatchPhraseQuery.newBuilder().setField("text_field").setQuery(text).build())
        .build();
  }

  private static Query bool(BooleanClause... clauses) {
    return Query.newBuilder()
        .setBooleanQuery(BooleanQuery.newBuilder().addAllClauses(List.of(clauses)).build())
        .build();
  }

  private static BooleanClause clause(Query query, BooleanClause.Occur occur) {
    return BooleanClause.newBuilder().setQuery(query).setOccur(occur).build();
  }

  private static Query doubleFieldMinScore(Query inner, float minScore, boolean minExcluded) {
    return mfsq(
        inner,
        List.of(scriptFunction(null, "double_field", 1.0f)),
        FunctionScoreMode.SCORE_MODE_MULTIPLY,
        BoostMode.BOOST_MODE_REPLACE,
        minScore,
        minExcluded);
  }

  @Test
  public void testRewriteInnerQuery() {
    // prefix query rewrites to a constant score query
    SearchResponse response =
        search(
            mfsq(
                prefix("app"),
                List.of(weightFunction(null, 2.0f)),
                FunctionScoreMode.SCORE_MODE_MULTIPLY,
                BoostMode.BOOST_MODE_MULTIPLY),
            true);
    assertScores(response, Map.of("1", 2.0, "2", 2.0, "4", 2.0));
    assertExplainMatchesScore(response);
  }

  @Test
  public void testRewriteFilterQueries() {
    // every function type has a filter that rewrites
    FilterFunction decayFunction =
        FilterFunction.newBuilder()
            .setFilter(prefix("dur"))
            .setDecayFunction(
                DecayFunction.newBuilder()
                    .setFieldName("lat_lon_field")
                    .setDecayType(DecayType.DECAY_TYPE_GUASSIAN)
                    .setGeoPoint(
                        LatLng.newBuilder()
                            .setLatitude(ORIGIN_LAT)
                            .setLongitude(ORIGIN_LON)
                            .build())
                    .setScale("1 km")
                    .setOffset("1000 km")
                    .setDecay(0.5f))
            .build();
    SearchResponse response =
        search(
            mfsq(
                matchAll(),
                List.of(
                    weightFunction(prefix("ban"), 2.0f),
                    scriptFunction(prefix("che"), "double_field", 1.0f),
                    decayFunction),
                FunctionScoreMode.SCORE_MODE_MULTIPLY,
                BoostMode.BOOST_MODE_REPLACE),
            true);
    assertScores(response, Map.of("1", 2.0, "2", 2.0, "3", 6.0, "4", 1.0));
    assertExplainMatchesScore(response);
  }

  @Test
  public void testRewriteInnerAndFilterQueries() {
    SearchResponse response =
        search(
            mfsq(
                prefix("ban"),
                List.of(weightFunction(prefix("che"), 3.0f)),
                FunctionScoreMode.SCORE_MODE_SUM,
                BoostMode.BOOST_MODE_SUM),
            true);
    assertScores(response, Map.of("1", 2.0, "3", 4.0));
    assertExplainMatchesScore(response);
  }

  @Test
  public void testMinScoreIncluded() {
    assertScores(
        search(doubleFieldMinScore(matchAll(), 2.0f, false), false),
        Map.of("2", 2.0, "3", 3.0, "4", 4.0));
  }

  @Test
  public void testMinScoreExcluded() {
    assertScores(
        search(doubleFieldMinScore(matchAll(), 2.0f, true), false), Map.of("3", 3.0, "4", 4.0));
  }

  @Test
  public void testMinScoreAboveAll() {
    assertScores(search(doubleFieldMinScore(matchAll(), 4.0f, true), false), Map.of());
  }

  @Test
  public void testMinScoreTwoPhaseInnerQuery() {
    // phrase queries use a two phase iterator, the phrase must match before the min score check
    assertScores(
        search(doubleFieldMinScore(phrase("banana cherry"), 2.0f, false), false), Map.of("3", 3.0));
    assertScores(search(doubleFieldMinScore(phrase("apple banana"), 2.0f, false), false), Map.of());
    assertScores(
        search(doubleFieldMinScore(phrase("apple apple"), 2.0f, true), false), Map.of("4", 4.0));
  }

  @Test
  public void testMinScoreInConjunction() {
    // the min score query is intersected with another scoring clause
    Query query =
        bool(
            clause(doubleFieldMinScore(matchAll(), 2.0f, false), BooleanClause.Occur.MUST),
            clause(prefix("app"), BooleanClause.Occur.MUST));
    assertScores(search(query, false), Map.of("2", 3.0, "4", 5.0));

    query =
        bool(
            clause(
                doubleFieldMinScore(phrase("apple cherry"), 1.0f, true), BooleanClause.Occur.MUST),
            clause(phrase("cherry"), BooleanClause.Occur.MUST));
    assertScores(
        search(query, false),
        Map.of("2", 2.0 + scoresById(search(phrase("cherry"), false)).get("2")));
  }

  @Test
  public void testMinScoreAsFilter() {
    // a filter clause does not need scores, but the min score must still filter docs
    Query query =
        bool(
            clause(doubleFieldMinScore(matchAll(), 3.0f, false), BooleanClause.Occur.FILTER),
            clause(prefix("app"), BooleanClause.Occur.MUST));
    assertScores(search(query, false), Map.of("4", 1.0));
  }

  @Test
  public void testNoMinScoreAsFilter() {
    // without a min score, the query only filters by the inner query
    Query query =
        bool(
            clause(
                mfsq(
                    match("banana"),
                    List.of(scriptFunction(null, "double_field", 1.0f)),
                    FunctionScoreMode.SCORE_MODE_MULTIPLY,
                    BoostMode.BOOST_MODE_REPLACE),
                BooleanClause.Occur.FILTER),
            clause(prefix("che"), BooleanClause.Occur.MUST));
    assertScores(search(query, false), Map.of("3", 1.0));
  }

  private SearchResponse topScoresSearch(Query query, int topHits) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(topHits)
                .setTotalHitsThreshold(1)
                .addRetrieveFields("doc_id")
                .setQuery(query)
                .build());
  }

  @Test
  public void testTopScoresPruning() {
    SearchResponse response = topScoresSearch(doubleFieldMinScore(matchAll(), 2.0f, false), 1);
    assertScores(response, Map.of("4", 4.0));

    response =
        topScoresSearch(
            bool(
                clause(doubleFieldMinScore(matchAll(), 1.0f, true), BooleanClause.Occur.MUST),
                clause(match("apple"), BooleanClause.Occur.MUST)),
            1);
    assertEquals(1, response.getHitsCount());
    assertEquals(
        "4", response.getHits(0).getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());

    response =
        topScoresSearch(
            bool(
                clause(doubleFieldMinScore(matchAll(), 1.0f, true), BooleanClause.Occur.SHOULD),
                clause(match("banana"), BooleanClause.Occur.SHOULD)),
            2);
    assertEquals(2, response.getHitsCount());
    assertEquals(
        "4", response.getHits(0).getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
    assertEquals(
        "3", response.getHits(1).getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
  }

  @Test
  public void testInnerQueryMatchesNothing() {
    assertScores(search(doubleFieldMinScore(match("zzz"), 0.0f, false), false), Map.of());
    assertScores(search(doubleFieldMinScore(match("zzz"), 1.0f, true), false), Map.of());
  }

  @Test
  public void testNegativeMinScore() {
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () -> search(doubleFieldMinScore(matchAll(), -1.0f, false), false));
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("minScore must be a non-negative number, but got -1.0"));
  }

  @Test
  public void testNegativeFunctionScore() {
    for (BoostMode boostMode :
        List.of(
            BoostMode.BOOST_MODE_MULTIPLY,
            BoostMode.BOOST_MODE_SUM,
            BoostMode.BOOST_MODE_REPLACE)) {
      StatusRuntimeException e =
          assertThrows(
              StatusRuntimeException.class,
              () ->
                  search(
                      mfsq(
                          matchAll(),
                          List.of(scriptFunction(null, "0 - 10", 1.0f)),
                          FunctionScoreMode.SCORE_MODE_MULTIPLY,
                          boostMode),
                      false));
      assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
    }
  }

  @Test
  public void testNaNFunctionScore() {
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () ->
                search(
                    mfsq(
                        matchAll(),
                        List.of(scriptFunction(null, "sqrt(0 - double_field)", 1.0f)),
                        FunctionScoreMode.SCORE_MODE_SUM,
                        BoostMode.BOOST_MODE_SUM),
                    false));
    assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
  }

  @Test
  public void testScriptCompileError() {
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () ->
                search(
                    mfsq(
                        matchAll(),
                        List.of(scriptFunction(null, "not_a_field * 2", 1.0f)),
                        FunctionScoreMode.SCORE_MODE_SUM,
                        BoostMode.BOOST_MODE_SUM),
                    false));
    assertTrue(e.getMessage(), e.getMessage().contains("not_a_field"));
  }
}
