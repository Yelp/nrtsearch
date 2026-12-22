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

import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.BoostMode;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FilterFunction;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FunctionScoreMode;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.query.QueryNodeMapper;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.search.Explanation;
import org.junit.Test;

/** Explain output of multi function score queries, checked against the scores of real searches. */
public class MultiFunctionScoreQueryExplainTest extends MultiFunctionScoreQueryTestBase {
  private static final List<FunctionScoreMode> SCORE_MODES =
      List.of(FunctionScoreMode.SCORE_MODE_MULTIPLY, FunctionScoreMode.SCORE_MODE_SUM);
  private static final List<BoostMode> BOOST_MODES =
      List.of(
          BoostMode.BOOST_MODE_MULTIPLY, BoostMode.BOOST_MODE_SUM, BoostMode.BOOST_MODE_REPLACE);

  // docs 1, 2 and 4 contain "apple"
  private static final Query INNER = match("apple");

  private Map<String, Double> innerScores() {
    Map<String, Double> scores = scoresById(search(INNER, false));
    assertEquals(3, scores.size());
    return scores;
  }

  private static double combine(BoostMode boostMode, double innerScore, double functionScore) {
    return switch (boostMode) {
      case BOOST_MODE_MULTIPLY -> innerScore * functionScore;
      case BOOST_MODE_SUM -> innerScore + functionScore;
      case BOOST_MODE_REPLACE -> functionScore;
      default -> throw new IllegalArgumentException(boostMode.toString());
    };
  }

  private static String boostDescription(BoostMode boostMode) {
    return switch (boostMode) {
      case BOOST_MODE_MULTIPLY -> " = function score, product of:";
      case BOOST_MODE_SUM -> " = sum of";
      case BOOST_MODE_REPLACE -> " = Ignoring query score, function score of";
      default -> throw new IllegalArgumentException(boostMode.toString());
    };
  }

  /**
   * Run the query with explain for every score and boost mode, then check that each hit has the
   * expected score, and an explanation with that value and the expected boost mode description.
   */
  private void verifyAllModes(
      List<FilterFunction> functions,
      Function<FunctionScoreMode, Map<String, Double>> functionScores,
      ExplainCheck explainCheck) {
    Map<String, Double> innerScores = innerScores();
    for (FunctionScoreMode scoreMode : SCORE_MODES) {
      for (BoostMode boostMode : BOOST_MODES) {
        SearchResponse response = search(mfsq(INNER, functions, scoreMode, boostMode), true);
        Map<String, Double> expected = new HashMap<>();
        Map<String, Double> factors = functionScores.apply(scoreMode);
        for (Map.Entry<String, Double> entry : innerScores.entrySet()) {
          expected.put(
              entry.getKey(), combine(boostMode, entry.getValue(), factors.get(entry.getKey())));
        }
        assertScores(response, expected);
        assertExplainMatchesScore(response);
        Map<String, String> explain = explainById(response);
        for (Map.Entry<String, String> entry : explain.entrySet()) {
          String firstLine = entry.getValue().lines().findFirst().orElseThrow();
          assertTrue(firstLine, firstLine.endsWith(boostDescription(boostMode)));
          explainCheck.check(scoreMode, entry.getKey(), entry.getValue());
        }
      }
    }
  }

  @FunctionalInterface
  private interface ExplainCheck {
    void check(FunctionScoreMode scoreMode, String docId, String explain);
  }

  @Test
  public void testExplain_noFunctionMatched() {
    verifyAllModes(
        List.of(weightFunction(match("zzz"), 2.0f), weightFunction(match("banana cherry"), 3.0f)),
        scoreMode -> Map.of("1", 3.0, "2", 3.0, "4", 1.0),
        (scoreMode, docId, explain) -> {
          if (docId.equals("4")) {
            assertTrue(explain, explain.contains("1.0 = No function matched"));
          } else {
            assertFalse(explain, explain.contains("No function matched"));
          }
        });
  }

  @Test
  public void testExplain_allNoFunctionMatched() {
    verifyAllModes(
        List.of(weightFunction(match("zzz"), 2.0f)),
        scoreMode -> Map.of("1", 1.0, "2", 1.0, "4", 1.0),
        (scoreMode, docId, explain) ->
            assertTrue(explain, explain.contains("1.0 = No function matched")));
  }

  @Test
  public void testExplain_singleFunction() {
    verifyAllModes(
        List.of(weightFunction(null, 3.0f)),
        scoreMode -> Map.of("1", 3.0, "2", 3.0, "4", 3.0),
        (scoreMode, docId, explain) -> {
          // a single unfiltered function is explained directly, without a score mode wrapper
          assertFalse(explain, explain.contains("score mode ["));
          assertFalse(explain, explain.contains("match filter"));
          assertTrue(explain, explain.contains("3.0 = weight"));
        });
  }

  @Test
  public void testExplain_singleScriptFunction() {
    verifyAllModes(
        List.of(scriptFunction(null, "double_field", 2.0f)),
        scoreMode -> Map.of("1", 2.0, "2", 4.0, "4", 8.0),
        (scoreMode, docId, explain) -> {
          assertFalse(explain, explain.contains("score mode ["));
          assertTrue(explain, explain.contains("script score function"));
        });
  }

  @Test
  public void testExplain_filteredFunction() {
    verifyAllModes(
        List.of(weightFunction(match("banana"), 2.0f)),
        scoreMode -> Map.of("1", 2.0, "2", 1.0, "4", 1.0),
        (scoreMode, docId, explain) -> {
          if (docId.equals("1")) {
            assertTrue(explain, explain.contains("match filter: text_field:banana"));
            assertFalse(explain, explain.contains("No function matched"));
          } else {
            assertTrue(explain, explain.contains("1.0 = No function matched"));
            assertFalse(explain, explain.contains("match filter"));
          }
        });
  }

  @Test
  public void testExplain_severalFunctions() {
    verifyAllModes(
        List.of(
            weightFunction(match("banana"), 2.0f),
            scriptFunction(null, "double_field", 1.0f),
            weightFunction(match("durian"), 5.0f)),
        scoreMode ->
            scoreMode == FunctionScoreMode.SCORE_MODE_MULTIPLY
                ? Map.of("1", 2.0, "2", 2.0, "4", 20.0)
                : Map.of("1", 3.0, "2", 2.0, "4", 9.0),
        (scoreMode, docId, explain) -> {
          assertTrue(
              explain,
              explain.contains(
                  "function score, score mode [" + scoreMode.toString().toLowerCase() + "]"));
          assertTrue(explain, explain.contains("script score function"));
          assertEquals(
              explain, docId.equals("1"), explain.contains("match filter: text_field:banana"));
          assertEquals(
              explain, docId.equals("4"), explain.contains("match filter: text_field:durian"));
        });
  }

  @Test
  public void testExplain_severalFunctionsNoneMatched() {
    verifyAllModes(
        List.of(weightFunction(match("zzz"), 2.0f), weightFunction(match("yyy"), 5.0f)),
        scoreMode -> Map.of("1", 1.0, "2", 1.0, "4", 1.0),
        (scoreMode, docId, explain) -> {
          assertTrue(explain, explain.contains("1.0 = No function matched"));
          assertFalse(explain, explain.contains("score mode ["));
        });
  }

  @Test
  public void testExplain_scriptUsingScore() {
    Map<String, Double> innerScores = innerScores();
    for (FunctionScoreMode scoreMode : SCORE_MODES) {
      // BOOST_MODE_REPLACE is left out, the script _score is 0 in that mode
      for (BoostMode boostMode : List.of(BoostMode.BOOST_MODE_MULTIPLY, BoostMode.BOOST_MODE_SUM)) {
        SearchResponse response =
            search(
                mfsq(
                    INNER,
                    List.of(scriptFunction(null, "_score * 2", 1.0f), weightFunction(null, 3.0f)),
                    scoreMode,
                    boostMode),
                true);
        Map<String, Double> expected = new HashMap<>();
        for (Map.Entry<String, Double> entry : innerScores.entrySet()) {
          double inner = entry.getValue();
          double functionScore =
              scoreMode == FunctionScoreMode.SCORE_MODE_MULTIPLY ? inner * 2 * 3 : inner * 2 + 3;
          expected.put(entry.getKey(), combine(boostMode, inner, functionScore));
        }
        assertScores(response, expected);
        assertExplainMatchesScore(response);
      }
    }
  }

  @Test
  public void testExplain_noFunctions() {
    SearchResponse response =
        search(
            mfsq(INNER, List.of(), FunctionScoreMode.SCORE_MODE_SUM, BoostMode.BOOST_MODE_MULTIPLY),
            true);
    assertScores(response, innerScores());
    assertExplainMatchesScore(response);
    for (Hit hit : response.getHitsList()) {
      assertTrue(hit.getExplain(), hit.getExplain().contains("weight(text_field:apple"));
      assertFalse(hit.getExplain(), hit.getExplain().contains("function score"));
    }
  }

  @Test
  public void testExplain_singleFunctionWithMinScore() {
    // docs 2 and 4 have double_field >= 2
    SearchResponse response =
        search(
            mfsq(
                INNER,
                List.of(scriptFunction(null, "double_field", 1.0f)),
                FunctionScoreMode.SCORE_MODE_MULTIPLY,
                BoostMode.BOOST_MODE_REPLACE,
                2.0f,
                false),
            true);
    assertScores(response, Map.of("2", 2.0, "4", 4.0));
    assertExplainMatchesScore(response);
    for (Hit hit : response.getHitsList()) {
      assertFalse(hit.getExplain(), hit.getExplain().contains("Score value is too low"));
    }
  }

  /** Explain docs that are not hits directly with the index searcher. */
  @Test
  public void testExplain_notMatchingDocs() throws Exception {
    Map<String, Integer> luceneIds = new HashMap<>();
    for (Hit hit : search(matchAll(), false).getHitsList()) {
      luceneIds.put(
          hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue(), hit.getLuceneDocId());
    }
    Query query =
        mfsq(
            INNER,
            List.of(scriptFunction(null, "double_field", 1.0f)),
            FunctionScoreMode.SCORE_MODE_MULTIPLY,
            BoostMode.BOOST_MODE_REPLACE,
            2.0f,
            true);

    IndexState indexState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
    SearcherAndTaxonomy s = indexState.getShard(0).acquire();
    try {
      org.apache.lucene.search.Query luceneQuery =
          QueryNodeMapper.getInstance().getQuery(query, indexState);

      // doc 3 does not match the inner query
      Explanation notInner = s.searcher().explain(luceneQuery, luceneIds.get("3"));
      assertFalse(notInner.isMatch());
      assertTrue(notInner.toString(), notInner.toString().contains("no matching term"));

      // doc 1 and doc 2 match the inner query, but their scores (1.0, 2.0) do not pass the
      // excluded min score of 2.0
      for (String id : List.of("1", "2")) {
        Explanation tooLow = s.searcher().explain(luceneQuery, luceneIds.get(id));
        assertFalse(tooLow.isMatch());
        assertTrue(
            tooLow.getDescription(),
            tooLow
                .getDescription()
                .startsWith("Score value is too low, expected at least 2.0 (excluded) but got"));
      }

      // doc 4 passes
      Explanation match = s.searcher().explain(luceneQuery, luceneIds.get("4"));
      assertTrue(match.isMatch());
      assertEquals(4.0, match.getValue().doubleValue(), DELTA);
    } finally {
      indexState.getShard(0).release(s);
    }
  }
}
