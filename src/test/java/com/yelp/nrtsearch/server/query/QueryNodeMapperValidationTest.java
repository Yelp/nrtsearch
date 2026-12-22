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
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.CompletionQuery;
import com.yelp.nrtsearch.server.grpc.CompletionQueryType;
import com.yelp.nrtsearch.server.grpc.ConstantScoreQuery;
import com.yelp.nrtsearch.server.grpc.CrossIndexQuery;
import com.yelp.nrtsearch.server.grpc.DisjunctionMaxQuery;
import com.yelp.nrtsearch.server.grpc.ExactVectorQuery;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.GeoBoundingBoxQuery;
import com.yelp.nrtsearch.server.grpc.GeoPointQuery;
import com.yelp.nrtsearch.server.grpc.MatchAllQuery;
import com.yelp.nrtsearch.server.grpc.MatchOperator;
import com.yelp.nrtsearch.server.grpc.MatchPhraseQuery;
import com.yelp.nrtsearch.server.grpc.MatchQuery;
import com.yelp.nrtsearch.server.grpc.MinScoreQuery;
import com.yelp.nrtsearch.server.grpc.MultiMatchQuery;
import com.yelp.nrtsearch.server.grpc.MultiMatchQuery.MatchType;
import com.yelp.nrtsearch.server.grpc.NestedQuery;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.RangeQuery;
import com.yelp.nrtsearch.server.grpc.RegexpFlag;
import com.yelp.nrtsearch.server.grpc.RegexpQuery;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.grpc.SpanMultiTermQuery;
import com.yelp.nrtsearch.server.grpc.SpanQuery;
import com.yelp.nrtsearch.server.grpc.TermInSetQuery;
import com.yelp.nrtsearch.server.grpc.TermQuery;
import com.yelp.nrtsearch.server.index.IndexState;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.junit.Test;

/**
 * Tests for {@link QueryNodeMapper} request validation and less common query options. Queries are
 * executed against a small index where behavior matters, and built directly when only the
 * validation error is of interest.
 */
public class QueryNodeMapperValidationTest extends ServerTestCase {
  private static final double SCORE_DELTA = 0.0001;

  /** Completion queries are run against an index without nested documents. */
  private static final String SUGGEST_INDEX = "suggest_index";

  @Override
  protected List<String> getIndices() {
    return List.of(DEFAULT_TEST_INDEX, SUGGEST_INDEX);
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    if (SUGGEST_INDEX.equals(name)) {
      return getFieldsFromResourceFile("/search/query/registerFieldsQueryNodeMapperSuggest.json");
    }
    return getFieldsFromResourceFile("/search/query/registerFieldsQueryNodeMapperValidation.json");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    if (SUGGEST_INDEX.equals(name)) {
      addDocuments(
          Stream.of(
              suggestDoc(name, "1", "Tasty Burger", "ctx_a", 10),
              suggestDoc(name, "2", "Tasty Fries", "ctx_b", 20),
              suggestDoc(name, "3", "Fancy Pizza", "ctx_a", 30)));
      return;
    }
    addDocuments(
        Stream.of(
            doc(name, "1", "apple banana", List.of("a", "shared"), List.of("x", "y")),
            doc(name, "2", "apple cherry", List.of("b", "shared"), List.of("x")),
            doc(name, "3", "banana cherry date", List.of("c"), List.of("y", "y"))));
  }

  private static AddDocumentRequest doc(
      String index, String id, String text, List<String> atoms, List<String> partners) {
    MultiValuedField.Builder partnersField = MultiValuedField.newBuilder();
    for (String partner : partners) {
      partnersField.addValue("{\"name\":\"" + partner + "\"}");
    }
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("text_field", MultiValuedField.newBuilder().addValue(text).build())
        .putFields("atom_field", MultiValuedField.newBuilder().addAllValue(atoms).build())
        .putFields("int_field", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("partners", partnersField.build())
        .build();
  }

  private static AddDocumentRequest suggestDoc(
      String index, String id, String value, String context, int weight) {
    String suggest =
        String.format(
            "{\"value\":\"%s\",\"contexts\":[\"%s\"],\"weight\":%d}", value, context, weight);
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("suggest_field", MultiValuedField.newBuilder().addValue(suggest).build())
        .build();
  }

  private IndexState getIndexState() throws IOException {
    return getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
  }

  private org.apache.lucene.search.Query buildQuery(Query query) throws IOException {
    return QueryNodeMapper.getInstance().getQuery(query, getIndexState());
  }

  private org.apache.lucene.search.Query buildSuggestQuery(Query query) throws IOException {
    return QueryNodeMapper.getInstance()
        .getQuery(query, getGlobalState().getIndexOrThrow(SUGGEST_INDEX));
  }

  private <T extends Throwable> T assertBuildThrows(Class<T> exceptionClass, Query query) {
    return assertThrows(exceptionClass, () -> buildQuery(query));
  }

  private SearchResponse search(Query query) {
    return search(DEFAULT_TEST_INDEX, query);
  }

  private SearchResponse search(String index, Query query) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(index)
                .setTopHits(10)
                .addRetrieveFields("doc_id")
                .setQuery(query)
                .build());
  }

  private static Set<String> ids(SearchResponse response) {
    return response.getHitsList().stream()
        .map(QueryNodeMapperValidationTest::id)
        .collect(Collectors.toSet());
  }

  private static String id(Hit hit) {
    return hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue();
  }

  private static Map<String, Double> scoresById(SearchResponse response) {
    Map<String, Double> scores = new HashMap<>();
    for (Hit hit : response.getHitsList()) {
      scores.put(id(hit), hit.getScore());
    }
    return scores;
  }

  private static Query termQuery(String field, String value) {
    return Query.newBuilder()
        .setTermQuery(TermQuery.newBuilder().setField(field).setTextValue(value))
        .build();
  }

  // ---- boost ----

  @Test
  public void testNegativeBoost() {
    Query query = termQuery("text_field", "apple").toBuilder().setBoost(-1.0f).build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("Boost must be a positive number", e.getMessage());
  }

  @Test
  public void testPositiveBoost() throws IOException {
    Query query = termQuery("text_field", "apple").toBuilder().setBoost(2.5f).build();
    org.apache.lucene.search.Query luceneQuery = buildQuery(query);
    assertTrue(luceneQuery instanceof BoostQuery);
    assertEquals(2.5f, ((BoostQuery) luceneQuery).getBoost(), 0);
  }

  @Test
  public void testQueryWithDocLookup() throws IOException {
    Query query = Query.newBuilder().setMatchAllQuery(MatchAllQuery.newBuilder()).build();
    assertTrue(
        QueryNodeMapper.getInstance().getQuery(query, getIndexState().docLookup)
            instanceof MatchAllDocsQuery);
  }

  @Test
  public void testApplyQueryNestedPathNoPath() throws IOException {
    org.apache.lucene.search.Query luceneQuery = buildQuery(termQuery("text_field", "apple"));
    QueryNodeMapper mapper = QueryNodeMapper.getInstance();
    assertSame(luceneQuery, mapper.applyQueryNestedPath(luceneQuery, getIndexState(), null));
    assertSame(luceneQuery, mapper.applyQueryNestedPath(luceneQuery, getIndexState(), ""));
  }

  // ---- completion queries ----

  private static Query completionQuery(
      CompletionQueryType type, String text, List<String> contexts) {
    return Query.newBuilder()
        .setCompletionQuery(
            CompletionQuery.newBuilder()
                .setField("suggest_field")
                .setQueryType(type)
                .setText(text)
                .addAllContexts(contexts))
        .build();
  }

  @Test
  public void testCompletionPrefixQuery() {
    SearchResponse response =
        search(
            SUGGEST_INDEX, completionQuery(CompletionQueryType.PREFIX_QUERY, "Tasty", List.of()));
    assertEquals(Set.of("1", "2"), ids(response));
  }

  @Test
  public void testCompletionFuzzyQuery() {
    // one edit away from "tasty"
    SearchResponse response =
        search(SUGGEST_INDEX, completionQuery(CompletionQueryType.FUZZY_QUERY, "Tsty", List.of()));
    assertEquals(Set.of("1", "2"), ids(response));

    // a prefix query requires an exact prefix
    response =
        search(SUGGEST_INDEX, completionQuery(CompletionQueryType.PREFIX_QUERY, "Tsty", List.of()));
    assertEquals(Set.of(), ids(response));
  }

  @Test
  public void testCompletionFuzzyQueryWithContext() {
    SearchResponse response =
        search(
            SUGGEST_INDEX,
            completionQuery(CompletionQueryType.FUZZY_QUERY, "Tsty", List.of("ctx_b")));
    assertEquals(Set.of("2"), ids(response));
  }

  @Test
  public void testCompletionUnrecognizedQueryType() {
    Query query =
        Query.newBuilder()
            .setCompletionQuery(
                CompletionQuery.newBuilder()
                    .setField("suggest_field")
                    .setQueryTypeValue(99)
                    .setText("Tasty"))
            .build();
    UnsupportedOperationException e =
        assertThrows(UnsupportedOperationException.class, () -> buildSuggestQuery(query));
    assertTrue(e.getMessage().contains("Unsupported suggest query type received"));
  }

  // ---- nested query ----

  /**
   * Child scores are 1 for partner x and 3 for partner y. Doc 1 has children (x, y), doc 2 has (x)
   * and doc 3 has (y, y).
   */
  private SearchResponse nestedSearch(NestedQuery.ScoreMode scoreMode) {
    Query childQuery =
        Query.newBuilder()
            .setDisjunctionMaxQuery(
                DisjunctionMaxQuery.newBuilder()
                    .addDisjuncts(constantScore(termQuery("partners.name", "x"), 1.0f))
                    .addDisjuncts(constantScore(termQuery("partners.name", "y"), 3.0f)))
            .build();
    return search(
        Query.newBuilder()
            .setNestedQuery(
                NestedQuery.newBuilder()
                    .setPath("partners")
                    .setQuery(childQuery)
                    .setScoreMode(scoreMode))
            .build());
  }

  private static Query constantScore(Query filter, float boost) {
    return Query.newBuilder()
        .setConstantScoreQuery(ConstantScoreQuery.newBuilder().setFilter(filter))
        .setBoost(boost)
        .build();
  }

  private void assertNestedScores(
      NestedQuery.ScoreMode scoreMode, double s1, double s2, double s3) {
    Map<String, Double> scores = scoresById(nestedSearch(scoreMode));
    assertEquals(Set.of("1", "2", "3"), scores.keySet());
    assertEquals(s1, scores.get("1"), SCORE_DELTA);
    assertEquals(s2, scores.get("2"), SCORE_DELTA);
    assertEquals(s3, scores.get("3"), SCORE_DELTA);
  }

  @Test
  public void testNestedScoreModeNone() {
    assertNestedScores(NestedQuery.ScoreMode.NONE, 0, 0, 0);
  }

  @Test
  public void testNestedScoreModeAvg() {
    assertNestedScores(NestedQuery.ScoreMode.AVG, 2, 1, 3);
  }

  @Test
  public void testNestedScoreModeMax() {
    assertNestedScores(NestedQuery.ScoreMode.MAX, 3, 1, 3);
  }

  @Test
  public void testNestedScoreModeMin() {
    assertNestedScores(NestedQuery.ScoreMode.MIN, 1, 1, 3);
  }

  @Test
  public void testNestedScoreModeSum() {
    assertNestedScores(NestedQuery.ScoreMode.SUM, 4, 1, 6);
  }

  @Test
  public void testNestedUnrecognizedScoreMode() {
    Query query =
        Query.newBuilder()
            .setNestedQuery(
                NestedQuery.newBuilder()
                    .setPath("partners")
                    .setQuery(termQuery("partners.name", "x"))
                    .setScoreModeValue(99))
            .build();
    UnsupportedOperationException e = assertBuildThrows(UnsupportedOperationException.class, query);
    assertTrue(e.getMessage().contains("Unsupported score mode received"));
  }

  // ---- term in set ----

  @Test
  public void testTermInSetUnsupportedField() {
    Query query =
        Query.newBuilder()
            .setTermInSetQuery(
                TermInSetQuery.newBuilder()
                    .setField("lat_lon")
                    .setTextTerms(TermInSetQuery.TextTerms.newBuilder().addTerms("a")))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("is not supported for TermInSetQuery"));
  }

  // ---- match queries ----

  private static Query matchQuery(
      String field, String text, MatchOperator operator, int minimumShouldMatch) {
    return Query.newBuilder()
        .setMatchQuery(
            MatchQuery.newBuilder()
                .setField(field)
                .setQuery(text)
                .setOperator(operator)
                .setMinimumNumberShouldMatch(minimumShouldMatch))
        .build();
  }

  @Test
  public void testMatchMinimumShouldMatch() {
    SearchResponse response =
        search(matchQuery("text_field", "apple banana cherry", MatchOperator.SHOULD, 2));
    // each doc contains exactly two of the three terms
    assertEquals(Set.of("1", "2", "3"), ids(response));

    response = search(matchQuery("text_field", "apple banana date", MatchOperator.SHOULD, 2));
    assertEquals(Set.of("1", "3"), ids(response));

    response = search(matchQuery("text_field", "apple banana date", MatchOperator.SHOULD, 3));
    assertEquals(Set.of(), ids(response));
  }

  @Test
  public void testMatchMinimumShouldMatchSingleTerm() {
    // a single term produces a term query, and minimum should match does not apply
    SearchResponse response = search(matchQuery("text_field", "cherry", MatchOperator.SHOULD, 2));
    assertEquals(Set.of("2", "3"), ids(response));
  }

  @Test
  public void testMatchPhraseUnrecognizedZeroTerms() {
    // the standard analyzer produces no tokens for punctuation only text
    Query query =
        Query.newBuilder()
            .setMatchPhraseQuery(
                MatchPhraseQuery.newBuilder()
                    .setField("text_field")
                    .setQuery("!!")
                    .setZeroTermsQueryValue(99))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(
        e.getMessage().contains("ZeroTermsQuery should be NONE_ZERO_TERMS or ALL_ZERO_TERMS"));
  }

  // ---- multi match ----

  @Test
  public void testMultiMatchNegativeFieldBoost() {
    Query query =
        Query.newBuilder()
            .setMultiMatchQuery(
                MultiMatchQuery.newBuilder()
                    .setQuery("apple")
                    .addFields("text_field")
                    .putFieldBoosts("text_field", -1.0f))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("Invalid boost"));
    assertTrue(e.getMessage().contains("text_field"));
  }

  @Test
  public void testMultiMatchUnrecognizedType() {
    Query query =
        Query.newBuilder()
            .setMultiMatchQuery(
                MultiMatchQuery.newBuilder()
                    .setQuery("apple")
                    .addFields("text_field")
                    .setTypeValue(99))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("Unknown multi match type"));
  }

  @Test
  public void testMultiMatchNoFieldsUsesAllFields() {
    // with no fields given, every index field is queried; an analyzer is set so that fields
    // without a search analyzer can still be queried
    Query query =
        Query.newBuilder()
            .setMultiMatchQuery(
                MultiMatchQuery.newBuilder()
                    .setQuery("cherry")
                    .setAnalyzer(
                        com.yelp.nrtsearch.server.grpc.Analyzer.newBuilder()
                            .setPredefined("standard")))
            .build();
    assertEquals(Set.of("2", "3"), ids(search(query)));
  }

  @Test
  public void testMultiMatchCrossFieldsNoFields() {
    DocLookup docLookup = mock(DocLookup.class);
    when(docLookup.getAllFieldNames()).thenReturn(List.of());
    Query query =
        Query.newBuilder()
            .setMultiMatchQuery(
                MultiMatchQuery.newBuilder().setQuery("apple").setType(MatchType.CROSS_FIELDS))
            .build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> QueryNodeMapper.getInstance().getQuery(query, docLookup));
    assertEquals("Could not determine analyzer for query", e.getMessage());
  }

  // ---- field type support ----

  @Test
  public void testRangeQueryUnsupportedField() {
    Query query =
        Query.newBuilder()
            .setRangeQuery(RangeQuery.newBuilder().setField("lat_lon").setLower("0").setUpper("1"))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("Field: lat_lon does not support RangeQuery", e.getMessage());
  }

  @Test
  public void testGeoBoundingBoxUnsupportedField() {
    Query query =
        Query.newBuilder()
            .setGeoBoundingBoxQuery(GeoBoundingBoxQuery.newBuilder().setField("int_field"))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("Field: int_field does not support GeoBoundingBoxQuery", e.getMessage());
  }

  @Test
  public void testGeoPointUnsupportedField() {
    Query query =
        Query.newBuilder()
            .setGeoPointQuery(GeoPointQuery.newBuilder().setField("int_field"))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("int_field"));
    assertTrue(e.getMessage().contains("does not support"));
  }

  @Test
  public void testExactVectorUnsupportedField() {
    Query query =
        Query.newBuilder()
            .setExactVectorQuery(ExactVectorQuery.newBuilder().setField("text_field"))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("Field: text_field does not support ExactVectorQuery", e.getMessage());
  }

  // ---- min score ----

  @Test
  public void testMinScoreMissingQuery() {
    Query query =
        Query.newBuilder().setMinScoreQuery(MinScoreQuery.newBuilder().setMinScore(1.0f)).build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("MinScoreQuery.query must be set", e.getMessage());
  }

  @Test
  public void testMinScoreNegative() {
    Query query =
        Query.newBuilder()
            .setMinScoreQuery(
                MinScoreQuery.newBuilder()
                    .setQuery(termQuery("text_field", "apple"))
                    .setMinScore(-0.5f))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertEquals("MinScoreQuery.min_score must be a non-negative number", e.getMessage());
  }

  // ---- span queries ----

  private static Query regexpSpanQuery(RegexpQuery regexpQuery) {
    return Query.newBuilder()
        .setSpanQuery(
            SpanQuery.newBuilder()
                .setSpanMultiTermQuery(SpanMultiTermQuery.newBuilder().setRegexpQuery(regexpQuery)))
        .build();
  }

  private static Query regexpSpanQuery(String text, RegexpFlag flag) {
    return regexpSpanQuery(
        RegexpQuery.newBuilder().setField("text_field").setText(text).setFlag(flag).build());
  }

  @Test
  public void testRegexpFlagsBasicSyntax() {
    // basic syntax is available regardless of the optional syntax flags
    for (RegexpFlag flag : RegexpFlag.values()) {
      if (flag == RegexpFlag.UNRECOGNIZED) {
        continue;
      }
      assertEquals(flag.name(), Set.of("2", "3"), ids(search(regexpSpanQuery("ch.*y", flag))));
    }
  }

  @Test
  public void testRegexpAnyStringFlag() {
    assertEquals(
        Set.of("1", "2"), ids(search(regexpSpanQuery("app@", RegexpFlag.REGEXP_ANYSTRING))));
    // without the flag, @ is a literal character
    assertEquals(Set.of(), ids(search(regexpSpanQuery("app@", RegexpFlag.REGEXP_NONE))));
  }

  @Test
  public void testRegexpIntersectionFlag() {
    // terms starting with "b" and ending with "a"
    assertEquals(
        Set.of("1", "3"), ids(search(regexpSpanQuery("b.*&.*a", RegexpFlag.REGEXP_INTERSECTION))));
    assertEquals(Set.of(), ids(search(regexpSpanQuery("b.*&.*a", RegexpFlag.REGEXP_NONE))));
  }

  @Test
  public void testRegexpMaxDeterminizedStates() {
    RegexpQuery.Builder builder =
        RegexpQuery.newBuilder().setField("text_field").setText("[a-z]*a[a-z]{10}");
    assertThrows(
        StatusRuntimeException.class,
        () -> search(regexpSpanQuery(builder.setMaxDeterminizedStates(10).build())));

    RegexpQuery.Builder simple =
        RegexpQuery.newBuilder()
            .setField("text_field")
            .setText("da.e")
            .setMaxDeterminizedStates(100);
    assertEquals(Set.of("3"), ids(search(regexpSpanQuery(simple.build()))));
  }

  @Test
  public void testUnrecognizedRewriteMethod() {
    Query query =
        regexpSpanQuery(
            RegexpQuery.newBuilder()
                .setField("text_field")
                .setText("app.*")
                .setRewriteValue(99)
                .build());
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("Unknown rewrite method"));
  }

  @Test
  public void testSpanQueryNotSet() {
    Query query = Query.newBuilder().setSpanQuery(SpanQuery.newBuilder()).build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("Unsupported Span Query"));
  }

  @Test
  public void testSpanMultiTermQueryNotSet() {
    Query query =
        Query.newBuilder()
            .setSpanQuery(
                SpanQuery.newBuilder().setSpanMultiTermQuery(SpanMultiTermQuery.newBuilder()))
            .build();
    IllegalArgumentException e = assertBuildThrows(IllegalArgumentException.class, query);
    assertTrue(e.getMessage().contains("Unsupported Span Multi Query Term Wrapper"));
  }

  // ---- cross index query ----

  private static CrossIndexQuery.Builder selfJoin() {
    return CrossIndexQuery.newBuilder()
        .setIndex(DEFAULT_TEST_INDEX)
        .setPrimaryField("atom_field")
        .setSecondaryField("atom_field")
        .setQuery(termQuery("doc_id", "1"));
  }

  private static Query crossIndex(CrossIndexQuery.Builder builder) {
    return Query.newBuilder().setCrossIndexQuery(builder).build();
  }

  @Test
  public void testCrossIndexRequiresGlobalState() throws IOException {
    DocLookup docLookup = getIndexState().docLookup;
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> QueryNodeMapper.getInstance().getQuery(crossIndex(selfJoin()), docLookup));
    assertTrue(e.getMessage().contains("GlobalState is required"));
  }

  @Test
  public void testCrossIndexEmptyIndex() {
    IllegalArgumentException e =
        assertBuildThrows(IllegalArgumentException.class, crossIndex(selfJoin().setIndex("")));
    assertEquals("CrossIndexQuery.index must not be empty", e.getMessage());
  }

  @Test
  public void testCrossIndexEmptyPrimaryField() {
    IllegalArgumentException e =
        assertBuildThrows(
            IllegalArgumentException.class, crossIndex(selfJoin().setPrimaryField("")));
    assertEquals("CrossIndexQuery.primary_field must not be empty", e.getMessage());
  }

  @Test
  public void testCrossIndexEmptySecondaryField() {
    IllegalArgumentException e =
        assertBuildThrows(
            IllegalArgumentException.class, crossIndex(selfJoin().setSecondaryField("")));
    assertEquals("CrossIndexQuery.secondary_field must not be empty", e.getMessage());
  }

  @Test
  public void testCrossIndexMissingQuery() {
    IllegalArgumentException e =
        assertBuildThrows(IllegalArgumentException.class, crossIndex(selfJoin().clearQuery()));
    assertEquals("CrossIndexQuery.query must be set", e.getMessage());
  }

  @Test
  public void testCrossIndexUnrecognizedScoreMode() {
    IllegalArgumentException e =
        assertBuildThrows(
            IllegalArgumentException.class, crossIndex(selfJoin().setScoreModeValue(99)));
    assertTrue(e.getMessage().contains("Unsupported JoinScoreMode"));
  }

  @Test
  public void testCrossIndexMultiValuedJoin() {
    // doc 1 has atom values (a, shared), which are also in doc 2
    SearchResponse response =
        search(crossIndex(selfJoin().setScoreMode(CrossIndexQuery.JoinScoreMode.JOIN_SCORE_UNSET)));
    assertEquals(Set.of("1", "2"), ids(response));

    response =
        search(
            crossIndex(
                selfJoin()
                    .setQuery(termQuery("doc_id", "3"))
                    .setScoreMode(CrossIndexQuery.JoinScoreMode.JOIN_SCORE_MAX)));
    assertEquals(Set.of("3"), ids(response));
  }
}
