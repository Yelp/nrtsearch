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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermStates;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.After;
import org.junit.Test;

/** Tests term statistics blending done by {@link BlendedTermQuery}. */
public class BlendedTermQueryTest {
  private Directory directory;
  private DirectoryReader reader;
  private IndexSearcher searcher;

  @After
  public void tearDown() throws IOException {
    if (reader != null) {
      reader.close();
    }
    if (directory != null) {
      directory.close();
    }
  }

  /**
   * Index the given documents, committing a new segment whenever a null document is encountered.
   */
  private void index(List<Map<String, String>> docs) throws IOException {
    directory = new ByteBuffersDirectory();
    IndexWriterConfig config =
        new IndexWriterConfig(new WhitespaceAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(directory, config)) {
      int id = 0;
      for (Map<String, String> fields : docs) {
        if (fields == null) {
          writer.commit();
          continue;
        }
        Document document = new Document();
        document.add(new StringField("id", String.valueOf(id++), Field.Store.YES));
        fields.forEach((name, value) -> document.add(new TextField(name, value, Field.Store.NO)));
        writer.addDocument(document);
      }
    }
    reader = DirectoryReader.open(directory);
    searcher = new IndexSearcher(reader);
  }

  /**
   * Ten documents in two segments, each with one token in fields a, b and c. The term "foo" is in
   * field a for docs 0, 1, 5 and 6, in field b for docs 2 and 7, and never in field c.
   */
  private void indexCommonAndRareFields() throws IOException {
    List<Map<String, String>> docs = new ArrayList<>();
    for (int i = 0; i < 10; ++i) {
      if (i == 5) {
        docs.add(null);
      }
      String a = (i == 0 || i == 1 || i == 5 || i == 6) ? "foo" : "bar";
      String b = (i == 2 || i == 7) ? "foo" : "baz";
      docs.add(Map.of("a", a, "b", b, "c", "qux"));
    }
    index(docs);
    assertEquals(2, reader.leaves().size());
  }

  private static Term[] fooTerms(String... fields) {
    return Arrays.stream(fields).map(f -> new Term(f, "foo")).toArray(Term[]::new);
  }

  private List<String> searchIds(Query query) throws IOException {
    List<String> ids = new ArrayList<>();
    for (ScoreDoc scoreDoc : searcher.search(query, 10).scoreDocs) {
      ids.add(searcher.storedFields().document(scoreDoc.doc).get("id"));
    }
    return ids;
  }

  private static TermStates termStates(Query disjunct) {
    if (disjunct instanceof BoostQuery boostQuery) {
      disjunct = boostQuery.getQuery();
    }
    return ((TermQuery) disjunct).getTermStates();
  }

  private List<Query> rewriteDisjuncts(BlendedTermQuery query) throws IOException {
    Query rewritten = query.rewrite(searcher);
    assertTrue(rewritten instanceof DisjunctionMaxQuery);
    return new ArrayList<>(((DisjunctionMaxQuery) rewritten).getDisjuncts());
  }

  private static TermStates statsForField(List<Query> disjuncts, String field) {
    for (Query disjunct : disjuncts) {
      Query inner = disjunct instanceof BoostQuery bq ? bq.getQuery() : disjunct;
      if (((TermQuery) inner).getTerm().field().equals(field)) {
        return termStates(disjunct);
      }
    }
    throw new AssertionError("No disjunct for field: " + field);
  }

  @Test
  public void testBlendedStatistics() throws IOException {
    indexCommonAndRareFields();
    // terms in increasing doc freq order, so they are reordered for blending
    List<Query> disjuncts =
        rewriteDisjuncts(BlendedTermQuery.dismaxBlendedQuery(fooTerms("c", "b", "a"), null, 0));
    assertEquals(3, disjuncts.size());

    // the most frequent field keeps its doc freq, less frequent fields get one more
    TermStates a = statsForField(disjuncts, "a");
    TermStates b = statsForField(disjuncts, "b");
    TermStates c = statsForField(disjuncts, "c");
    assertEquals(4, a.docFreq());
    assertEquals(5, b.docFreq());
    assertEquals(0, c.docFreq());

    // total term freq is the sum of the adjusted values: max(4, 4) + max(2, 5)
    assertEquals(9, a.totalTermFreq());
    assertEquals(9, b.totalTermFreq());
    assertEquals(0, c.totalTermFreq());
  }

  @Test
  public void testBlendingRanksCommonFieldFirst() throws IOException {
    indexCommonAndRareFields();
    // without blending, the match in the rare field has the highest idf
    Query unblended =
        new DisjunctionMaxQuery(
            List.of(
                new TermQuery(new Term("a", "foo")),
                new TermQuery(new Term("b", "foo")),
                new TermQuery(new Term("c", "foo"))),
            0);
    List<String> unblendedIds = searchIds(unblended);
    assertEquals(6, unblendedIds.size());
    assertEquals(List.of("2", "7"), unblendedIds.subList(0, 2).stream().sorted().toList());

    // blending gives the rare field a lower idf than the common field
    List<String> blendedIds =
        searchIds(BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b", "c"), null, 0));
    assertEquals(6, blendedIds.size());
    assertEquals(List.of("0", "1", "5", "6"), blendedIds.subList(0, 4).stream().sorted().toList());
    assertEquals(List.of("2", "7"), blendedIds.subList(4, 6).stream().sorted().toList());
  }

  @Test
  public void testBoosts() throws IOException {
    indexCommonAndRareFields();
    BlendedTermQuery query =
        BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), new float[] {1f, 10f}, 0);
    List<Query> disjuncts = rewriteDisjuncts(query);
    assertTrue(disjuncts.stream().anyMatch(q -> q instanceof TermQuery));
    BoostQuery boosted =
        (BoostQuery)
            disjuncts.stream().filter(q -> q instanceof BoostQuery).findFirst().orElseThrow();
    assertEquals(10f, boosted.getBoost(), 0);
    assertEquals("b", ((TermQuery) boosted.getQuery()).getTerm().field());

    // the boost outweighs the idf difference
    assertEquals(List.of("2", "7"), searchIds(query).subList(0, 2).stream().sorted().toList());
  }

  @Test
  public void testTieBreaker() throws IOException {
    // doc 0 matches in both fields, doc 1 only in field a
    index(List.of(Map.of("a", "foo", "b", "foo"), Map.of("a", "foo", "b", "bar")));
    float noTie =
        searcher.search(BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0f), 1)
            .scoreDocs[0]
            .score;
    float fullTie =
        searcher.search(BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 1f), 1)
            .scoreDocs[0]
            .score;
    assertTrue(fullTie > noTie);
  }

  @Test
  public void testSingleTermNotBlended() throws IOException {
    indexCommonAndRareFields();
    List<Query> disjuncts =
        rewriteDisjuncts(BlendedTermQuery.dismaxBlendedQuery(fooTerms("b"), null, 0));
    assertEquals(1, disjuncts.size());
    assertEquals(2, termStates(disjuncts.get(0)).docFreq());
    assertEquals(
        List.of("2", "7"), searchIds(BlendedTermQuery.dismaxBlendedQuery(fooTerms("b"), null, 0)));
  }

  @Test
  public void testTermNotInAnyField() throws IOException {
    indexCommonAndRareFields();
    Term[] terms = {new Term("a", "missing"), new Term("b", "missing")};
    List<Query> disjuncts = rewriteDisjuncts(BlendedTermQuery.dismaxBlendedQuery(terms, null, 0));
    for (Query disjunct : disjuncts) {
      assertEquals(0, termStates(disjunct).docFreq());
    }
    assertEquals(List.of(), searchIds(BlendedTermQuery.dismaxBlendedQuery(terms, null, 0)));
  }

  @Test
  public void testDocFreqLimitedBySumTotalTermFreq() throws IOException {
    // field b has a single token in the index, so doc freqs are limited to 1
    index(
        List.of(
            Map.of("a", "foo", "b", "foo"),
            Map.of("a", "foo"),
            Map.of("a", "foo"),
            Map.of("a", "bar")));
    BlendedTermQuery query = BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0);
    List<Query> disjuncts = rewriteDisjuncts(query);
    TermStates a = statsForField(disjuncts, "a");
    TermStates b = statsForField(disjuncts, "b");
    assertEquals(1, a.docFreq());
    assertEquals(1, b.docFreq());
    assertEquals(1, a.totalTermFreq());
    assertEquals(1, b.totalTermFreq());

    // adjusted statistics do not change which documents match
    assertEquals(List.of("0", "1", "2"), searchIds(query).stream().sorted().toList());
  }

  @Test
  public void testMatchesAcrossSegments() throws IOException {
    indexCommonAndRareFields();
    assertEquals(
        List.of("0", "1", "2", "5", "6", "7"),
        searchIds(BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b", "c"), null, 0)).stream()
            .sorted()
            .toList());
  }

  @Test
  public void testConstructorErrors() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> BlendedTermQuery.dismaxBlendedQuery(null, null, 0));
    assertEquals("terms must not be null or empty", e.getMessage());

    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> BlendedTermQuery.dismaxBlendedQuery(new Term[0], null, 0));
    assertEquals("terms must not be null or empty", e.getMessage());

    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), new float[] {1f}, 0));
    assertEquals("boosts must have the same size as terms", e.getMessage());
  }

  @Test
  public void testGetTerms() {
    Term[] terms = fooTerms("a", "b");
    assertEquals(
        Arrays.asList(terms), BlendedTermQuery.dismaxBlendedQuery(terms, null, 0).getTerms());
  }

  @Test
  public void testToString() {
    assertEquals(
        "blended(terms:[a:foo, b:foo])",
        BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0).toString());
    assertEquals(
        "blended(terms:[a:foo^2.0, b:foo])",
        BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), new float[] {2f, 1f}, 0)
            .toString());
  }

  @Test
  public void testEquals() {
    BlendedTermQuery query = BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0);
    assertEquals(query, query);
    // term order does not matter
    BlendedTermQuery reordered = BlendedTermQuery.dismaxBlendedQuery(fooTerms("b", "a"), null, 0);
    assertEquals(query, reordered);
    assertEquals(query.hashCode(), reordered.hashCode());
    // no boosts is the same as boosts of 1
    BlendedTermQuery unitBoosts =
        BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), new float[] {1f, 1f}, 0);
    assertEquals(query, unitBoosts);
    assertEquals(query.hashCode(), unitBoosts.hashCode());

    assertNotEquals(
        query, BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), new float[] {1f, 2f}, 0));
    assertNotEquals(query, BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "c"), null, 0));
    assertNotEquals(query, new TermQuery(new Term("a", "foo")));

    BlendedTermQuery single = BlendedTermQuery.dismaxBlendedQuery(fooTerms("a"), null, 0);
    assertEquals(single, BlendedTermQuery.dismaxBlendedQuery(fooTerms("a"), new float[] {1f}, 0));
    assertNotEquals(
        single, BlendedTermQuery.dismaxBlendedQuery(fooTerms("a"), new float[] {2f}, 0));
  }

  /** Visitor recording consumed terms, accepting only the given fields. */
  private static class RecordingVisitor extends QueryVisitor {
    private final List<String> acceptedFields;
    private final List<Term> consumed = new ArrayList<>();

    RecordingVisitor(List<String> acceptedFields) {
      this.acceptedFields = acceptedFields;
    }

    @Override
    public boolean acceptField(String field) {
      return acceptedFields.contains(field);
    }

    @Override
    public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
      return this;
    }

    @Override
    public void consumeTerms(Query query, Term... terms) {
      consumed.addAll(Arrays.asList(terms));
    }
  }

  @Test
  public void testVisit() {
    BlendedTermQuery query = BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0);
    RecordingVisitor visitor = new RecordingVisitor(List.of("a", "b"));
    query.visit(visitor);
    assertEquals(Arrays.asList(fooTerms("a", "b")), visitor.consumed);
  }

  @Test
  public void testVisitRejectedField() {
    BlendedTermQuery query = BlendedTermQuery.dismaxBlendedQuery(fooTerms("a", "b"), null, 0);
    RecordingVisitor visitor = new RecordingVisitor(List.of("a"));
    query.visit(visitor);
    assertEquals(List.of(), visitor.consumed);
  }
}
