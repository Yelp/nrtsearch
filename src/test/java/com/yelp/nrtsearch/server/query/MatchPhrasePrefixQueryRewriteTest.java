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
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests {@link MatchPhrasePrefixQuery} rewriting and string representation against a Lucene index
 * with several segments, one of which does not contain the queried field.
 */
public class MatchPhrasePrefixQueryRewriteTest {
  private static final String FIELD = "body";

  private static Directory directory;
  private static DirectoryReader reader;
  private static IndexSearcher searcher;

  @BeforeClass
  public static void setUpIndex() throws IOException {
    directory = new ByteBuffersDirectory();
    IndexWriterConfig config =
        new IndexWriterConfig(new StandardAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(directory, config)) {
      // segment without the queried field
      writer.addDocument(doc("0", null));
      writer.commit();
      writer.addDocument(doc("1", "quick brown fox"));
      writer.addDocument(doc("2", "quick brown fax"));
      writer.commit();
      writer.addDocument(doc("3", "quick red fox"));
      writer.addDocument(doc("4", "slow brown fox"));
      writer.commit();
    }
    reader = DirectoryReader.open(directory);
    searcher = new IndexSearcher(reader);
  }

  @AfterClass
  public static void tearDownIndex() throws IOException {
    reader.close();
    directory.close();
  }

  private static Document doc(String id, String body) {
    Document document = new Document();
    document.add(new StringField("id", id, Field.Store.YES));
    if (body != null) {
      document.add(new TextField(FIELD, body, Field.Store.NO));
    }
    return document;
  }

  private static Term[] terms(String... values) {
    return Arrays.stream(values).map(v -> new Term(FIELD, v)).toArray(Term[]::new);
  }

  private static MatchPhrasePrefixQuery query(int maxExpansions, int slop, Term[]... termArrays) {
    ArrayList<Term[]> arrays = new ArrayList<>(Arrays.asList(termArrays));
    ArrayList<Integer> positions = new ArrayList<>();
    for (int i = 0; i < termArrays.length; ++i) {
      positions.add(i);
    }
    return new MatchPhrasePrefixQuery(FIELD, arrays, positions, maxExpansions, slop);
  }

  private static List<String> ids(Query query) throws IOException {
    List<String> ids = new ArrayList<>();
    for (var scoreDoc : searcher.search(query, 10).scoreDocs) {
      ids.add(searcher.storedFields().document(scoreDoc.doc).get("id"));
    }
    ids.sort(String::compareTo);
    return ids;
  }

  // ---- rewrite ----

  @Test
  public void testPrefixOnly() throws IOException {
    assertEquals(List.of("1", "2", "3"), ids(query(50, 0, terms("qu"))));
    assertEquals(List.of("1", "2", "3", "4"), ids(query(50, 0, terms("f"))));
  }

  @Test
  public void testPhrasePrefix() throws IOException {
    assertEquals(List.of("1", "2"), ids(query(50, 0, terms("quick"), terms("brown"), terms("f"))));
    assertEquals(List.of("1", "4"), ids(query(50, 0, terms("brown"), terms("fo"))));
  }

  @Test
  public void testPhrasePrefixSlop() throws IOException {
    assertEquals(List.of(), ids(query(50, 0, terms("quick"), terms("fo"))));
    assertEquals(List.of("1", "3"), ids(query(50, 1, terms("quick"), terms("fo"))));
  }

  @Test
  public void testRewriteExpandsPrefix() throws IOException {
    Query rewritten = query(50, 0, terms("brown"), terms("f")).rewrite(searcher);
    assertTrue(rewritten instanceof MultiPhraseQuery);
    Term[][] termArrays = ((MultiPhraseQuery) rewritten).getTermArrays();
    assertEquals(2, termArrays.length);
    assertEquals(Arrays.asList(terms("brown")), Arrays.asList(termArrays[0]));
    assertEquals(
        List.of("fax", "fox"), Arrays.stream(termArrays[1]).map(Term::text).sorted().toList());
  }

  @Test
  public void testRewriteMaxExpansions() throws IOException {
    // index terms are visited in sorted order, so only "fax" is used
    Query rewritten = query(1, 0, terms("brown"), terms("f")).rewrite(searcher);
    Term[][] termArrays = ((MultiPhraseQuery) rewritten).getTermArrays();
    assertEquals(List.of("fax"), Arrays.stream(termArrays[1]).map(Term::text).toList());
    assertEquals(List.of("2"), ids(query(1, 0, terms("brown"), terms("f"))));
  }

  @Test
  public void testPrefixNoExpansions() throws IOException {
    Query rewritten = query(50, 0, terms("zzz")).rewrite(searcher);
    assertTrue(rewritten instanceof MatchNoDocsQuery);
    assertEquals(List.of(), ids(query(50, 0, terms("zzz"))));
  }

  @Test
  public void testPhrasePrefixNoExpansions() throws IOException {
    // rewritten to a non matching query that still contains the phrase terms
    Query rewritten = query(50, 0, terms("quick"), terms("zzz")).rewrite(searcher);
    assertTrue(rewritten instanceof BooleanQuery);
    List<BooleanClause> clauses = ((BooleanQuery) rewritten).clauses();
    assertEquals(2, clauses.size());
    assertTrue(clauses.stream().allMatch(c -> c.occur() == BooleanClause.Occur.MUST));
    assertTrue(
        clauses.stream()
            .anyMatch(
                c ->
                    c.query() instanceof MultiPhraseQuery mpq
                        && Arrays.equals(mpq.getTermArrays()[0], terms("quick"))));
    assertTrue(clauses.stream().anyMatch(c -> c.query() instanceof MatchNoDocsQuery));
    assertEquals(List.of(), ids(query(50, 0, terms("quick"), terms("zzz"))));
  }

  @Test
  public void testPrefixPastLastTerm() throws IOException {
    // seeking past the last term in each segment
    assertEquals(List.of(), ids(query(50, 0, terms("zzz"), terms("zzz"))));
  }

  @Test
  public void testNoTerms() throws IOException {
    MatchPhrasePrefixQuery empty =
        new MatchPhrasePrefixQuery(FIELD, new ArrayList<>(), new ArrayList<>(), 50, 0);
    assertTrue(empty.rewrite(searcher) instanceof MatchNoDocsQuery);
  }

  @Test
  public void testFieldNotInIndex() throws IOException {
    ArrayList<Term[]> termArrays = new ArrayList<>();
    termArrays.add(new Term[] {new Term("missing", "qu")});
    ArrayList<Integer> positions = new ArrayList<>(List.of(0));
    Query query = new MatchPhrasePrefixQuery("missing", termArrays, positions, 50, 0);
    assertTrue(query.rewrite(searcher) instanceof MatchNoDocsQuery);
  }

  // ---- toString ----

  @Test
  public void testToStringSingleTerms() {
    MatchPhrasePrefixQuery query = query(50, 0, terms("quick"), terms("brown"), terms("f"));
    assertEquals("body:\"quick brown f*\"", query.toString());
    assertEquals("body:\"quick brown f*\"", query.toString("other"));
    assertEquals("\"quick brown f*\"", query.toString(FIELD));
  }

  @Test
  public void testToStringPrefixOnly() {
    assertEquals("\"f*\"", query(50, 0, terms("f")).toString(FIELD));
  }

  @Test
  public void testToStringMultipleTermsPerPosition() {
    MatchPhrasePrefixQuery query =
        query(50, 0, terms("quick", "fast"), terms("brown"), terms("f", "g"));
    assertEquals("\"(quick fast) brown (f* g*)\"", query.toString(FIELD));
  }

  @Test
  public void testToStringSlop() {
    MatchPhrasePrefixQuery query = query(50, 2, terms("quick"), terms("f"));
    assertEquals("body:\"quick f*\"~2", query.toString("other"));
  }
}
