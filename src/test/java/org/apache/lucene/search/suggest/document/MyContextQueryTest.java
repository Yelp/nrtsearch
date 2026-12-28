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
package org.apache.lucene.search.suggest.document;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Tests {@link MyContextQuery} as it is used by the server: a prefix or fuzzy completion query
 * filtered by a list of exact contexts.
 */
public class MyContextQueryTest {
  private static final String FIELD = "suggest";
  private static final Analyzer ANALYZER = new StandardAnalyzer();

  private static Directory directory;
  private static DirectoryReader reader;
  private static SuggestIndexSearcher searcher;

  @BeforeClass
  public static void setUpIndex() throws IOException {
    directory = new ByteBuffersDirectory();
    IndexWriterConfig config = new IndexWriterConfig(ANALYZER);
    config.setCodec(
        new Lucene104Codec() {
          final PostingsFormat completionFormat = new Completion104PostingsFormat();

          @Override
          public PostingsFormat getPostingsFormatForField(String field) {
            return FIELD.equals(field) ? completionFormat : super.getPostingsFormatForField(field);
          }
        });
    try (IndexWriter writer = new IndexWriter(directory, config)) {
      writer.addDocument(doc("1", "tasty burger", 10, "a"));
      writer.addDocument(doc("2", "tasty fries", 20, "b"));
      writer.addDocument(doc("3", "tasty pizza", 30, "ab"));
      writer.addDocument(doc("4", "tasty salad", 40));
      writer.addDocument(doc("5", "fancy pizza", 50, "a"));
    }
    reader = DirectoryReader.open(directory);
    searcher = new SuggestIndexSearcher(reader);
  }

  @AfterClass
  public static void tearDownIndex() throws IOException {
    reader.close();
    directory.close();
  }

  private static Document doc(String id, String value, int weight, String... contexts) {
    Document document = new Document();
    document.add(new StoredField("id", id));
    document.add(new ContextSuggestField(FIELD, value, weight, contexts));
    return document;
  }

  private static MyContextQuery prefixQuery(String prefix, List<String> contexts) {
    MyContextQuery query =
        new MyContextQuery(new PrefixCompletionQuery(ANALYZER, new Term(FIELD, prefix)));
    query.addContexts(contexts);
    return query;
  }

  /** Map of document id to the context the suggestion matched with. */
  private static Map<String, String> suggest(Query query) throws IOException {
    TopSuggestDocs topDocs = searcher.suggest((CompletionQuery) query, 10, false);
    Map<String, String> results = new HashMap<>();
    for (TopSuggestDocs.SuggestScoreDoc scoreDoc : topDocs.scoreLookupDocs()) {
      String id = searcher.storedFields().document(scoreDoc.doc).get("id");
      results.put(id, scoreDoc.context == null ? null : scoreDoc.context.toString());
    }
    return results;
  }

  private static List<String> suggestIdsInOrder(Query query) throws IOException {
    List<String> ids = new ArrayList<>();
    for (TopSuggestDocs.SuggestScoreDoc scoreDoc :
        searcher.suggest((CompletionQuery) query, 10, false).scoreLookupDocs()) {
      ids.add(searcher.storedFields().document(scoreDoc.doc).get("id"));
    }
    return ids;
  }

  @Test
  public void testNoContexts() throws IOException {
    Map<String, String> results = suggest(prefixQuery("tas", List.of()));
    Map<String, String> expected = new HashMap<>();
    expected.put("1", "a");
    expected.put("2", "b");
    expected.put("3", "ab");
    // a document indexed without contexts has no context
    expected.put("4", null);
    assertEquals(expected, results);
    // ordered by weight
    assertEquals(List.of("4", "3", "2", "1"), suggestIdsInOrder(prefixQuery("tas", List.of())));
  }

  @Test
  public void testExactContext() throws IOException {
    assertEquals(Map.of("1", "a"), suggest(prefixQuery("tas", List.of("a"))));
    assertEquals(Map.of("5", "a"), suggest(prefixQuery("fan", List.of("a"))));
    // contexts are exact, so "a" does not match "ab"
    assertEquals(Map.of("3", "ab"), suggest(prefixQuery("tas", List.of("ab"))));
  }

  @Test
  public void testMultipleContexts() throws IOException {
    assertEquals(Map.of("1", "a", "2", "b"), suggest(prefixQuery("tas", List.of("a", "b"))));
    // overlapping contexts of different lengths each match their own documents
    assertEquals(Map.of("1", "a", "3", "ab"), suggest(prefixQuery("tas", List.of("a", "ab"))));
  }

  @Test
  public void testContextLongerThanSuggestion() throws IOException {
    String longContext = "a".repeat(64);
    assertEquals(Map.of("1", "a"), suggest(prefixQuery("tas", List.of(longContext, "a"))));
  }

  @Test
  public void testUnknownContext() throws IOException {
    assertEquals(Map.of(), suggest(prefixQuery("tas", List.of("c"))));
  }

  @Test
  public void testFuzzyWithContext() throws IOException {
    MyContextQuery query =
        new MyContextQuery(new FuzzyCompletionQuery(ANALYZER, new Term(FIELD, "tsty")));
    query.addContexts(List.of("b"));
    assertEquals(Map.of("2", "b"), suggest(query));
  }

  @Test
  public void testContextWithSeparator() {
    MyContextQuery query =
        new MyContextQuery(new PrefixCompletionQuery(ANALYZER, new Term(FIELD, "tas")));
    String context = "a" + (char) ContextSuggestField.CONTEXT_SEPARATOR + "b";
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> query.addContexts(List.of(context)));
    assertTrue(e.getMessage(), e.getMessage().contains("is a reserved character"));
    assertTrue(e.getMessage(), e.getMessage().contains("[0x1d] at position 1"));
  }

  @Test
  public void testToString() {
    PrefixCompletionQuery inner = new PrefixCompletionQuery(ANALYZER, new Term(FIELD, "tas"));
    assertEquals(inner.toString(FIELD), new MyContextQuery(inner).toString(FIELD));

    MyContextQuery query = new MyContextQuery(inner);
    query.addContexts(List.of("a"));
    assertEquals("contexts:[a^1.0]," + inner.toString(FIELD), query.toString(FIELD));

    MyContextQuery multiple = new MyContextQuery(inner);
    multiple.addContexts(List.of("a", "b"));
    String contexts = multiple.toString(FIELD).replace("," + inner.toString(FIELD), "");
    assertTrue(
        contexts,
        contexts.equals("contexts:[a^1.0,b^1.0]") || contexts.equals("contexts:[b^1.0,a^1.0]"));
  }

  @Test
  public void testRamBytesUsed() {
    MyContextQuery query =
        new MyContextQuery(new PrefixCompletionQuery(ANALYZER, new Term(FIELD, "tas")));
    long initial = query.ramBytesUsed();
    assertTrue(initial > 0);
    query.addContexts(List.of("a", "b", "c"));
    assertTrue(query.ramBytesUsed() > initial);
  }

  @Test
  public void testVisit() {
    MyContextQuery query = prefixQuery("tas", List.of("a"));
    List<Query> leaves = new ArrayList<>();
    query.visit(
        new QueryVisitor() {
          @Override
          public void visitLeaf(Query leaf) {
            leaves.add(leaf);
          }
        });
    assertEquals(1, leaves.size());
    assertTrue(leaves.get(0) == query);
  }

  @Test
  public void testInnerQueryMatchesNothing() throws IOException {
    // query text without tokens gives an inner automaton that matches nothing
    assertEquals(Map.of(), suggest(prefixQuery("", List.of())));
    assertEquals(Map.of(), suggest(prefixQuery("!!", List.of("a"))));
  }
}
