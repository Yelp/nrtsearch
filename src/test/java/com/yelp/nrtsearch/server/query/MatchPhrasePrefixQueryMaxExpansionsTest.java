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

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MultiPhraseQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/** Tests that the prefix expansion of {@link MatchPhrasePrefixQuery} is capped at maxExpansions. */
public class MatchPhrasePrefixQueryMaxExpansionsTest {
  private static final String FIELD = "text";

  private static Directory directory;
  private static DirectoryReader reader;
  private static IndexSearcher searcher;

  @BeforeClass
  public static void setUp() throws IOException {
    directory = new ByteBuffersDirectory();
    try (IndexWriter writer =
        new IndexWriter(directory, new IndexWriterConfig(new StandardAnalyzer()))) {
      // two terms for each of the prefixes f, q, r, s
      for (String text : List.of("f1 q1 r1 s1", "f2 q2 r2 s2")) {
        Document document = new Document();
        document.add(new TextField(FIELD, text, Field.Store.NO));
        writer.addDocument(document);
      }
    }
    reader = DirectoryReader.open(directory);
    searcher = new IndexSearcher(reader);
  }

  @AfterClass
  public static void tearDown() throws IOException {
    reader.close();
    directory.close();
  }

  /** Get the number of terms the suffix expands to, for a single position query. */
  private static int expandedTerms(int maxExpansions, String... suffixTerms) throws IOException {
    Term[] terms = new Term[suffixTerms.length];
    for (int i = 0; i < suffixTerms.length; i++) {
      terms[i] = new Term(FIELD, suffixTerms[i]);
    }
    ArrayList<Term[]> termArrays = new ArrayList<>();
    termArrays.add(terms);
    ArrayList<Integer> positions = new ArrayList<>();
    positions.add(0);
    // a single rewrite step, so the expanded MultiPhraseQuery is not simplified further
    Query rewritten =
        new MatchPhrasePrefixQuery(FIELD, termArrays, positions, maxExpansions, 0)
            .rewrite(searcher);
    Term[][] rewrittenTerms = ((MultiPhraseQuery) rewritten).getTermArrays();
    assertEquals(1, rewrittenTerms.length);
    return rewrittenTerms[0].length;
  }

  @Test
  public void testSingleSuffixTerm() throws IOException {
    assertEquals(1, expandedTerms(1, "f"));
    assertEquals(2, expandedTerms(2, "f"));
    assertEquals(2, expandedTerms(3, "f"));
  }

  @Test
  public void testMultipleSuffixTerms() throws IOException {
    for (int maxExpansions = 1; maxExpansions <= 8; maxExpansions++) {
      assertEquals(
          "maxExpansions " + maxExpansions,
          maxExpansions,
          expandedTerms(maxExpansions, "f", "q", "r", "s"));
    }
    assertEquals(8, expandedTerms(9, "f", "q", "r", "s"));
  }
}
