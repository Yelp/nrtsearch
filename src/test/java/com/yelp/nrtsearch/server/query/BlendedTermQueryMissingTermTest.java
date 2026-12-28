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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.analysis.core.WhitespaceAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermStates;
import org.apache.lucene.search.DisjunctionMaxQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.After;
import org.junit.Test;

/** Tests {@link BlendedTermQuery} on an index where some segments do not contain a term. */
public class BlendedTermQueryMissingTermTest {
  // each inner list is one segment of {a, b} field values
  private static final List<List<String[]>> SEGMENTS =
      List.of(
          List.of(new String[] {"foo", "bar"}, new String[] {"foo bar", "baz"}),
          List.of(new String[] {"bar", "foo"}, new String[] {"baz", "foo foo"}),
          List.of(new String[] {"bar", "baz"}, new String[] {"foo", "foo"}));

  private final List<Directory> directories = new ArrayList<>();
  private final List<DirectoryReader> readers = new ArrayList<>();

  @After
  public void tearDown() throws IOException {
    for (DirectoryReader reader : readers) {
      reader.close();
    }
    for (Directory directory : directories) {
      directory.close();
    }
  }

  private IndexSearcher index(boolean multiSegment) throws IOException {
    Directory directory = new ByteBuffersDirectory();
    directories.add(directory);
    IndexWriterConfig config =
        new IndexWriterConfig(new WhitespaceAnalyzer()).setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(directory, config)) {
      int id = 0;
      for (List<String[]> segment : SEGMENTS) {
        for (String[] fields : segment) {
          Document document = new Document();
          document.add(new StringField("id", String.valueOf(id++), Field.Store.YES));
          document.add(new TextField("a", fields[0], Field.Store.NO));
          document.add(new TextField("b", fields[1], Field.Store.NO));
          writer.addDocument(document);
        }
        if (multiSegment) {
          writer.commit();
        }
      }
    }
    DirectoryReader reader = DirectoryReader.open(directory);
    readers.add(reader);
    assertEquals(multiSegment ? SEGMENTS.size() : 1, reader.leaves().size());
    return new IndexSearcher(reader);
  }

  private static BlendedTermQuery fooQuery() {
    return BlendedTermQuery.dismaxBlendedQuery(
        new Term[] {new Term("a", "foo"), new Term("b", "foo")}, null, 0.1f);
  }

  private static Map<String, Float> scoresById(IndexSearcher searcher, Query query)
      throws IOException {
    Map<String, Float> scores = new HashMap<>();
    for (ScoreDoc scoreDoc : searcher.search(query, 10).scoreDocs) {
      scores.put(searcher.storedFields().document(scoreDoc.doc).get("id"), scoreDoc.score);
    }
    return scores;
  }

  @Test
  public void testSearchMatchesSingleSegment() throws IOException {
    IndexSearcher multi = index(true);
    IndexSearcher single = index(false);

    Map<String, Float> multiScores = scoresById(multi, fooQuery());
    Map<String, Float> singleScores = scoresById(single, fooQuery());
    assertEquals(Set.of("0", "1", "2", "3", "5"), multiScores.keySet());
    assertEquals(singleScores.keySet(), multiScores.keySet());
    for (Map.Entry<String, Float> entry : singleScores.entrySet()) {
      assertEquals(entry.getValue(), multiScores.get(entry.getKey()), 1e-6f);
    }
  }

  @Test
  public void testRewriteKeepsPerSegmentStates() throws IOException {
    IndexSearcher searcher = index(true);
    Query rewritten = fooQuery().rewrite(searcher);
    assertTrue(rewritten instanceof DisjunctionMaxQuery);
    List<LeafReaderContext> leaves = searcher.getIndexReader().leaves();
    for (Query disjunct : ((DisjunctionMaxQuery) rewritten).getDisjuncts()) {
      TermQuery termQuery = (TermQuery) disjunct;
      TermStates states = termQuery.getTermStates();
      assertNotNull(states);
      // blended statistics are shared by both fields: max doc freq across fields
      assertEquals(3, states.docFreq());
      if (termQuery.getTerm().field().equals("a")) {
        assertNotNull(states.get(leaves.get(0)));
        assertNull(states.get(leaves.get(1)));
      } else {
        assertNull(states.get(leaves.get(0)));
        assertNotNull(states.get(leaves.get(1)));
      }
      assertNotNull(states.get(leaves.get(2)));
    }
  }

  @Test
  public void testTermMissingFromAllSegmentsOfOneField() throws IOException {
    IndexSearcher multi = index(true);
    IndexSearcher single = index(false);
    BlendedTermQuery query =
        BlendedTermQuery.dismaxBlendedQuery(
            new Term[] {new Term("a", "baz"), new Term("b", "baz"), new Term("c", "baz")},
            null,
            0.1f);
    Map<String, Float> multiScores = scoresById(multi, query);
    Map<String, Float> singleScores = scoresById(single, query);
    assertEquals(Set.of("1", "3", "4"), multiScores.keySet());
    for (Map.Entry<String, Float> entry : singleScores.entrySet()) {
      assertEquals(entry.getValue(), multiScores.get(entry.getKey()), 1e-6f);
    }
  }
}
