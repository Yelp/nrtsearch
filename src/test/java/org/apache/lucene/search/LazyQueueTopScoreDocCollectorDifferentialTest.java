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
package org.apache.lucene.search;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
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
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Differential tests that run the same searches through {@link
 * LazyQueueTopScoreDocCollectorManager} and Lucene's {@link TopScoreDocCollectorManager}, over a
 * multi segment index searched with several slices, and check that the results are the same.
 */
public class LazyQueueTopScoreDocCollectorDifferentialTest {
  private static final int NUM_SEGMENTS = 6;
  private static final int DOCS_PER_SEGMENT = 4000;
  private static final int NUM_DOCS = NUM_SEGMENTS * DOCS_PER_SEGMENT;

  private static Directory directory;
  private static DirectoryReader reader;
  private static ExecutorService executor;
  // one slice per segment, slices run one after another, so results are deterministic
  private static IndexSearcher sequentialSearcher;
  // segments split into partitions, slices run one after another
  private static IndexSearcher partitionedSearcher;
  // one slice per segment, slices run concurrently
  private static IndexSearcher concurrentSearcher;

  @BeforeClass
  public static void setUpIndex() throws IOException {
    directory = new ByteBuffersDirectory();
    IndexWriterConfig config = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(directory, config)) {
      for (int i = 0; i < NUM_DOCS; i++) {
        writer.addDocument(buildDoc(i));
        if ((i + 1) % DOCS_PER_SEGMENT == 0) {
          writer.commit();
        }
      }
    }
    reader = DirectoryReader.open(directory);
    assertEquals(NUM_SEGMENTS, reader.leaves().size());

    executor = Executors.newFixedThreadPool(4);
    sequentialSearcher = new SlicedSearcher(reader, Runnable::run, false);
    partitionedSearcher = new SlicedSearcher(reader, Runnable::run, true);
    concurrentSearcher = new SlicedSearcher(reader, executor, false);
    assertEquals(NUM_SEGMENTS, sequentialSearcher.getSlices().length);
    assertTrue(partitionedSearcher.getSlices().length > NUM_SEGMENTS);
  }

  /**
   * Build a document with a small number of distinct (term frequency, length) combinations, so many
   * documents have the same score.
   */
  private static Document buildDoc(int i) {
    StringBuilder body = new StringBuilder();
    int commonFreq = 1 + (i % 4);
    for (int j = 0; j < commonFreq; j++) {
      body.append("common ");
    }
    int filler = i % 3;
    for (int j = 0; j < filler; j++) {
      body.append("filler ");
    }
    if (i % 7 == 0) {
      body.append("rare ");
    }
    if (i % 997 == 0) {
      body.append("rare rare ");
    }
    Document doc = new Document();
    doc.add(new TextField("body", body.toString(), Field.Store.NO));
    doc.add(new StringField("tag", String.valueOf(i % 10), Field.Store.NO));
    return doc;
  }

  @AfterClass
  public static void tearDown() throws IOException {
    executor.shutdownNow();
    reader.close();
    directory.close();
  }

  private static class SlicedSearcher extends IndexSearcher {
    private final boolean partitions;

    SlicedSearcher(DirectoryReader reader, Executor executor, boolean partitions) {
      super(reader, executor);
      this.partitions = partitions;
      setQueryCache(null);
    }

    @Override
    protected LeafSlice[] slices(List<LeafReaderContext> leaves) {
      // slices are computed lazily, after the constructor sets partitions
      if (partitions) {
        return IndexSearcher.slices(leaves, 1500, 1, true);
      }
      return IndexSearcher.slices(leaves, 1, 1, false);
    }
  }

  private static Query commonQuery() {
    return new TermQuery(new Term("body", "common"));
  }

  private static Query disjunctionQuery() {
    return new BooleanQuery.Builder()
        .add(new TermQuery(new Term("body", "common")), BooleanClause.Occur.SHOULD)
        .add(new TermQuery(new Term("body", "rare")), BooleanClause.Occur.SHOULD)
        .build();
  }

  private static Query constantScoreQuery() {
    return new ConstantScoreQuery(new TermQuery(new Term("tag", "3")));
  }

  private static Query rareQuery() {
    return new TermQuery(new Term("body", "rare"));
  }

  private static Query noHitsQuery() {
    return new TermQuery(new Term("body", "missing"));
  }

  private static List<Query> queries() {
    return List.of(
        commonQuery(), disjunctionQuery(), constantScoreQuery(), rareQuery(), noHitsQuery());
  }

  private static TopDocs searchLucene(
      IndexSearcher searcher, Query query, int numHits, ScoreDoc after, int threshold)
      throws IOException {
    return searcher.search(query, new TopScoreDocCollectorManager(numHits, after, threshold));
  }

  private static TopDocs searchLazy(
      IndexSearcher searcher, Query query, int numHits, ScoreDoc after, int threshold)
      throws IOException {
    return searcher.search(
        query, new LazyQueueTopScoreDocCollectorManager(numHits, after, threshold));
  }

  private static void assertSameScoreDocs(String message, TopDocs expected, TopDocs actual) {
    assertEquals(message + " hit count", expected.scoreDocs.length, actual.scoreDocs.length);
    for (int i = 0; i < expected.scoreDocs.length; i++) {
      ScoreDoc e = expected.scoreDocs[i];
      ScoreDoc a = actual.scoreDocs[i];
      assertEquals(message + " doc at " + i, e.doc, a.doc);
      assertEquals(
          message + " score at " + i, Float.floatToIntBits(e.score), Float.floatToIntBits(a.score));
      assertEquals(message + " shard at " + i, e.shardIndex, a.shardIndex);
    }
  }

  private static void assertSameTopDocs(String message, TopDocs expected, TopDocs actual) {
    assertEquals(message + " total hits", expected.totalHits, actual.totalHits);
    assertSameScoreDocs(message, expected, actual);
  }

  /** Compare deterministic searchers exactly, including total hits and relation. */
  private static void assertSameDeterministic(Query query, int numHits, ScoreDoc after, int th)
      throws IOException {
    for (IndexSearcher searcher : List.of(sequentialSearcher, partitionedSearcher)) {
      String message =
          query
              + " numHits="
              + numHits
              + " after="
              + after
              + " threshold="
              + th
              + " partitioned="
              + (searcher == partitionedSearcher);
      TopDocs expected = searchLucene(searcher, query, numHits, after, th);
      TopDocs actual = searchLazy(searcher, query, numHits, after, th);
      assertSameTopDocs(message, expected, actual);
    }
  }

  /**
   * Compare concurrent searches. The top hits must match, but total hits depend on the order slices
   * share their min competitive score, so only check their bounds.
   */
  private static void assertSameConcurrent(Query query, int numHits, ScoreDoc after, int th)
      throws IOException {
    String message =
        query + " numHits=" + numHits + " after=" + after + " threshold=" + th + " concurrent";
    TopDocs expected = searchLucene(concurrentSearcher, query, numHits, after, th);
    TopDocs actual = searchLazy(concurrentSearcher, query, numHits, after, th);
    assertSameScoreDocs(message, expected, actual);

    long exactCount = sequentialSearcher.count(query);
    if (actual.totalHits.relation() == TotalHits.Relation.EQUAL_TO) {
      assertEquals(message, exactCount, actual.totalHits.value());
    } else {
      assertTrue(message, actual.totalHits.value() <= exactCount);
      assertTrue(message, actual.totalHits.value() > Math.max(th, numHits));
    }
  }

  private static void assertSame(Query query, int numHits, ScoreDoc after, int threshold)
      throws IOException {
    assertSameDeterministic(query, numHits, after, threshold);
    assertSameConcurrent(query, numHits, after, threshold);
  }

  @Test
  public void testNoThreshold() throws IOException {
    for (Query query : queries()) {
      for (int numHits : new int[] {1, 10, 100, 2500}) {
        assertSame(query, numHits, null, Integer.MAX_VALUE);
      }
      TopDocs topDocs = searchLazy(sequentialSearcher, query, 10, null, Integer.MAX_VALUE);
      assertEquals(TotalHits.Relation.EQUAL_TO, topDocs.totalHits.relation());
      assertEquals(sequentialSearcher.count(query), topDocs.totalHits.value());
    }
  }

  @Test
  public void testSmallThreshold() throws IOException {
    for (Query query : queries()) {
      for (int numHits : new int[] {1, 10, 100}) {
        for (int threshold : new int[] {0, 10, 1000}) {
          assertSame(query, numHits, null, threshold);
        }
      }
    }
    // the common query matches every doc, so a small threshold must give a lower bound
    TopDocs topDocs = searchLazy(sequentialSearcher, commonQuery(), 10, null, 10);
    assertEquals(TotalHits.Relation.GREATER_THAN_OR_EQUAL_TO, topDocs.totalHits.relation());
    assertTrue(topDocs.totalHits.value() < NUM_DOCS);
  }

  @Test
  public void testSearchAfter() throws IOException {
    for (Query query : queries()) {
      TopDocs all = searchLucene(sequentialSearcher, query, NUM_DOCS, null, Integer.MAX_VALUE);
      int count = all.scoreDocs.length;
      if (count == 0) {
        // after a doc that does not match
        ScoreDoc after = new ScoreDoc(5, 1.0f);
        for (int threshold : new int[] {Integer.MAX_VALUE, 10}) {
          assertSame(query, 10, after, threshold);
        }
        continue;
      }
      // the after hit is a tie with its neighbors for most of these positions
      for (int pos : new int[] {0, 1, 9, count / 3, count / 2, count - 2, count - 1}) {
        if (pos < 0 || pos >= count) {
          continue;
        }
        ScoreDoc afterHit = all.scoreDocs[pos];
        ScoreDoc after = new ScoreDoc(afterHit.doc, afterHit.score);
        for (int numHits : new int[] {1, 10, 100}) {
          for (int threshold : new int[] {Integer.MAX_VALUE, 10, 1000}) {
            assertSame(query, numHits, after, threshold);
          }
        }
        // the next page must start right after the after hit
        TopDocs page = searchLazy(sequentialSearcher, query, 10, after, Integer.MAX_VALUE);
        int expectedSize = Math.min(10, count - pos - 1);
        assertEquals(expectedSize, page.scoreDocs.length);
        for (int i = 0; i < expectedSize; i++) {
          assertEquals(all.scoreDocs[pos + 1 + i].doc, page.scoreDocs[i].doc);
        }
      }
      // after doc ids that fall in the middle and at the edges of segments, with a tied score
      float tiedScore = all.scoreDocs[count / 2].score;
      for (int afterDoc :
          new int[] {
            0, DOCS_PER_SEGMENT - 1, DOCS_PER_SEGMENT, DOCS_PER_SEGMENT * 3 + 17, NUM_DOCS - 1
          }) {
        ScoreDoc after = new ScoreDoc(afterDoc, tiedScore);
        assertSame(query, 10, after, Integer.MAX_VALUE);
        assertSame(query, 10, after, 10);
      }
    }
  }

  @Test
  public void testTopNLargerThanHitCount() throws IOException {
    for (Query query : queries()) {
      int count = sequentialSearcher.count(query);
      for (int threshold : new int[] {Integer.MAX_VALUE, 10}) {
        assertSame(query, count + 50, null, threshold);
        TopDocs topDocs = searchLazy(sequentialSearcher, query, count + 50, null, threshold);
        assertEquals(count, topDocs.scoreDocs.length);
        assertEquals(count, topDocs.totalHits.value());
        assertEquals(TotalHits.Relation.EQUAL_TO, topDocs.totalHits.relation());
      }
    }
    // a page after the first hits, where the remaining hits do not fill the queue
    Query query = rareQuery();
    TopDocs all = searchLucene(sequentialSearcher, query, NUM_DOCS, null, Integer.MAX_VALUE);
    ScoreDoc afterHit = all.scoreDocs[all.scoreDocs.length / 2];
    ScoreDoc after = new ScoreDoc(afterHit.doc, afterHit.score);
    assertSame(query, all.scoreDocs.length, after, Integer.MAX_VALUE);
    TopDocs page =
        searchLazy(sequentialSearcher, query, all.scoreDocs.length, after, Integer.MAX_VALUE);
    assertEquals(all.scoreDocs.length - all.scoreDocs.length / 2 - 1, page.scoreDocs.length);
  }

  @Test
  public void testZeroHits() throws IOException {
    for (int threshold : new int[] {Integer.MAX_VALUE, 0, 10}) {
      assertSame(noHitsQuery(), 10, null, threshold);
      TopDocs topDocs = searchLazy(sequentialSearcher, noHitsQuery(), 10, null, threshold);
      assertEquals(0, topDocs.scoreDocs.length);
      assertEquals(new TotalHits(0, TotalHits.Relation.EQUAL_TO), topDocs.totalHits);
    }
  }

  @Test
  public void testScoreMode() {
    assertEquals(
        ScoreMode.COMPLETE,
        new LazyQueueTopScoreDocCollectorManager(10, null, Integer.MAX_VALUE)
            .newCollector()
            .scoreMode());
    assertEquals(
        ScoreMode.TOP_SCORES,
        new LazyQueueTopScoreDocCollectorManager(10, null, 10).newCollector().scoreMode());
  }

  @Test
  public void testRepeatedConcurrentSearches() throws IOException {
    // repeat to give different interleavings of the shared min competitive score a chance to run
    List<Query> queries = new ArrayList<>(queries());
    for (int i = 0; i < 20; i++) {
      for (Query query : queries) {
        assertSameConcurrent(query, 10, null, 10);
        assertSameConcurrent(query, 100, null, 1000);
      }
    }
  }
}
