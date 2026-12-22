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
package com.yelp.nrtsearch.server.facet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.util.List;
import org.apache.lucene.document.Document;
import org.apache.lucene.facet.FacetResult;
import org.apache.lucene.facet.FacetsCollector;
import org.apache.lucene.facet.FacetsCollectorManager;
import org.apache.lucene.facet.FacetsConfig;
import org.apache.lucene.facet.LabelAndValue;
import org.apache.lucene.facet.sortedset.DefaultSortedSetDocValuesReaderState;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesFacetField;
import org.apache.lucene.facet.sortedset.SortedSetDocValuesReaderState;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Tests for {@link FilteredSSDVFacetCounts} that need direct access to the reader state. */
public class FilteredSSDVFacetCountsReaderTest {
  private static final String DIM = "dim";
  private static final String INDEX_FIELD = "$dim";

  private Directory directory;
  private FacetsConfig config;
  private DirectoryReader reader;

  @Before
  public void setUp() throws IOException {
    directory = new ByteBuffersDirectory();
    config = new FacetsConfig();
    config.setIndexFieldName(DIM, INDEX_FIELD);
    IndexWriterConfig writerConfig = new IndexWriterConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    try (IndexWriter writer = new IndexWriter(directory, writerConfig)) {
      addDoc(writer, "a");
      addDoc(writer, "b");
      writer.commit();
      addDoc(writer, "a");
      writer.commit();
    }
    reader = DirectoryReader.open(directory);
    assertEquals(2, reader.leaves().size());
  }

  @After
  public void tearDown() throws IOException {
    reader.close();
    directory.close();
  }

  private void addDoc(IndexWriter writer, String value) throws IOException {
    Document document = new Document();
    document.add(new SortedSetDocValuesFacetField(DIM, value));
    writer.addDocument(config.build(document));
  }

  private SortedSetDocValuesReaderState state(DirectoryReader stateReader) throws IOException {
    return new DefaultSortedSetDocValuesReaderState(stateReader, INDEX_FIELD, config);
  }

  private static FacetsCollector collect(DirectoryReader searchReader) throws IOException {
    return new IndexSearcher(searchReader)
        .search(new MatchAllDocsQuery(), new FacetsCollectorManager());
  }

  @Test
  public void testCounts() throws IOException {
    FilteredSSDVFacetCounts counts =
        new FilteredSSDVFacetCounts(List.of("b", "a", "c"), DIM, state(reader), collect(reader));
    FacetResult result = counts.getTopChildren(10, DIM);
    assertEquals(DIM, result.dim);
    assertEquals(0, result.path.length);
    assertEquals(3, result.value.intValue());
    assertEquals(2, result.childCount);
    assertEquals(2, result.labelValues.length);
    assertLabelValue(result.labelValues[0], "a", 2);
    assertLabelValue(result.labelValues[1], "b", 1);
  }

  @Test
  public void testStateFromDifferentReader() throws IOException {
    try (DirectoryReader otherReader = DirectoryReader.open(directory)) {
      SortedSetDocValuesReaderState otherState = state(otherReader);
      FacetsCollector hits = collect(reader);
      IllegalStateException e =
          assertThrows(
              IllegalStateException.class,
              () -> new FilteredSSDVFacetCounts(List.of("a"), DIM, otherState, hits));
      assertEquals(
          "the SortedSetDocValuesReaderState provided to this class does not match the reader being searched; you must create a new SortedSetDocValuesReaderState every time you open a new IndexReader",
          e.getMessage());
    }
  }

  @Test
  public void testTopNNotPositive() throws IOException {
    FilteredSSDVFacetCounts counts =
        new FilteredSSDVFacetCounts(List.of("a"), DIM, state(reader), collect(reader));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> counts.getTopChildren(0, DIM));
    assertEquals("topN must be > 0 (got: 0)", e.getMessage());
    e = assertThrows(IllegalArgumentException.class, () -> counts.getTopChildren(-1, DIM));
    assertEquals("topN must be > 0 (got: -1)", e.getMessage());
  }

  @Test
  public void testNonEmptyPath() throws IOException {
    FilteredSSDVFacetCounts counts =
        new FilteredSSDVFacetCounts(List.of("a"), DIM, state(reader), collect(reader));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> counts.getTopChildren(1, DIM, "a"));
    assertEquals("path should be 0 length", e.getMessage());
  }

  @Test
  public void testGetAllDimsUnsupported() throws IOException {
    FilteredSSDVFacetCounts counts =
        new FilteredSSDVFacetCounts(List.of("a"), DIM, state(reader), collect(reader));
    assertThrows(UnsupportedOperationException.class, () -> counts.getAllDims(1));
  }

  private static void assertLabelValue(LabelAndValue labelAndValue, String label, int value) {
    assertEquals(label, labelAndValue.label);
    assertEquals(value, labelAndValue.value.intValue());
  }
}
