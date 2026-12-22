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
package com.yelp.nrtsearch.server.doc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.field.FieldDef;
import com.yelp.nrtsearch.server.field.IndexableFieldDef;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.util.FixedBitSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Tests for the {@link java.util.Map} behavior and error handling of {@link SegmentDocLookup}. */
public class SegmentDocLookupMapTest extends ServerTestCase {
  private static final BitSetProducer PARENTS = new QueryBitSetProducer(new MatchAllDocsQuery());

  private IndexState indexState;
  private ShardState shardState;
  private SearcherTaxonomyManager.SearcherAndTaxonomy searcher;
  private LeafReaderContext leaf;

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    return getFieldsFromJson(
        """
        {
          "indexName": "%s",
          "field": [
            {"name": "doc_id", "type": "_ID", "search": true, "storeDocValues": true},
            {"name": "atom", "type": "ATOM", "search": true, "storeDocValues": true},
            {"name": "int_field", "type": "INT", "search": true, "storeDocValues": true},
            {"name": "no_doc_values", "type": "LONG", "search": true},
            {
              "name": "virtual_field",
              "type": "VIRTUAL",
              "script": {"lang": "js", "source": "int_field * 2"}
            }
          ]
        }
        """
            .formatted(name));
  }

  @Override
  protected void initIndex(String name) throws Exception {
    addDocuments(
        List.of(
            AddDocumentRequest.newBuilder()
                .setIndexName(name)
                .putFields("doc_id", multiValue("1"))
                .putFields("atom", multiValue("a"))
                .putFields("int_field", multiValue("7"))
                .putFields("no_doc_values", multiValue("3"))
                .build(),
            AddDocumentRequest.newBuilder()
                .setIndexName(name)
                .putFields("doc_id", multiValue("2"))
                .putFields("atom", multiValue("b"))
                .putFields("int_field", multiValue("8"))
                .build())
            .stream());
  }

  private static AddDocumentRequest.MultiValuedField multiValue(String value) {
    return AddDocumentRequest.MultiValuedField.newBuilder().addValue(value).build();
  }

  @Before
  public void acquireSearcher() throws IOException {
    indexState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
    shardState = indexState.getShard(0);
    searcher = shardState.acquire();
    leaf = searcher.searcher().getIndexReader().leaves().getFirst();
  }

  @After
  public void releaseSearcher() throws IOException {
    shardState.release(searcher);
  }

  private SegmentDocLookup lookup() {
    SegmentDocLookup lookup = new SegmentDocLookup(indexState::getField, leaf);
    lookup.setDocId(0);
    return lookup;
  }

  private SegmentDocLookup lookupWithParents(Function<String, FieldDef> fieldDefLookup) {
    SegmentDocLookup lookup = new SegmentDocLookup(fieldDefLookup, leaf, PARENTS, null);
    lookup.setDocId(0);
    return lookup;
  }

  @Test
  public void testGetFromScriptLookup() {
    // the same lookup a script gets from DocLookup
    SegmentDocLookup lookup = indexState.docLookup.getSegmentLookup(leaf);
    lookup.setDocId(0);
    assertEquals("a", lookup.get("atom").getFirst());
    assertEquals(7, lookup.get("int_field").getFirst());
    // loaded doc values are cached
    assertSame(lookup.get("atom"), lookup.get("atom"));
  }

  @Test
  public void testContainsKey() {
    SegmentDocLookup lookup = lookup();
    assertTrue(lookup.containsKey("atom"));
    assertTrue(lookup.containsKey("int_field"));
    assertFalse(lookup.containsKey(null));
    assertFalse(lookup.containsKey("not_a_field"));
    assertFalse(lookup.containsKey("no_doc_values"));
    assertFalse(lookup.containsKey("virtual_field"));
  }

  @Test
  public void testContainsKeyChildrenWithoutParentProducer() {
    assertFalse(lookup().containsKey("_CHILDREN.atom"));
  }

  @Test
  public void testContainsKeyChildrenWithParentProducer() {
    SegmentDocLookup lookup = lookupWithParents(indexState::getField);
    assertTrue(lookup.containsKey("_CHILDREN.atom"));
    assertFalse(lookup.containsKey("_CHILDREN.not_a_field"));
    assertFalse(lookup.containsKey("_CHILDREN.no_doc_values"));
  }

  @Test
  public void testContainsKeyLookupThrows() {
    SegmentDocLookup lookup = new SegmentDocLookup(indexState::getFieldOrThrow, leaf);
    assertFalse(lookup.containsKey("not_a_field"));
    assertTrue(lookup.containsKey("atom"));
  }

  @Test
  public void testGetNullKey() {
    assertThrows(NullPointerException.class, () -> lookup().get(null));
  }

  @Test
  public void testGetNotIndexable() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup().get("virtual_field"));
    assertEquals("Field cannot have doc values: virtual_field", e.getMessage());
  }

  @Test
  public void testGetDocValuesIOException() throws IOException {
    IOException cause = new IOException("load failed");
    IndexableFieldDef<?> fieldDef = mock(IndexableFieldDef.class);
    when(fieldDef.hasDocValues()).thenReturn(true);
    when(fieldDef.getDocValues(any())).thenThrow(cause);
    SegmentDocLookup lookup = new SegmentDocLookup(name -> fieldDef, leaf);
    lookup.setDocId(0);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("broken"));
    assertEquals("Could not get doc values for field: broken", e.getMessage());
    assertSame(cause, e.getCause());
  }

  @Test
  public void testSetDocIdIOException() throws IOException {
    IOException cause = new IOException("set failed");
    LoadedDocValues<?> docValues = mock(LoadedDocValues.class);
    doThrow(cause).when(docValues).setDocId(anyInt());
    IndexableFieldDef<?> fieldDef = mock(IndexableFieldDef.class);
    when(fieldDef.hasDocValues()).thenReturn(true);
    when(fieldDef.getDocValues(any())).thenAnswer(invocation -> docValues);
    SegmentDocLookup lookup = new SegmentDocLookup(name -> fieldDef, leaf);
    lookup.setDocId(0);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("broken"));
    assertEquals("Could not set doc: 0, field: broken", e.getMessage());
    assertSame(cause, e.getCause());
  }

  @Test
  public void testGetChildrenWithoutParentProducer() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup().get("_CHILDREN.atom"));
    assertEquals(
        "Cannot access child fields: index has no nested documents or parentBitSetProducer not provided",
        e.getMessage());
  }

  @Test
  public void testGetChildFieldNotExist() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> lookupWithParents(indexState::getField).get("_CHILDREN.not_a_field"));
    assertEquals("Child field does not exist: not_a_field", e.getMessage());
  }

  @Test
  public void testGetChildFieldNotIndexable() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> lookupWithParents(indexState::getField).get("_CHILDREN.virtual_field"));
    assertEquals("Child field cannot have doc values: virtual_field", e.getMessage());
  }

  @Test
  public void testGetChildFieldNoDocValues() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> lookupWithParents(indexState::getField).get("_CHILDREN.no_doc_values"));
    assertEquals("Child field does not have doc values enabled: no_doc_values", e.getMessage());
  }

  @Test
  public void testGetChildDocValuesIOException() throws IOException {
    IOException cause = new IOException("load failed");
    IndexableFieldDef<?> fieldDef = mock(IndexableFieldDef.class);
    when(fieldDef.hasDocValues()).thenReturn(true);
    when(fieldDef.getDocValues(any())).thenThrow(cause);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> lookupWithParents(name -> fieldDef).get("_CHILDREN.broken"));
    assertEquals("Could not create child doc values for field: broken", e.getMessage());
    assertSame(cause, e.getCause());
  }

  @Test
  public void testGetChildSetDocIdIOException() throws IOException {
    IOException cause = new IOException("set failed");
    LoadedDocValues<?> docValues = mock(LoadedDocValues.class);
    doThrow(cause).when(docValues).setDocId(anyInt());
    IndexableFieldDef<?> fieldDef = mock(IndexableFieldDef.class);
    when(fieldDef.hasDocValues()).thenReturn(true);
    when(fieldDef.getDocValues(any())).thenAnswer(invocation -> docValues);
    // doc 1 is the only parent, so doc 0 is its child
    BitSetProducer parents =
        context -> {
          FixedBitSet bitSet = new FixedBitSet(context.reader().maxDoc());
          bitSet.set(1);
          return bitSet;
        };
    SegmentDocLookup lookup = new SegmentDocLookup(name -> fieldDef, leaf, parents, null);
    lookup.setDocId(1);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("_CHILDREN.broken"));
    assertEquals("Could not set parent doc: 1 for child field: broken", e.getMessage());
    assertSame(cause, e.getCause());
  }

  @Test
  public void testUnsupportedMapMethods() {
    SegmentDocLookup lookup = lookup();
    LoadedDocValues<?> docValues = lookup.get("atom");
    assertThrows(UnsupportedOperationException.class, lookup::size);
    assertThrows(UnsupportedOperationException.class, lookup::isEmpty);
    assertThrows(UnsupportedOperationException.class, () -> lookup.containsValue(docValues));
    assertThrows(UnsupportedOperationException.class, () -> lookup.put("atom", docValues));
    assertThrows(UnsupportedOperationException.class, () -> lookup.remove("atom"));
    assertThrows(UnsupportedOperationException.class, () -> lookup.putAll(Map.of()));
    assertThrows(UnsupportedOperationException.class, lookup::clear);
    assertThrows(UnsupportedOperationException.class, lookup::keySet);
    assertThrows(UnsupportedOperationException.class, lookup::values);
    assertThrows(UnsupportedOperationException.class, lookup::entrySet);
  }
}
