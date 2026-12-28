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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import java.io.IOException;
import java.util.List;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Tests that {@link SegmentDocLookup#containsKey} is true only for keys that get can load. */
public class SegmentDocLookupContainsKeyTest extends ServerTestCase {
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
            {"name": "no_doc_values", "type": "LONG", "search": true}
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
                .putFields("no_doc_values", multiValue("3"))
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

  private SegmentDocLookup lookupWithParents() {
    SegmentDocLookup lookup = new SegmentDocLookup(indexState::getField, leaf, PARENTS, null);
    lookup.setDocId(0);
    return lookup;
  }

  @Test
  public void testPlainField() {
    SegmentDocLookup lookup = lookup();
    assertTrue(lookup.containsKey("atom"));
    assertEquals("a", lookup.get("atom").getFirst());
  }

  @Test
  public void testParentFieldOnNonNestedDoc() {
    SegmentDocLookup lookup = lookup();
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("_PARENT.atom"));
    assertTrue(e.getMessage(), e.getMessage().contains("not a nested document"));
    assertFalse(lookup.containsKey("_PARENT.atom"));
  }

  @Test
  public void testChildrenOfParentField() {
    SegmentDocLookup lookup = lookupWithParents();
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("_CHILDREN._PARENT.atom"));
    assertEquals("Child field does not exist: _PARENT.atom", e.getMessage());
    assertFalse(lookup.containsKey("_CHILDREN._PARENT.atom"));
  }

  @Test
  public void testChildrenField() {
    SegmentDocLookup lookup = lookupWithParents();
    assertTrue(lookup.containsKey("_CHILDREN.atom"));
    lookup.get("_CHILDREN.atom");
  }

  @Test
  public void testFieldWithoutDocValues() {
    SegmentDocLookup lookup = lookup();
    assertFalse(lookup.containsKey("no_doc_values"));
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> lookup.get("no_doc_values"));
    assertEquals("Field does not have doc values enabled: no_doc_values", e.getMessage());
  }
}
