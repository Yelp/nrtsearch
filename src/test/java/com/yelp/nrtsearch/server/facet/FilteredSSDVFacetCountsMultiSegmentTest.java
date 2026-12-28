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

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.BooleanClause;
import com.yelp.nrtsearch.server.grpc.BooleanQuery;
import com.yelp.nrtsearch.server.grpc.Facet;
import com.yelp.nrtsearch.server.grpc.FacetResult;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.LabelAndValue;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.TermQuery;
import com.yelp.nrtsearch.server.index.ShardState;
import java.util.ArrayList;
import java.util.List;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.NoMergePolicy;
import org.junit.Test;

/**
 * Filtered (labels) sorted set doc values facets over an index with several segments, so counting
 * goes through the ordinal map. The first segment has many unique values, so a query matching only
 * a few of its docs uses the sparse remap path, while a query matching many uses the dense path.
 */
public class FilteredSSDVFacetCountsMultiSegmentTest extends ServerTestCase {
  private static final String SINGLE_FIELD = "ssdv_single";
  private static final String MULTI_FIELD = "ssdv_multi";
  private static final int SEGMENT_0_DOCS = 30;
  private static final int SEGMENT_1_DOCS = 5;

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    return getFieldsFromJson(
        """
        {
          "indexName": "%s",
          "field": [
            {"name": "doc_id", "type": "_ID", "search": true, "storeDocValues": true},
            {"name": "tag", "type": "ATOM", "search": true},
            {"name": "segment", "type": "ATOM", "search": true},
            {
              "name": "%s",
              "type": "TEXT",
              "search": true,
              "storeDocValues": true,
              "facet": "SORTED_SET_DOC_VALUES",
              "facetIndexFieldName": "$%s"
            },
            {
              "name": "%s",
              "type": "TEXT",
              "search": true,
              "multiValued": true,
              "storeDocValues": true,
              "facet": "SORTED_SET_DOC_VALUES",
              "facetIndexFieldName": "$%s"
            }
          ]
        }
        """
            .formatted(name, SINGLE_FIELD, SINGLE_FIELD, MULTI_FIELD, MULTI_FIELD));
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    // keep one segment per batch
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);

    // segment 0: one unique value per doc, plus a shared value for the multi valued field
    List<AddDocumentRequest> docs = new ArrayList<>();
    for (int i = 0; i < SEGMENT_0_DOCS; ++i) {
      String value = String.format("v%02d", i);
      docs.add(doc(name, "s0_" + i, "s0", value, List.of(value, "common")));
    }
    addDocuments(docs.stream());
    writer.commit();

    // segment 1: v00 x3, v01 x2 for single; v00 in all docs and v01 in two for multi
    docs.clear();
    for (int i = 0; i < SEGMENT_1_DOCS; ++i) {
      String value = i < 3 ? "v00" : "v01";
      List<String> multiValues = i < 3 ? List.of("v00") : List.of("v00", "v01");
      docs.add(doc(name, "s1_" + i, "s1", value, multiValues));
    }
    addDocuments(docs.stream());
    writer.commit();

    // segment 2: no facet field values
    docs.clear();
    for (int i = 0; i < 2; ++i) {
      docs.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields("doc_id", multiValue("s2_" + i))
              .putFields("tag", multiValue("s2_" + i))
              .putFields("segment", multiValue("s2"))
              .build());
    }
    addDocuments(docs.stream());
    writer.commit();
  }

  private static AddDocumentRequest doc(
      String index, String tag, String segment, String singleValue, List<String> multiValues) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(index)
        .putFields("doc_id", multiValue(tag))
        .putFields("tag", multiValue(tag))
        .putFields("segment", multiValue(segment))
        .putFields(SINGLE_FIELD, multiValue(singleValue))
        .putFields(
            MULTI_FIELD,
            AddDocumentRequest.MultiValuedField.newBuilder().addAllValue(multiValues).build())
        .build();
  }

  private static AddDocumentRequest.MultiValuedField multiValue(String value) {
    return AddDocumentRequest.MultiValuedField.newBuilder().addValue(value).build();
  }

  @Test
  public void testIndexHasMultipleSegments() throws Exception {
    ShardState shardState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX).getShard(0);
    SearcherTaxonomyManager.SearcherAndTaxonomy s = shardState.acquire();
    try {
      assertEquals(3, s.searcher().getIndexReader().leaves().size());
    } finally {
      shardState.release(s);
    }
  }

  @Test
  public void testDenseSingleValued() {
    // all docs match, every segment counts in segment ordinal space
    FacetResult result =
        facet(matchAll(), SINGLE_FIELD, 10, "v00", "v01", "v05", "not_indexed").getFacetResult(0);
    assertResult(result, SINGLE_FIELD, 8, 3, lv("v00", 4), lv("v01", 3), lv("v05", 1));
  }

  @Test
  public void testDenseMultiValued() {
    FacetResult result =
        facet(matchAll(), MULTI_FIELD, 10, "v00", "common", "v01", "v05").getFacetResult(0);
    assertResult(
        result, MULTI_FIELD, 40, 4, lv("common", 30), lv("v00", 6), lv("v01", 3), lv("v05", 1));
  }

  @Test
  public void testSparseSingleValued() {
    // only 2 of the 30 unique values in segment 0 match, so its ordinals are remapped per doc
    Query query = anyOf(term("tag", "s0_0"), term("tag", "s0_5"), term("segment", "s1"));
    FacetResult result =
        facet(query, SINGLE_FIELD, 10, "v00", "v05", "v01", "v07").getFacetResult(0);
    assertResult(result, SINGLE_FIELD, 7, 3, lv("v00", 4), lv("v01", 2), lv("v05", 1));
  }

  @Test
  public void testSparseMultiValued() {
    Query query = anyOf(term("tag", "s0_0"), term("tag", "s0_5"), term("segment", "s1"));
    FacetResult result =
        facet(query, MULTI_FIELD, 10, "v00", "v05", "common", "v07").getFacetResult(0);
    assertResult(result, MULTI_FIELD, 9, 3, lv("v00", 6), lv("common", 2), lv("v05", 1));
  }

  @Test
  public void testSegmentWithoutHits() {
    // segment 0 has no matching docs
    Query query = term("segment", "s1");
    FacetResult result = facet(query, SINGLE_FIELD, 10, "v00", "v05", "v01").getFacetResult(0);
    assertResult(result, SINGLE_FIELD, 5, 2, lv("v00", 3), lv("v01", 2));
  }

  @Test
  public void testTopNLessThanLabelsWithValues() {
    // v01 fills the queue, the smaller counts after it do not compete
    FacetResult result = facet(matchAll(), SINGLE_FIELD, 1, "v01", "v05", "v06").getFacetResult(0);
    assertResult(result, SINGLE_FIELD, 5, 3, lv("v01", 3));
  }

  @Test
  public void testNoMatchingLabelValues() {
    // values exist in the index, but no matching doc has them
    Query query = term("segment", "s1");
    FacetResult result = facet(query, SINGLE_FIELD, 10, "v05", "v06").getFacetResult(0);
    assertEquals("test_facet", result.getName());
    assertEquals(0, result.getLabelValuesCount());
    assertEquals(0, result.getChildCount());
  }

  private static LabelAndValue lv(String label, double value) {
    return LabelAndValue.newBuilder().setLabel(label).setValue(value).build();
  }

  private static void assertResult(
      FacetResult result,
      String dim,
      double value,
      long childCount,
      LabelAndValue... expectedValues) {
    assertEquals("test_facet", result.getName());
    assertEquals(dim, result.getDim());
    assertEquals(value, result.getValue(), 0);
    assertEquals(childCount, result.getChildCount());
    assertEquals(List.of(expectedValues), result.getLabelValuesList());
  }

  private static Query matchAll() {
    return Query.newBuilder().build();
  }

  private static Query term(String field, String value) {
    return Query.newBuilder()
        .setTermQuery(TermQuery.newBuilder().setField(field).setTextValue(value).build())
        .build();
  }

  private static Query anyOf(Query... queries) {
    BooleanQuery.Builder builder = BooleanQuery.newBuilder();
    for (Query query : queries) {
      builder.addClauses(
          BooleanClause.newBuilder().setOccur(BooleanClause.Occur.SHOULD).setQuery(query).build());
    }
    return Query.newBuilder().setBooleanQuery(builder.build()).build();
  }

  private SearchResponse facet(Query query, String dim, int topN, String... labels) {
    Facet facet =
        Facet.newBuilder()
            .setName("test_facet")
            .setDim(dim)
            .setTopN(topN)
            .addAllLabels(List.of(labels))
            .build();
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(10)
                .setQuery(query)
                .addFacets(facet)
                .build());
  }
}
