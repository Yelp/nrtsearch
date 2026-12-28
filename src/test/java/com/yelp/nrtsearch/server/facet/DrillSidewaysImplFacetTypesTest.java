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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.Facet;
import com.yelp.nrtsearch.server.grpc.FacetResult;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.LabelAndValue;
import com.yelp.nrtsearch.server.grpc.NumericRangeType;
import com.yelp.nrtsearch.server.grpc.RuntimeField;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.ScriptPlugin;
import com.yelp.nrtsearch.server.script.FacetScript;
import com.yelp.nrtsearch.server.script.RuntimeScript;
import com.yelp.nrtsearch.server.script.ScriptContext;
import com.yelp.nrtsearch.server.script.ScriptEngine;
import io.grpc.StatusRuntimeException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.junit.Test;

/**
 * Covers the facet types and request validation in {@link DrillSidewaysImpl}: taxonomy facets with
 * labels, doc values and script facets with tied counts, and the errors for invalid facet requests.
 */
public class DrillSidewaysImplFacetTypesTest extends ServerTestCase {
  private static final List<String> VALUES = List.of("x", "y", "z");
  private static final int DOCS_PER_VALUE = 5;
  private static final String LANG = "facet_types_lang";

  /** Script plugin with facet and runtime scripts that return the atom field value. */
  public static class AtomScriptPlugin extends Plugin implements ScriptPlugin {
    @Override
    public Iterable<ScriptEngine> getScriptEngines(List<ScriptContext<?>> contexts) {
      return List.of(new AtomScriptEngine());
    }
  }

  public static class AtomScriptEngine implements ScriptEngine {
    @Override
    public String getLang() {
      return LANG;
    }

    @Override
    public <T> T compile(String source, ScriptContext<T> context) {
      if (context.equals(FacetScript.CONTEXT)) {
        FacetScript.Factory factory =
            (params, docLookup) ->
                leafContext -> new AtomFacetScript(params, docLookup, leafContext);
        return context.factoryClazz.cast(factory);
      } else if (context.equals(RuntimeScript.CONTEXT)) {
        RuntimeScript.Factory factory =
            (params, docLookup) ->
                leafContext -> new AtomRuntimeScript(params, docLookup, leafContext);
        return context.factoryClazz.cast(factory);
      }
      throw new IllegalArgumentException("Unsupported context: " + context.name);
    }
  }

  public static class AtomFacetScript extends FacetScript {
    public AtomFacetScript(
        Map<String, Object> params, DocLookup docLookup, LeafReaderContext leafContext) {
      super(params, docLookup, leafContext);
    }

    @Override
    public Object execute() {
      return getDoc().get("atom").getFirst();
    }
  }

  public static class AtomRuntimeScript extends RuntimeScript {
    public AtomRuntimeScript(
        Map<String, Object> params, DocLookup docLookup, LeafReaderContext leafContext) {
      super(params, docLookup, leafContext);
    }

    @Override
    public Object execute() {
      return getDoc().get("atom").getFirst();
    }
  }

  @Override
  protected List<Plugin> getPlugins(NrtsearchConfig configuration) {
    return List.of(new AtomScriptPlugin());
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    return getFieldsFromJson(
        """
        {
          "indexName": "%s",
          "field": [
            {"name": "doc_id", "type": "_ID", "search": true, "storeDocValues": true},
            {"name": "atom", "type": "ATOM", "search": true, "storeDocValues": true},
            {
              "name": "flat",
              "type": "TEXT",
              "search": true,
              "storeDocValues": true,
              "facet": "FLAT",
              "facetIndexFieldName": "$flat"
            },
            {
              "name": "ssdv",
              "type": "TEXT",
              "search": true,
              "storeDocValues": true,
              "facet": "SORTED_SET_DOC_VALUES",
              "facetIndexFieldName": "$ssdv"
            },
            {"name": "int_field", "type": "INT", "search": true, "storeDocValues": true},
            {"name": "no_doc_values", "type": "LONG", "search": true}
          ]
        }
        """
            .formatted(name));
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);

    // each value is in DOCS_PER_VALUE docs, spread over several segments
    List<AddDocumentRequest> docs = new ArrayList<>();
    int numDocs = VALUES.size() * DOCS_PER_VALUE;
    for (int i = 0; i < numDocs; ++i) {
      String value = VALUES.get(i % VALUES.size());
      docs.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields("doc_id", multiValue(String.valueOf(i)))
              .putFields("atom", multiValue(value))
              .putFields("flat", multiValue(value))
              .putFields("ssdv", multiValue(value))
              .putFields("int_field", multiValue(String.valueOf(i)))
              .putFields("no_doc_values", multiValue(String.valueOf(i)))
              .build());
      if (docs.size() == 4) {
        addDocuments(docs.stream());
        docs.clear();
        writer.commit();
      }
    }
    if (!docs.isEmpty()) {
      addDocuments(docs.stream());
      writer.commit();
    }
  }

  private static AddDocumentRequest.MultiValuedField multiValue(String value) {
    return AddDocumentRequest.MultiValuedField.newBuilder().addValue(value).build();
  }

  @Test
  public void testUnregisteredDim() {
    Facet facet = Facet.newBuilder().setName("test_facet").setDim("not_a_field").setTopN(3).build();
    assertSearchError(
        facet, "field not_a_field was not registered and was not specified as a dynamic field");
  }

  @Test
  public void testNumericRangeOnNonRangeField() {
    Facet facet =
        Facet.newBuilder()
            .setName("test_facet")
            .setDim("int_field")
            .addNumericRange(
                NumericRangeType.newBuilder()
                    .setLabel("low")
                    .setMin(0)
                    .setMinInclusive(true)
                    .setMax(5)
                    .setMaxInclusive(true)
                    .build())
            .build();
    assertSearchError(facet, "field int_field was not registered with facet=numericRange");
  }

  @Test
  public void testTaxonomyLabelsWithoutTopN() {
    Facet facet =
        Facet.newBuilder()
            .setName("test_facet")
            .setDim("flat")
            .addLabels("z")
            .addLabels("not_indexed")
            .addLabels("x")
            .build();
    FacetResult result = search(facet).getFacetResult(0);
    assertEquals("test_facet", result.getName());
    assertEquals("flat", result.getDim());
    assertEquals(-1, result.getValue(), 0);
    assertEquals(-1, result.getChildCount());
    // counts for each label in request order, -1 for a label that is not in the index
    assertEquals(
        List.of(lv("z", DOCS_PER_VALUE), lv("not_indexed", -1), lv("x", DOCS_PER_VALUE)),
        result.getLabelValuesList());
  }

  @Test
  public void testTaxonomyWithoutTopNOrLabels() {
    Facet facet = Facet.newBuilder().setName("test_facet").setDim("flat").build();
    assertSearchError(facet, "each facet request must have either topN or labels");
  }

  @Test
  public void testTaxonomyFacetsShareIndexField() {
    // the second facet on the same index field reuses the computed counts
    Facet first = Facet.newBuilder().setName("first").setDim("flat").setTopN(3).build();
    Facet second = Facet.newBuilder().setName("second").setDim("flat").addLabels("y").build();
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(10)
                    .addFacets(first)
                    .addFacets(second)
                    .build());
    assertEquals(2, response.getFacetResultCount());
    FacetResult firstResult = response.getFacetResult(0);
    assertEquals("first", firstResult.getName());
    assertEquals(VALUES.size(), firstResult.getChildCount());
    assertEquals(VALUES.size(), firstResult.getLabelValuesCount());
    for (LabelAndValue labelAndValue : firstResult.getLabelValuesList()) {
      assertEquals(DOCS_PER_VALUE, labelAndValue.getValue(), 0);
    }
    FacetResult secondResult = response.getFacetResult(1);
    assertEquals("second", secondResult.getName());
    assertEquals(List.of(lv("y", DOCS_PER_VALUE)), secondResult.getLabelValuesList());
  }

  @Test
  public void testDocValuesFacetOnRuntimeField() {
    RuntimeField runtimeField =
        RuntimeField.newBuilder()
            .setName("runtime_atom")
            .setScript(Script.newBuilder().setLang(LANG).setSource("atom").build())
            .build();
    Facet facet =
        Facet.newBuilder().setName("test_facet").setDim("runtime_atom").setTopN(3).build();
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class,
            () ->
                getGrpcServer()
                    .getBlockingStub()
                    .search(
                        SearchRequest.newBuilder()
                            .setIndexName(DEFAULT_TEST_INDEX)
                            .setTopHits(10)
                            .addRuntimeFields(runtimeField)
                            .addFacets(facet)
                            .build()));
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("Doc values facet requires an indexable field : runtime_atom"));
  }

  @Test
  public void testDocValuesFacetNoDocValues() {
    Facet facet =
        Facet.newBuilder().setName("test_facet").setDim("no_doc_values").setTopN(3).build();
    assertSearchError(facet, "Doc values facet requires doc values enabled : no_doc_values");
  }

  @Test
  public void testDocValuesFacetTiedCounts() {
    Facet facet = Facet.newBuilder().setName("test_facet").setDim("atom").setTopN(2).build();
    assertTiedTopTwo(search(facet).getFacetResult(0), "atom");
  }

  @Test
  public void testScriptFacetTiedCounts() {
    Facet facet =
        Facet.newBuilder()
            .setName("test_facet")
            .setScript(Script.newBuilder().setLang(LANG).setSource("atom").build())
            .setTopN(2)
            .build();
    assertTiedTopTwo(search(facet).getFacetResult(0), "");
  }

  @Test
  public void testScriptFacetAllValues() {
    Facet facet =
        Facet.newBuilder()
            .setName("test_facet")
            .setScript(Script.newBuilder().setLang(LANG).setSource("atom").build())
            .setTopN(10)
            .build();
    FacetResult result = search(facet).getFacetResult(0);
    assertEquals(VALUES.size() * DOCS_PER_VALUE, result.getValue(), 0);
    assertEquals(VALUES.size(), result.getChildCount());
    Set<String> labels = new HashSet<>();
    for (LabelAndValue labelAndValue : result.getLabelValuesList()) {
      labels.add(labelAndValue.getLabel());
      assertEquals(DOCS_PER_VALUE, labelAndValue.getValue(), 0);
    }
    assertEquals(new HashSet<>(VALUES), labels);
  }

  // Only checks what does not depend on tie breaking: which tied values are returned is not
  // defined by the implementation.
  private static void assertTiedTopTwo(FacetResult result, String dim) {
    assertEquals("test_facet", result.getName());
    assertEquals(dim, result.getDim());
    assertEquals(VALUES.size() * DOCS_PER_VALUE, result.getValue(), 0);
    assertEquals(VALUES.size(), result.getChildCount());
    assertEquals(2, result.getLabelValuesCount());
    String first = result.getLabelValues(0).getLabel();
    String second = result.getLabelValues(1).getLabel();
    assertTrue(VALUES.contains(first));
    assertTrue(VALUES.contains(second));
    assertNotEquals(first, second);
    assertEquals(DOCS_PER_VALUE, result.getLabelValues(0).getValue(), 0);
    assertEquals(DOCS_PER_VALUE, result.getLabelValues(1).getValue(), 0);
  }

  private static LabelAndValue lv(String label, double value) {
    return LabelAndValue.newBuilder().setLabel(label).setValue(value).build();
  }

  private SearchResponse search(Facet facet) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(10)
                .addFacets(facet)
                .build());
  }

  private void assertSearchError(Facet facet, String message) {
    StatusRuntimeException e = assertThrows(StatusRuntimeException.class, () -> search(facet));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }
}
