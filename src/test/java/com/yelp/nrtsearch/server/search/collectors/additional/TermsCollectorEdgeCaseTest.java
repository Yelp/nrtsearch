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
package com.yelp.nrtsearch.server.search.collectors.additional;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.BucketOrder;
import com.yelp.nrtsearch.server.grpc.BucketOrder.OrderType;
import com.yelp.nrtsearch.server.grpc.BucketResult;
import com.yelp.nrtsearch.server.grpc.BucketResult.Bucket;
import com.yelp.nrtsearch.server.grpc.Collector;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.LiveSettingsRequest;
import com.yelp.nrtsearch.server.grpc.MaxCollector;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.RangeQuery;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.TermsCollector;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.ScriptPlugin;
import com.yelp.nrtsearch.server.script.FacetScript;
import com.yelp.nrtsearch.server.script.ScriptContext;
import com.yelp.nrtsearch.server.script.ScriptEngine;
import com.yelp.nrtsearch.server.script.js.JsScriptEngine;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntFunction;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.junit.Test;

/**
 * Terms collection over each kind of terms source, with nested collectors, ordering by a nested
 * collector, a bucket size smaller than the number of terms, and queries that match no documents.
 * Expected results are computed from the indexed data.
 */
public class TermsCollectorEdgeCaseTest extends ServerTestCase {
  private static final int NUM_DOCS = 60;
  private static final int SEGMENT_CHUNK = 20;
  private static final long LONG_BASE = 10_000_000_000L;
  private static final String COLLECTOR = "terms";
  private static final String NESTED = "nested";

  /** A terms source and the keys it produces for a document id. */
  private record Source(
      String name, TermsCollector.Builder builder, IntFunction<List<String>> keys) {
    TermsCollector.Builder newBuilder() {
      return builder.clone();
    }
  }

  private static Source fieldSource(String field, IntFunction<List<String>> keys) {
    return new Source(field, TermsCollector.newBuilder().setField(field), keys);
  }

  private static final Source INT = fieldSource("int_val", i -> List.of(String.valueOf(i % 4)));
  private static final Source LONG =
      fieldSource("long_val", i -> List.of(String.valueOf(LONG_BASE + i % 4)));
  private static final Source FLOAT =
      fieldSource("float_val", i -> List.of(String.valueOf((i % 4) * 0.5f)));
  private static final Source DOUBLE =
      fieldSource("double_val", i -> List.of(String.valueOf((i % 4) * 0.25)));
  private static final Source ORDINAL = fieldSource("atom_val", i -> List.of("v" + (i % 4)));
  private static final Source BINARY = fieldSource("atom_binary", i -> List.of("b" + (i % 4)));
  private static final Source VIRTUAL =
      fieldSource("virtual_val", i -> List.of(String.valueOf((i % 4) * 1.5)));
  private static final Source SCRIPT =
      new Source(
          "script",
          TermsCollector.newBuilder()
              .setScript(Script.newBuilder().setLang("terms_edge_test").setSource("atom_val")),
          i -> List.of("v" + (i % 4)));
  // doc values are missing for some documents, the others have two values
  private static final Source MULTI =
      fieldSource(
          "atom_multi", i -> i % 5 == 0 ? List.of() : List.of("m" + (i % 3), "m" + ((i + 1) % 3)));

  /** Sources with one value per document, where key i % 4 has a unique max doc id in a range. */
  private static final List<Source> SINGLE_VALUE_SOURCES =
      List.of(INT, LONG, FLOAT, DOUBLE, ORDINAL, BINARY, VIRTUAL, SCRIPT);

  private static List<Source> allSources() {
    List<Source> sources = new ArrayList<>(SINGLE_VALUE_SOURCES);
    sources.add(MULTI);
    return sources;
  }

  public static class TestPlugin extends Plugin implements ScriptPlugin {
    @Override
    public Iterable<ScriptEngine> getScriptEngines(List<ScriptContext<?>> contexts) {
      return Collections.singletonList(new TestEngine());
    }
  }

  static class TestEngine implements ScriptEngine {
    @Override
    public String getLang() {
      return "terms_edge_test";
    }

    @Override
    public <T> T compile(String source, ScriptContext<T> context) {
      FacetScript.Factory factory =
          (params, docLookup) ->
              (FacetScript.SegmentFactory) ctx -> new FieldScript(params, docLookup, ctx, source);
      return context.factoryClazz.cast(factory);
    }
  }

  /** Returns the single value of a field. */
  static class FieldScript extends FacetScript {
    private final String field;

    FieldScript(
        Map<String, Object> params, DocLookup docLookup, LeafReaderContext ctx, String field) {
      super(params, docLookup, ctx);
      this.field = field;
    }

    @Override
    public Object execute() {
      return getDoc().get(field).get(0);
    }
  }

  @Override
  protected List<Plugin> getPlugins(NrtsearchConfig configuration) {
    return Collections.singletonList(new TestPlugin());
  }

  @Override
  protected LiveSettingsRequest getLiveSettings(String name) {
    // one segment per slice, so results from several collectors are combined
    return LiveSettingsRequest.newBuilder().setIndexName(name).setSliceMaxSegments(1).build();
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/search/collection/terms_edge_cases.json");
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    List<AddDocumentRequest> chunk = new ArrayList<>();
    for (int i = 0; i < NUM_DOCS; i++) {
      AddDocumentRequest.Builder builder =
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields("doc_id", value(String.valueOf(i)))
              .putFields("int_field", value(String.valueOf(i)))
              .putFields("int_val", value(String.valueOf(i % 4)))
              .putFields("long_val", value(String.valueOf(LONG_BASE + i % 4)))
              .putFields("float_val", value(String.valueOf((i % 4) * 0.5f)))
              .putFields("double_val", value(String.valueOf((i % 4) * 0.25)))
              .putFields("atom_val", value("v" + (i % 4)))
              .putFields("atom_binary", value("b" + (i % 4)));
      List<String> multi = MULTI.keys().apply(i);
      if (!multi.isEmpty()) {
        builder.putFields(
            "atom_multi",
            AddDocumentRequest.MultiValuedField.newBuilder().addAllValue(multi).build());
      }
      chunk.add(builder.build());
      if (chunk.size() == SEGMENT_CHUNK) {
        addDocuments(chunk.stream());
        chunk.clear();
        writer.commit();
      }
    }
  }

  private static AddDocumentRequest.MultiValuedField value(String v) {
    return AddDocumentRequest.MultiValuedField.newBuilder().addValue(v).build();
  }

  private static SearchResponse search(int lower, int upper, Collector collector) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(10)
                .setQuery(
                    Query.newBuilder()
                        .setRangeQuery(
                            RangeQuery.newBuilder()
                                .setField("int_field")
                                .setLower(String.valueOf(lower))
                                .setUpper(String.valueOf(upper))))
                .putCollectors(COLLECTOR, collector)
                .build());
  }

  private static Collector withNestedMax(TermsCollector terms) {
    return Collector.newBuilder()
        .setTerms(terms)
        .putNestedCollectors(
            NESTED,
            Collector.newBuilder()
                .setMax(
                    MaxCollector.newBuilder()
                        .setScript(
                            Script.newBuilder()
                                .setLang(JsScriptEngine.LANG)
                                .setSource("int_field")))
                .build())
        .build();
  }

  private static Map<String, Integer> expectedCounts(Source source, int lower, int upper) {
    Map<String, Integer> counts = new HashMap<>();
    for (int i = lower; i <= upper; i++) {
      for (String key : source.keys().apply(i)) {
        counts.merge(key, 1, Integer::sum);
      }
    }
    return counts;
  }

  private static Map<String, Double> expectedMax(Source source, int lower, int upper) {
    Map<String, Double> max = new HashMap<>();
    for (int i = lower; i <= upper; i++) {
      for (String key : source.keys().apply(i)) {
        max.merge(key, (double) i, Math::max);
      }
    }
    return max;
  }

  private static BucketResult bucketResult(SearchResponse response) {
    return response.getCollectorResultsOrThrow(COLLECTOR).getBucketResult();
  }

  private static double nestedMax(Bucket bucket) {
    return bucket.getNestedCollectorResultsOrThrow(NESTED).getDoubleResult().getValue();
  }

  @Test
  public void testCounts() {
    int lower = 5;
    int upper = 47;
    for (Source source : allSources()) {
      for (boolean nested : new boolean[] {false, true}) {
        TermsCollector terms = source.newBuilder().setSize(100).build();
        Collector collector =
            nested ? withNestedMax(terms) : Collector.newBuilder().setTerms(terms).build();
        BucketResult result = bucketResult(search(lower, upper, collector));
        Map<String, Integer> counts = expectedCounts(source, lower, upper);
        Map<String, Double> max = expectedMax(source, lower, upper);

        String name = source.name() + " nested=" + nested;
        assertEquals(name, counts.size(), result.getTotalBuckets());
        assertEquals(name, counts.size(), result.getBucketsCount());
        assertEquals(name, 0, result.getTotalOtherCounts());
        int previousCount = Integer.MAX_VALUE;
        for (Bucket bucket : result.getBucketsList()) {
          String message = name + " key " + bucket.getKey();
          assertEquals(message, counts.get(bucket.getKey()).intValue(), bucket.getCount());
          if (nested) {
            assertEquals(message, max.get(bucket.getKey()), nestedMax(bucket), 0);
          } else {
            assertEquals(message, 0, bucket.getNestedCollectorResultsCount());
          }
          // default order is count descending
          assertTrue(message, bucket.getCount() <= previousCount);
          previousCount = bucket.getCount();
        }
      }
    }
  }

  @Test
  public void testCountOrderSubset() {
    int lower = 0;
    int upper = NUM_DOCS - 1;
    for (Source source : allSources()) {
      Map<String, Integer> counts = expectedCounts(source, lower, upper);
      int total = counts.values().stream().mapToInt(Integer::intValue).sum();
      for (OrderType orderType : OrderType.values()) {
        if (orderType == OrderType.UNRECOGNIZED) {
          continue;
        }
        TermsCollector terms =
            source
                .newBuilder()
                .setSize(1)
                .setOrder(BucketOrder.newBuilder().setKey("_count").setOrder(orderType))
                .build();
        BucketResult result = bucketResult(search(lower, upper, withNestedMax(terms)));
        String message = source.name() + " " + orderType;
        assertEquals(message, counts.size(), result.getTotalBuckets());
        assertEquals(message, 1, result.getBucketsCount());
        Bucket bucket = result.getBuckets(0);
        int expectedCount =
            orderType == OrderType.DESC
                ? Collections.max(counts.values())
                : Collections.min(counts.values());
        assertEquals(message, expectedCount, bucket.getCount());
        assertEquals(message, counts.get(bucket.getKey()).intValue(), bucket.getCount());
        assertEquals(message, total - expectedCount, result.getTotalOtherCounts());
      }
    }
  }

  @Test
  public void testOrderByNestedCollector() {
    int lower = 3;
    int upper = 50;
    for (Source source : SINGLE_VALUE_SOURCES) {
      Map<String, Integer> counts = expectedCounts(source, lower, upper);
      Map<String, Double> max = expectedMax(source, lower, upper);
      int total = counts.values().stream().mapToInt(Integer::intValue).sum();
      for (OrderType orderType : List.of(OrderType.DESC, OrderType.ASC)) {
        List<String> expectedKeys = new ArrayList<>(max.keySet());
        Comparator<String> byMax = Comparator.comparing(max::get);
        expectedKeys.sort(orderType == OrderType.DESC ? byMax.reversed() : byMax);
        for (int size : new int[] {2, 100}) {
          TermsCollector terms =
              source
                  .newBuilder()
                  .setSize(size)
                  .setOrder(BucketOrder.newBuilder().setKey(NESTED).setOrder(orderType))
                  .build();
          BucketResult result = bucketResult(search(lower, upper, withNestedMax(terms)));
          String message = source.name() + " " + orderType + " size " + size;
          int expectedSize = Math.min(size, expectedKeys.size());
          assertEquals(message, counts.size(), result.getTotalBuckets());
          assertEquals(message, expectedSize, result.getBucketsCount());
          int returnedCount = 0;
          for (int i = 0; i < expectedSize; i++) {
            Bucket bucket = result.getBuckets(i);
            assertEquals(message, expectedKeys.get(i), bucket.getKey());
            assertEquals(message, counts.get(bucket.getKey()).intValue(), bucket.getCount());
            assertEquals(message, max.get(bucket.getKey()), nestedMax(bucket), 0);
            returnedCount += bucket.getCount();
          }
          assertEquals(message, total - returnedCount, result.getTotalOtherCounts());
        }
      }
    }
  }

  @Test
  public void testNoMatchingDocs() {
    for (Source source : allSources()) {
      for (String orderKey : List.of("_count", NESTED)) {
        TermsCollector terms =
            source
                .newBuilder()
                .setSize(10)
                .setOrder(BucketOrder.newBuilder().setKey(orderKey).setOrder(OrderType.DESC))
                .build();
        SearchResponse response = search(1000, 2000, withNestedMax(terms));
        assertEquals(0, response.getTotalHits().getValue());
        BucketResult result = bucketResult(response);
        String message = source.name() + " " + orderKey;
        assertEquals(message, 0, result.getBucketsCount());
        assertEquals(message, 0, result.getTotalBuckets());
        assertEquals(message, 0, result.getTotalOtherCounts());
      }
    }
  }
}
