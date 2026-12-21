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
package com.yelp.nrtsearch.server.handler;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.LiveSettingsV2Request;
import com.yelp.nrtsearch.server.grpc.RuntimeField;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.ScriptPlugin;
import com.yelp.nrtsearch.server.script.RuntimeScript;
import com.yelp.nrtsearch.server.script.ScriptContext;
import com.yelp.nrtsearch.server.script.ScriptEngine;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.ReaderUtil;
import org.junit.Test;

/**
 * Test that a runtime field whose segment factory provides no script for a segment is left off the
 * hits in that segment. This class uses the serial fetch path, {@link
 * RuntimeFieldMissingValueParallelFieldsFetchTest} uses parallel fetch by field.
 */
public class RuntimeFieldMissingValueFetchTest extends ServerTestCase {
  private static final int NUM_SEGMENTS = 4;
  private static final int DOCS_PER_SEGMENT = 5;
  private static final int NUM_DOCS = NUM_SEGMENTS * DOCS_PER_SEGMENT;

  /** Plugin with a runtime script that has no value for odd numbered segments. */
  public static class OddSegmentsMissingPlugin extends Plugin implements ScriptPlugin {
    @Override
    public Iterable<ScriptEngine> getScriptEngines(List<ScriptContext<?>> contexts) {
      return Collections.singletonList(
          new ScriptEngine() {
            @Override
            public String getLang() {
              return "odd_segments_missing";
            }

            @Override
            public <T> T compile(String source, ScriptContext<T> context) {
              RuntimeScript.Factory factory =
                  (Map<String, Object> params, DocLookup docLookup) ->
                      (LeafReaderContext leafContext) -> {
                        if (leafContext.ord % 2 == 1) {
                          return null;
                        }
                        return new RuntimeScript(params, docLookup, leafContext) {
                          @Override
                          public Object execute() {
                            return "segment_" + leafContext.ord;
                          }
                        };
                      };
              return context.factoryClazz.cast(factory);
            }
          });
    }
  }

  @Override
  protected List<Plugin> getPlugins(NrtsearchConfig configuration) {
    return Collections.singletonList(new OddSegmentsMissingPlugin());
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/script/runtime_field_script.json");
  }

  /** Index live settings to apply before documents are added, or null for defaults. */
  protected IndexLiveSettings getIndexLiveSettings() {
    return null;
  }

  @Override
  protected void initIndex(String name) throws Exception {
    IndexLiveSettings liveSettings = getIndexLiveSettings();
    if (liveSettings != null) {
      getBlockingStub()
          .liveSettingsV2(
              LiveSettingsV2Request.newBuilder()
                  .setIndexName(name)
                  .setLiveSettings(liveSettings)
                  .build());
    }
    IndexWriter writer = getGlobalState().getIndexOrThrow(name).getShard(0).writer;
    // don't want any merges for these tests
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);

    // add documents one chunk at a time to ensure multiple index segments
    List<AddDocumentRequest> requestChunk = new ArrayList<>();
    for (int id = 0; id < NUM_DOCS; ++id) {
      requestChunk.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(name)
              .putFields(
                  "doc_id",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id))
                      .build())
              .putFields(
                  "int_field",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(String.valueOf(id))
                      .build())
              .build());
      if (requestChunk.size() == DOCS_PER_SEGMENT) {
        addDocuments(requestChunk.stream());
        requestChunk.clear();
        writer.commit();
      }
    }
  }

  @Test
  public void testRuntimeFieldMissingForSegment() throws Exception {
    SearchResponse response =
        getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(NUM_DOCS)
                    .addRetrieveFields("doc_id")
                    .addRetrieveFields("int_field")
                    .addRetrieveFields("runtime_field")
                    .addRuntimeFields(
                        RuntimeField.newBuilder()
                            .setName("runtime_field")
                            .setScript(
                                Script.newBuilder()
                                    .setLang("odd_segments_missing")
                                    .setSource("unused")
                                    .build())
                            .build())
                    .build());
    assertEquals(NUM_DOCS, response.getHitsCount());

    ShardState shardState = getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX).getShard(0);
    SearcherAndTaxonomy s = shardState.acquire();
    try {
      List<LeafReaderContext> leaves = s.searcher().getIndexReader().leaves();
      assertEquals(NUM_SEGMENTS, leaves.size());
      int missingCount = 0;
      for (Hit hit : response.getHitsList()) {
        assertTrue(hit.containsFields("doc_id"));
        assertTrue(hit.containsFields("int_field"));
        int ord = ReaderUtil.subIndex(hit.getLuceneDocId(), leaves);
        if (ord % 2 == 1) {
          assertFalse(hit.toString(), hit.containsFields("runtime_field"));
          missingCount++;
        } else {
          Hit.CompositeFieldValue value = hit.getFieldsOrThrow("runtime_field");
          assertEquals(1, value.getFieldValueCount());
          assertEquals("segment_" + ord, value.getFieldValue(0).getTextValue());
        }
      }
      assertEquals(NUM_DOCS / 2, missingCount);
    } finally {
      shardState.release(s);
    }
  }
}
