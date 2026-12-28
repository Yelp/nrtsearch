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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.doc.DocLookup;
import com.yelp.nrtsearch.server.field.IndexableFieldDef;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.Analyzer;
import com.yelp.nrtsearch.server.grpc.CustomAnalyzer;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.MatchPhrasePrefixQuery;
import com.yelp.nrtsearch.server.grpc.NameAndParams;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.Script;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.VirtualField;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.stream.Stream;
import org.apache.lucene.analysis.TokenStream;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.junit.Test;

/** Tests validation done when building a {@link MatchPhrasePrefixQuery} from a request. */
public class MatchPhrasePrefixQueryBuildTest extends ServerTestCase {

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    return getFieldsFromJson(
        """
        {
          "indexName": "test_index",
          "field": [
            {"name": "doc_id", "type": "_ID", "search": true, "storeDocValues": true},
            {"name": "text_field", "type": "TEXT", "search": true}
          ]
        }
        """);
  }

  @Override
  protected void initIndex(String name) throws Exception {
    addDocuments(
        Stream.of(
            AddDocumentRequest.newBuilder()
                .setIndexName(name)
                .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
                .putFields(
                    "text_field", MultiValuedField.newBuilder().addValue("pie ix street").build())
                .build()));
  }

  private DocLookup getDocLookup() throws IOException {
    return getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX).docLookup;
  }

  /** Analyzer with a multi word synonym, which produces a token graph. */
  private static Analyzer graphAnalyzer() {
    return Analyzer.newBuilder()
        .setCustom(
            CustomAnalyzer.newBuilder()
                .setTokenizer(NameAndParams.newBuilder().setName("standard"))
                .addTokenFilters(
                    NameAndParams.newBuilder()
                        .setName("synonymV2")
                        .putParams("synonyms", "ix, pie-ix")
                        .putParams("parserFormat", "nrtsearch")
                        .putParams("analyzerName", "standard")))
        .build();
  }

  @Test
  public void testGraphAnalyzer() throws IOException {
    MatchPhrasePrefixQuery request =
        MatchPhrasePrefixQuery.newBuilder()
            .setField("text_field")
            .setQuery("ix st")
            .setAnalyzer(graphAnalyzer())
            .build();
    DocLookup docLookup = getDocLookup();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> com.yelp.nrtsearch.server.query.MatchPhrasePrefixQuery.build(request, docLookup));
    assertEquals("MatchPhrasePrefixQuery does not support graph type analyzers", e.getMessage());
  }

  @Test
  public void testVirtualFieldNotIndexable() {
    SearchRequest request =
        SearchRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .setTopHits(10)
            .addVirtualFields(
                VirtualField.newBuilder()
                    .setName("virtual_field")
                    .setScript(Script.newBuilder().setLang("js").setSource("1.0")))
            .setQuery(
                Query.newBuilder()
                    .setMatchPhrasePrefixQuery(
                        MatchPhrasePrefixQuery.newBuilder()
                            .setField("virtual_field")
                            .setQuery("pie i")))
            .build();
    StatusRuntimeException e =
        assertThrows(
            StatusRuntimeException.class, () -> getGrpcServer().getBlockingStub().search(request));
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("MatchPhrasePrefixQuery requires an indexable field"));
  }

  @Test
  public void testPrefixWithoutExpansions() {
    assertEquals(0, search("pie ix zzz").getHitsCount());
    assertEquals(0, search("zzz").getHitsCount());
    assertEquals(1, search("pie ix st").getHitsCount());
  }

  @Test
  public void testTokenStreamWithoutTermAttribute() throws IOException {
    TokenStream emptyStream =
        new TokenStream() {
          @Override
          public boolean incrementToken() {
            return false;
          }
        };
    IndexableFieldDef<?> fieldDef =
        (IndexableFieldDef<?>) getDocLookup().getFieldDefOrThrow("text_field");
    assertTrue(
        com.yelp.nrtsearch.server.query.MatchPhrasePrefixQuery.createQueryFromTokenStream(
                emptyStream, fieldDef, 0, 0)
            instanceof MatchNoDocsQuery);
  }

  private SearchResponse search(String text) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setTopHits(10)
                .setQuery(
                    Query.newBuilder()
                        .setMatchPhrasePrefixQuery(
                            MatchPhrasePrefixQuery.newBuilder()
                                .setField("text_field")
                                .setQuery(text)))
                .build());
  }
}
