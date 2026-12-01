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
package com.yelp.nrtsearch.server.search.multiretriever;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.search.collectors.DocCollector;
import java.io.IOException;
import java.io.UncheckedIOException;
import org.apache.lucene.index.MultiReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.junit.Test;

public class MultiRetrieverContextTest {

  private static RetrieverContext buildRetriever(String name) {
    RetrieverQuery retrieverQuery = new RetrieverQuery(new MatchAllDocsQuery());
    try {
      retrieverQuery.rewrite(new IndexSearcher(new MultiReader()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return RetrieverContext.newBuilder(name)
        .retrieverType(RetrieverContext.RetrieverType.TEXT)
        .retrieverQuery(retrieverQuery)
        .docCollector(mock(DocCollector.class))
        .build();
  }

  @Test
  public void testSingleRetriever() {
    RetrieverContext retriever = buildRetriever("text");
    MultiRetrieverContext context =
        MultiRetrieverContext.newBuilder().addRetrieverContext(retriever).build();

    assertSame(retriever, context.getRetrieverContext("text"));
    assertEquals(1, context.getRetrieverContextMap().size());
  }

  @Test
  public void testMultiRetriever() {
    RetrieverContext text = buildRetriever("text");
    RetrieverContext knn = buildRetriever("knn");
    MultiRetrieverContext context =
        MultiRetrieverContext.newBuilder()
            .addRetrieverContext(text)
            .addRetrieverContext(knn)
            .build();

    assertSame(text, context.getRetrieverContext("text"));
    assertSame(knn, context.getRetrieverContext("knn"));
    assertEquals(2, context.getRetrieverContextMap().size());
  }

  @Test
  public void testRetrieverOrderPreserved() {
    RetrieverContext first = buildRetriever("first");
    RetrieverContext second = buildRetriever("second");
    RetrieverContext third = buildRetriever("third");
    MultiRetrieverContext context =
        MultiRetrieverContext.newBuilder()
            .addRetrieverContext(first)
            .addRetrieverContext(second)
            .addRetrieverContext(third)
            .build();

    String[] keys = context.getRetrieverContextMap().keySet().toArray(new String[0]);
    assertEquals("first", keys[0]);
    assertEquals("second", keys[1]);
    assertEquals("third", keys[2]);
  }

  @Test(expected = IllegalArgumentException.class)
  public void testDuplicateNameThrowsException() {
    MultiRetrieverContext.newBuilder()
        .addRetrieverContext(buildRetriever("text"))
        .addRetrieverContext(buildRetriever("text"))
        .build();
  }

  @Test(expected = IllegalArgumentException.class)
  public void testEmptyThrows() {
    MultiRetrieverContext.newBuilder().build();
  }

  private static RetrieverContext retrieverOf(String name, RetrieverQuery retrieverQuery) {
    return RetrieverContext.newBuilder(name)
        .retrieverType(RetrieverContext.RetrieverType.TEXT)
        .retrieverQuery(retrieverQuery)
        .docCollector(mock(DocCollector.class))
        .build();
  }

  @Test
  public void testUnionRewrittenQueriesBeforeRetrieversRewritten() throws IOException {
    RetrieverQuery first = new RetrieverQuery(new MatchAllDocsQuery());
    RetrieverQuery second = new RetrieverQuery(new MatchAllDocsQuery());
    MultiRetrieverContext context =
        MultiRetrieverContext.newBuilder()
            .addRetrieverContext(retrieverOf("first", first))
            .addRetrieverContext(retrieverOf("second", second))
            .build();

    assertThrows(IllegalStateException.class, context::unionRewrittenQueries);
    first.rewrite(new IndexSearcher(new MultiReader()));
    assertThrows(IllegalStateException.class, context::unionRewrittenQueries);
  }

  @Test
  public void testUnionRewrittenQueriesInRequestOrder() throws IOException {
    Query firstQuery = new TermQuery(new Term("f", "a"));
    Query secondQuery = new TermQuery(new Term("f", "b"));
    // A single clause boolean query rewrites to its clause, so the union must use the rewritten
    // queries, not the parsed ones
    RetrieverQuery first =
        new RetrieverQuery(
            new BooleanQuery.Builder().add(firstQuery, BooleanClause.Occur.SHOULD).build());
    RetrieverQuery second =
        new RetrieverQuery(
            new BooleanQuery.Builder().add(secondQuery, BooleanClause.Occur.SHOULD).build());
    IndexSearcher searcher = new IndexSearcher(new MultiReader());
    first.rewrite(searcher);
    second.rewrite(searcher);
    MultiRetrieverContext context =
        MultiRetrieverContext.newBuilder()
            .addRetrieverContext(retrieverOf("first", first))
            .addRetrieverContext(retrieverOf("second", second))
            .build();

    Query expected =
        new BooleanQuery.Builder()
            .add(firstQuery, BooleanClause.Occur.SHOULD)
            .add(secondQuery, BooleanClause.Occur.SHOULD)
            .build();
    assertEquals(expected, context.unionRewrittenQueries());
  }
}
