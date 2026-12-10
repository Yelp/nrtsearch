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
package com.yelp.nrtsearch.server.search;

import com.yelp.nrtsearch.server.field.FieldDef;
import com.yelp.nrtsearch.server.field.properties.VectorQueryable;
import com.yelp.nrtsearch.server.grpc.KnnQuery;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.query.MinThresholdQuery;
import com.yelp.nrtsearch.server.query.QueryNodeMapper;
import com.yelp.nrtsearch.server.query.vector.WithVectorTotalHits;
import java.io.IOException;
import org.apache.lucene.search.BoostQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.search.join.BitSetProducer;
import org.apache.lucene.search.join.QueryBitSetProducer;
import org.apache.lucene.search.join.ToChildBlockJoinQuery;

/**
 * Helpers for KNN queries. The methods fall into two groups, by the request path that uses them:
 *
 * <ul>
 *   <li>Shared by the plain path and the multi-retriever path: {@link #buildKnnQuery} and {@link
 *       #getVectorTotalHits}.
 *   <li>Plain path, which handles {@code SearchRequest.knn}: {@link #resolveKnnQueryAndBoost}.
 * </ul>
 *
 * <p>The multi-retriever path rewrites a KNN retriever query like any other retriever query, and
 * only reads the total hits of the vector search from the result.
 */
public class KnnUtils {
  // ---- Plain path (SearchRequest.knn) ----

  /**
   * Resolve (execute) the knn query and apply the boost. Resolving the query produces a new query
   * that matches the vector top hits. The boost is applied to this new query.
   *
   * @param knnQuery lucene knn query
   * @param boost boost to apply to the query
   * @param indexSearcher index searcher
   * @param vectorDiagnosticsBuilder diagnostics builder for vector search
   * @return vector search results query with boost applied
   * @throws IOException if query rewrite fails
   */
  public static Query resolveKnnQueryAndBoost(
      Query knnQuery,
      float boost,
      IndexSearcher indexSearcher,
      SearchResponse.Diagnostics.VectorDiagnostics.Builder vectorDiagnosticsBuilder)
      throws IOException {

    long vectorSearchStart = System.nanoTime();
    // Rewriting the query executes the vector search using the executor from the index searcher
    Query rewrittenQuery = knnQuery.rewrite(indexSearcher);

    // fill diagnostic info
    vectorDiagnosticsBuilder.setSearchTimeMs(((System.nanoTime() - vectorSearchStart) / 1000000.0));
    setVectorTotalHits(knnQuery, rewrittenQuery, vectorDiagnosticsBuilder);

    if (boost != 1.0f) {
      rewrittenQuery = new BoostQuery(rewrittenQuery, boost);
    }
    return rewrittenQuery;
  }

  private static void setVectorTotalHits(
      Query knnQuery,
      Query rewrittenQuery,
      SearchResponse.Diagnostics.VectorDiagnostics.Builder vectorDiagnosticsBuilder) {
    com.yelp.nrtsearch.server.grpc.TotalHits vectorTotalHits =
        getVectorTotalHits(knnQuery, rewrittenQuery);
    if (vectorTotalHits != null) {
      vectorDiagnosticsBuilder.setTotalHits(vectorTotalHits);
    }
  }

  // ---- Shared by both paths ----

  /**
   * Get the total hits of the vector search of a rewritten KNN query. For an HNSW search this is
   * the number of vectors it visited. The query must have been rewritten, which runs the vector
   * search.
   *
   * @param knnQuery the knn query that was rewritten, before the rewrite
   * @param rewrittenQuery the result of the rewrite
   * @return total hits, or null if the query does not report them
   * @throws IllegalStateException if the query should report them but does not
   */
  public static com.yelp.nrtsearch.server.grpc.TotalHits getVectorTotalHits(
      Query knnQuery, Query rewrittenQuery) {
    Query vectorQuery = knnQuery;
    if (vectorQuery instanceof MinThresholdQuery minThresholdQuery) {
      vectorQuery = minThresholdQuery.getWrapped();
    }
    if (!(vectorQuery instanceof WithVectorTotalHits withVectorTotalHits)) {
      return null;
    }
    TotalHits vectorTotalHits = withVectorTotalHits.getTotalHits();
    if (vectorTotalHits == null) {
      if (rewrittenQuery instanceof MatchNoDocsQuery) {
        // Lucene skips the vector search entirely when the filter rewrites to match no
        // documents, so the per leaf results are never merged and total hits is not set
        vectorTotalHits = new TotalHits(0, TotalHits.Relation.EQUAL_TO);
      } else {
        throw new IllegalStateException(
            "Vector total hits not available after rewrite of knn query: " + knnQuery);
      }
    }
    return com.yelp.nrtsearch.server.grpc.TotalHits.newBuilder()
        .setRelation(
            com.yelp.nrtsearch.server.grpc.TotalHits.Relation.valueOf(
                vectorTotalHits.relation().name()))
        .setValue(vectorTotalHits.value())
        .build();
  }

  /**
   * Construct lucene knn query from grpc knn query.
   *
   * @param knnQuery knn query definition
   * @param indexState index state
   * @return lucene knn query
   */
  public static Query buildKnnQuery(KnnQuery knnQuery, IndexState indexState) {
    String field = knnQuery.getField();
    FieldDef fieldDef = indexState.getFieldOrThrow(field);
    if (!(fieldDef instanceof VectorQueryable vectorQueryable)) {
      throw new IllegalArgumentException("Field does not support vector search: " + field);
    }

    // Path to nested document containing this field
    String fieldNestedPath = IndexState.getFieldBaseNestedPath(field, indexState);
    // Path to parent document, this will be null if the field is in the root document
    String parentNestedPath = IndexState.getFieldBaseNestedPath(fieldNestedPath, indexState);

    Query filterQuery;
    if (knnQuery.hasFilter()) {
      filterQuery = QueryNodeMapper.getInstance().getQuery(knnQuery.getFilter(), indexState);
    } else {
      filterQuery = null;
    }

    BitSetProducer parentBitSetProducer = null;
    if (parentNestedPath != null) {
      Query parentQuery =
          QueryNodeMapper.getInstance().getNestedPathQuery(indexState, parentNestedPath);
      parentBitSetProducer = new QueryBitSetProducer(parentQuery);
      if (filterQuery != null) {
        // Filter query is applied to the parent document only
        filterQuery =
            QueryNodeMapper.getInstance()
                .applyQueryNestedPath(filterQuery, indexState, parentNestedPath);
        filterQuery = new ToChildBlockJoinQuery(filterQuery, parentBitSetProducer);
      }
    }
    return vectorQueryable.getKnnQuery(knnQuery, filterQuery, parentBitSetProducer);
  }
}
