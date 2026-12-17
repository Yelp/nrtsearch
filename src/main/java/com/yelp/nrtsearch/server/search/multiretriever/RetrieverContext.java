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

import com.yelp.nrtsearch.server.grpc.TotalHits;
import com.yelp.nrtsearch.server.rescore.RescoreTask;
import com.yelp.nrtsearch.server.search.collectors.DocCollector;
import java.util.Objects;
import org.apache.lucene.search.Query;

public class RetrieverContext {
  private static final float DEFAULT_BOOST = 1.0f;

  /** Type of retriever, used to determine execution behavior in SearchHandler. */
  public enum RetrieverType {
    TEXT,
    KNN
  }

  private final String name;
  private final RetrieverType retrieverType;
  private final float boost;
  private final RetrieverQuery retrieverQuery;
  private final DocCollector docCollector;
  private final RescoreTask rescoreTask;
  private final int topHits;
  private final double rewriteTimeMs;
  private final TotalHits vectorTotalVisited;

  private RetrieverContext(Builder builder) {
    this.name = Objects.requireNonNull(builder.name, "Retriever name must be set");
    this.retrieverType =
        Objects.requireNonNull(
            builder.retrieverType, "Retriever type must be set on retriever: " + name);
    this.boost = builder.boost > 0 ? builder.boost : DEFAULT_BOOST;
    this.retrieverQuery =
        Objects.requireNonNull(
            builder.retrieverQuery, "Retriever query must be set on retriever: " + name);
    this.docCollector =
        Objects.requireNonNull(
            builder.docCollector, "Doc collector must be set on retriever: " + name);
    this.rescoreTask = builder.rescoreTask;
    this.topHits = builder.topHits;
    this.rewriteTimeMs = builder.rewriteTimeMs;
    this.vectorTotalVisited = builder.vectorTotalVisited;
  }

  public static Builder newBuilder(String name) {
    return new Builder(name);
  }

  public static class Builder {

    private final String name;
    private RetrieverType retrieverType;
    private float boost = DEFAULT_BOOST;
    private RetrieverQuery retrieverQuery;
    private DocCollector docCollector;
    private RescoreTask rescoreTask;
    private int topHits;
    private double rewriteTimeMs;
    private TotalHits vectorTotalVisited;

    private Builder(String name) {
      this.name = name;
    }

    public Builder retrieverType(RetrieverType retrieverType) {
      this.retrieverType = retrieverType;
      return this;
    }

    public Builder boost(float boost) {
      this.boost = boost;
      return this;
    }

    /** Set the holder of this retriever's parsed and rewritten queries. Required. */
    public Builder retrieverQuery(RetrieverQuery retrieverQuery) {
      this.retrieverQuery = retrieverQuery;
      return this;
    }

    public Builder docCollector(DocCollector docCollector) {
      this.docCollector = docCollector;
      return this;
    }

    public Builder rescoreTask(RescoreTask rescoreTask) {
      this.rescoreTask = rescoreTask;
      return this;
    }

    /** Set the time spent rewriting the query of this retriever, in milliseconds. */
    public Builder rewriteTimeMs(double rewriteTimeMs) {
      this.rewriteTimeMs = rewriteTimeMs;
      return this;
    }

    /** Set the total hits of the vector search, for KNN retrievers only. */
    public Builder vectorTotalVisited(TotalHits vectorTotalVisited) {
      this.vectorTotalVisited = vectorTotalVisited;
      return this;
    }

    public Builder topHits(int topHits) {
      this.topHits = topHits;
      return this;
    }

    /**
     * Build the retriever context.
     *
     * @throws NullPointerException if the name, retriever type, retriever query or doc collector is
     *     not set
     */
    public RetrieverContext build() {
      return new RetrieverContext(this);
    }
  }

  public String getName() {
    return name;
  }

  public RetrieverType getRetrieverType() {
    return retrieverType;
  }

  public float getBoost() {
    return boost;
  }

  /**
   * Get the query to execute. Same as {@link #getRewrittenQuery()}, kept for compatibility with
   * existing callers.
   *
   * @throws IllegalStateException if the rewritten query is not set
   */
  public Query getQuery() {
    return getRewrittenQuery();
  }

  /** Get the query as parsed from the request, before rewrite. */
  public Query getParsedQuery() {
    return retrieverQuery.getParsedQuery();
  }

  /**
   * Get the rewritten (resolved) query.
   *
   * @throws IllegalStateException if the rewritten query is not set
   */
  public Query getRewrittenQuery() {
    if (!retrieverQuery.isRewritten()) {
      throw new IllegalStateException(
          "Rewritten query has not been set on retriever context: " + name);
    }
    return retrieverQuery.getRewrittenQuery();
  }

  public DocCollector getDocCollector() {
    return docCollector;
  }

  public RescoreTask getRescoreTask() {
    return rescoreTask;
  }

  /** Get the time spent rewriting the query of this retriever, in milliseconds. */
  public double getRewriteTimeMs() {
    return rewriteTimeMs;
  }

  /** Get the total hits of the vector search, or null for a text retriever. */
  public TotalHits getVectorTotalVisited() {
    return vectorTotalVisited;
  }

  public int getTopHits() {
    return topHits;
  }
}
