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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.RefreshRequest;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.ShardState;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.search.SearcherLifetimeManager;
import org.junit.AfterClass;
import org.junit.Test;

/** Tests for searching a specific searcher version. */
public class SearchHandlerVersionTest extends ServerTestCase {
  private static final AtomicInteger docId = new AtomicInteger();
  private static final ScheduledExecutorService scheduler =
      Executors.newSingleThreadScheduledExecutor();

  @AfterClass
  public static void shutdownScheduler() {
    scheduler.shutdownNow();
  }

  @Override
  protected void initIndex(String name) throws Exception {
    addDocAndRefresh();
  }

  private static void addDoc() throws Exception {
    AddDocumentRequest request =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields(
                "doc_id",
                MultiValuedField.newBuilder()
                    .addValue(String.valueOf(docId.getAndIncrement()))
                    .build())
            .putFields("vendor_name", MultiValuedField.newBuilder().addValue("vendor").build())
            .build();
    addDocuments(java.util.stream.Stream.of(request));
  }

  private static void addDocAndRefresh() throws Exception {
    addDoc();
    getBlockingStub().refresh(RefreshRequest.newBuilder().setIndexName(DEFAULT_TEST_INDEX).build());
  }

  private static IndexState getIndexState() throws Exception {
    return getGlobalState().getIndexOrThrow(DEFAULT_TEST_INDEX);
  }

  private static ShardState getShardState() throws Exception {
    return getIndexState().getShard(0);
  }

  private static long getCurrentVersion() throws Exception {
    ShardState shardState = getShardState();
    SearcherAndTaxonomy s = shardState.acquire();
    try {
      return ((DirectoryReader) s.searcher().getIndexReader()).getVersion();
    } finally {
      shardState.release(s);
    }
  }

  private static int getCurrentReaderRefCount() throws Exception {
    ShardState shardState = getShardState();
    SearcherAndTaxonomy s = shardState.acquire();
    try {
      return s.searcher().getIndexReader().getRefCount() - 1;
    } finally {
      shardState.release(s);
    }
  }

  private static SearchRequest versionRequest(long version) {
    return SearchRequest.newBuilder()
        .setIndexName(DEFAULT_TEST_INDEX)
        .setTopHits(100)
        .addRetrieveFields("doc_id")
        .setVersion(version)
        .build();
  }

  @Test
  public void testCurrentVersion() throws Exception {
    // new searcher version that has not been recorded in the searcher lifetime manager
    addDocAndRefresh();
    long version = getCurrentVersion();
    SearchResponse response = getBlockingStub().search(versionRequest(version));
    assertEquals(version, response.getSearchState().getSearcherVersion());
    assertEquals(docId.get(), response.getHitsCount());
  }

  @Test(timeout = 60000)
  public void testFutureVersionAfterRefresh() throws Exception {
    long version = getCurrentVersion();
    long requestedVersion = version + 1;
    int expectedHits = docId.get() + 1;

    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<?> refreshFuture =
          executor.submit(
              () -> {
                Thread.sleep(500);
                addDocAndRefresh();
                return null;
              });
      SearchResponse response =
          getBlockingStub()
              .withDeadlineAfter(30, TimeUnit.SECONDS)
              .search(versionRequest(requestedVersion));
      refreshFuture.get();
      assertTrue(response.getSearchState().getSearcherVersion() >= requestedVersion);
      assertEquals(expectedHits, response.getHitsCount());
    } finally {
      executor.shutdownNow();
    }
  }

  @Test(timeout = 60000)
  public void testFutureVersionNeverArrives_grpc() throws Exception {
    long version = getCurrentVersion();
    try {
      getBlockingStub()
          .withDeadlineAfter(500, TimeUnit.MILLISECONDS)
          .search(versionRequest(version + 1000));
      fail();
    } catch (StatusRuntimeException e) {
      assertEquals(Status.Code.DEADLINE_EXCEEDED, e.getStatus().getCode());
    }
  }

  @Test(timeout = 20000)
  public void testFutureVersionNeverArrives_deadline() throws Exception {
    long version = getCurrentVersion();
    long requestedVersion = version + 1000;
    IndexState indexState = getIndexState();
    ShardState shardState = getShardState();
    Context.CancellableContext context =
        Context.current().withDeadlineAfter(300, TimeUnit.MILLISECONDS, scheduler);
    try {
      context.call(
          () ->
              SearchHandler.getSearcherAndTaxonomy(
                  versionRequest(requestedVersion), indexState, shardState, null, null));
      fail();
    } catch (StatusRuntimeException e) {
      assertEquals(Status.Code.DEADLINE_EXCEEDED, e.getStatus().getCode());
      String description = e.getStatus().getDescription();
      assertTrue(description, description.contains("version=" + requestedVersion));
      assertTrue(description, description.contains("currentVersion=" + version));
    } finally {
      context.cancel(null);
    }
  }

  @Test(timeout = 20000)
  public void testFutureVersionRequestCancelled() throws Exception {
    long version = getCurrentVersion();
    long requestedVersion = version + 1000;
    IndexState indexState = getIndexState();
    ShardState shardState = getShardState();
    // no deadline, so only cancellation can stop the wait before the maximum wait time
    Context.CancellableContext context = Context.current().withCancellation();
    scheduler.schedule(() -> context.cancel(null), 300, TimeUnit.MILLISECONDS);
    try {
      context.call(
          () ->
              SearchHandler.getSearcherAndTaxonomy(
                  versionRequest(requestedVersion), indexState, shardState, null, null));
      fail();
    } catch (StatusRuntimeException e) {
      assertEquals(Status.Code.CANCELLED, e.getStatus().getCode());
      String description = e.getStatus().getDescription();
      assertTrue(description, description.contains("version=" + requestedVersion));
      assertTrue(description, description.contains("currentVersion=" + version));
    }
  }

  @Test
  public void testExpiredVersion() throws Exception {
    // record a searcher version in the lifetime manager with a normal search
    addDocAndRefresh();
    SearchRequest currentRequest =
        SearchRequest.newBuilder().setIndexName(DEFAULT_TEST_INDEX).setTopHits(10).build();
    long oldVersion =
        getBlockingStub().search(currentRequest).getSearchState().getSearcherVersion();

    // record a newer version, then prune the older one
    addDocAndRefresh();
    long currentVersion =
        getBlockingStub().search(currentRequest).getSearchState().getSearcherVersion();
    assertTrue(currentVersion > oldVersion);
    getShardState().slm.prune(new SearcherLifetimeManager.PruneByAge(0));

    int refCountBefore = getCurrentReaderRefCount();
    try {
      getBlockingStub().search(versionRequest(oldVersion));
      fail();
    } catch (StatusRuntimeException e) {
      assertEquals(Status.Code.INTERNAL, e.getStatus().getCode());
      String description = e.getStatus().getDescription();
      assertTrue(
          description,
          description.contains(
              "searcher: This searcher has expired version="
                  + oldVersion
                  + " vs currentVersion="
                  + currentVersion));
    }
    // the current searcher reference acquired to check the version must be released
    assertEquals(refCountBefore, getCurrentReaderRefCount());
  }
}
