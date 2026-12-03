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
package com.yelp.nrtsearch.server.auth;

import static com.yelp.nrtsearch.server.auth.Permission.ADMIN;
import static com.yelp.nrtsearch.server.auth.Permission.SEARCH;
import static com.yelp.nrtsearch.server.auth.Permission.WRITE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.Sets;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.IndexStateRequest;
import com.yelp.nrtsearch.server.grpc.LuceneServerGrpc;
import com.yelp.nrtsearch.server.grpc.RankingRequest;
import com.yelp.nrtsearch.server.grpc.ReducedHitList;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.StreamSearchRequest;
import io.grpc.MethodDescriptor;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.Test;

public class RpcPermissionsTest {

  private static RpcPermissions.Rule rule(MethodDescriptor<?, ?> method) {
    return RpcPermissions.get(method.getFullMethodName());
  }

  private static List<String> indices(MethodDescriptor<?, ?> method, Object request) {
    return rule(method).indices().apply(request);
  }

  @Test
  public void testEveryRpcHasExactlyOneRule() {
    Set<String> rpcs =
        LuceneServerGrpc.getServiceDescriptor().getMethods().stream()
            .map(MethodDescriptor::getFullMethodName)
            .collect(Collectors.toSet());
    Set<String> rules = RpcPermissions.rules().keySet();
    assertEquals(
        "RPCs without a rule, add them to RpcPermissions", Set.of(), Sets.difference(rpcs, rules));
    assertEquals(
        "Rules for RPCs that no longer exist, remove them from RpcPermissions",
        Set.of(),
        Sets.difference(rules, rpcs));
  }

  @Test
  public void testPermissions() {
    assertEquals(SEARCH, rule(LuceneServerGrpc.getSearchMethod()).permission());
    assertEquals(WRITE, rule(LuceneServerGrpc.getAddDocumentsMethod()).permission());
    assertEquals(ADMIN, rule(LuceneServerGrpc.getDeleteIndexMethod()).permission());
  }

  @Test
  public void testClusterLevel() {
    assertTrue(rule(LuceneServerGrpc.getGlobalStateMethod()).isClusterLevel());
    assertTrue(rule(LuceneServerGrpc.getCustomMethod()).isClusterLevel());
    assertEquals(ADMIN, rule(LuceneServerGrpc.getCustomMethod()).permission());
    assertFalse(rule(LuceneServerGrpc.getSearchMethod()).isClusterLevel());
  }

  @Test
  public void testUnknownMethod() {
    assertNull(RpcPermissions.get("luceneserver.ReplicationServer/addReplicas"));
  }

  @Test
  public void testSingleIndex() {
    assertEquals(
        List.of("products"),
        indices(
            LuceneServerGrpc.getSearchMethod(),
            SearchRequest.newBuilder().setIndexName("products").build()));
    assertEquals(
        List.of("products"),
        indices(
            LuceneServerGrpc.getIndexStateMethod(),
            IndexStateRequest.newBuilder().setIndexName("products").build()));
  }

  @Test
  public void testAddDocumentIndices() {
    MethodDescriptor<?, ?> add = LuceneServerGrpc.getAddDocumentsMethod();
    assertEquals(
        List.of("a"), indices(add, AddDocumentRequest.newBuilder().setIndexName("a").build()));
    assertEquals(
        List.of("b", "c"),
        indices(
            add, AddDocumentRequest.newBuilder().addIndexNames("b").addIndexNames("c").build()));
    assertEquals(
        List.of("a", "b"),
        indices(add, AddDocumentRequest.newBuilder().setIndexName("a").addIndexNames("b").build()));
    // Unset name is kept so it is denied, not skipped.
    assertEquals(List.of(""), indices(add, AddDocumentRequest.getDefaultInstance()));
  }

  @Test
  public void testSearchStreamPhases() {
    MethodDescriptor<?, ?> stream = LuceneServerGrpc.getSearchStreamMethod();
    StreamSearchRequest ranking =
        StreamSearchRequest.newBuilder()
            .setRankingRequest(
                RankingRequest.newBuilder()
                    .setSearchRequest(SearchRequest.newBuilder().setIndexName("products")))
            .build();
    assertEquals(List.of("products"), indices(stream, ranking));
    StreamSearchRequest reduced =
        StreamSearchRequest.newBuilder()
            .setReducedHitList(ReducedHitList.getDefaultInstance())
            .build();
    assertEquals(List.of(), indices(stream, reduced));
  }

  @Test
  public void testImplies() {
    assertTrue(ADMIN.implies(SEARCH));
    assertTrue(WRITE.implies(WRITE));
    assertFalse(SEARCH.implies(WRITE));
  }
}
