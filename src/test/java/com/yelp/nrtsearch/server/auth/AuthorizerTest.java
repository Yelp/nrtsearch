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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.GlobalStateRequest;
import com.yelp.nrtsearch.server.grpc.LuceneServerGrpc;
import com.yelp.nrtsearch.server.grpc.ReducedHitList;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.StreamSearchRequest;
import io.grpc.MethodDescriptor;
import org.junit.Test;

public class AuthorizerTest {
  private static final Callers CALLERS =
      Callers.parse(
          String.join(
              "\n",
              "callers:",
              "  - name: reader",
              "    certSubject: CN=reader",
              "    grants: [{indices: [products, orders-*], permissions: [SEARCH]}]",
              "  - name: writer",
              "    certSubject: CN=writer",
              "    grants: [{indices: [products], permissions: [WRITE]}]",
              "  - name: ops",
              "    certSubject: CN=ops",
              "    grants: [{indices: ['*'], permissions: [ADMIN]}]",
              "  - name: nobody",
              "    certSubject: CN=nobody"));

  private static Caller caller(String subject) {
    return CALLERS.forCertSubject(subject).get();
  }

  private static String check(String subject, MethodDescriptor<?, ?> method, Object message) {
    return Authorizer.check(
        caller(subject), RpcPermissions.get(method.getFullMethodName()), message, false);
  }

  private static SearchRequest search(String index) {
    return SearchRequest.newBuilder().setIndexName(index).build();
  }

  @Test
  public void testIndexGrant() {
    assertNull(check("CN=reader", LuceneServerGrpc.getSearchMethod(), search("products")));
    assertNull(check("CN=reader", LuceneServerGrpc.getSearchMethod(), search("orders-2026")));
    assertEquals(
        "Caller reader lacks SEARCH on index users",
        check("CN=reader", LuceneServerGrpc.getSearchMethod(), search("users")));
  }

  @Test
  public void testPermissionHierarchy() {
    AddDocumentRequest add = AddDocumentRequest.newBuilder().setIndexName("products").build();
    assertNull(check("CN=writer", LuceneServerGrpc.getAddDocumentsMethod(), add));
    // WRITE includes SEARCH, SEARCH doesn't include WRITE.
    assertNull(check("CN=writer", LuceneServerGrpc.getSearchMethod(), search("products")));
    assertEquals(
        "Caller reader lacks WRITE on index products",
        check("CN=reader", LuceneServerGrpc.getAddDocumentsMethod(), add));
  }

  @Test
  public void testEveryIndexInRequestChecked() {
    AddDocumentRequest twoIndices =
        AddDocumentRequest.newBuilder().addIndexNames("products").addIndexNames("users").build();
    assertEquals(
        "Caller writer lacks WRITE on index users",
        check("CN=writer", LuceneServerGrpc.getAddDocumentsMethod(), twoIndices));
  }

  @Test
  public void testClusterLevelNeedsStarGrant() {
    GlobalStateRequest request = GlobalStateRequest.getDefaultInstance();
    assertNull(check("CN=ops", LuceneServerGrpc.getGlobalStateMethod(), request));
    // A pattern like orders-* doesn't grant cluster-level access, even with ADMIN.
    assertEquals(
        "Caller reader lacks ADMIN on all indices (*)",
        check("CN=reader", LuceneServerGrpc.getGlobalStateMethod(), request));
  }

  @Test
  public void testNoGrants() {
    assertEquals(
        "Caller nobody lacks SEARCH on index products",
        check("CN=nobody", LuceneServerGrpc.getSearchMethod(), search("products")));
  }

  @Test
  public void testUnsetIndexDenied() {
    assertEquals(
        "Caller reader lacks SEARCH on index (unset)",
        check("CN=reader", LuceneServerGrpc.getSearchMethod(), SearchRequest.getDefaultInstance()));
  }

  @Test
  public void testStreamContinuation() {
    RpcPermissions.Rule rule =
        RpcPermissions.get(LuceneServerGrpc.getSearchStreamMethod().getFullMethodName());
    StreamSearchRequest reduced =
        StreamSearchRequest.newBuilder()
            .setReducedHitList(ReducedHitList.getDefaultInstance())
            .build();
    // A follow-up message is allowed only after an earlier message of the call was.
    assertNull(Authorizer.check(caller("CN=reader"), rule, reduced, true));
    assertEquals(
        "request names no index", Authorizer.check(caller("CN=reader"), rule, reduced, false));
  }

  @Test
  public void testNoRuleDenied() {
    assertEquals(
        "no permission rule for this method",
        Authorizer.check(caller("CN=ops"), null, search("products"), false));
  }

  @Test
  public void testGlobMatches() {
    assertTrue(Authorizer.globMatches("*", ""));
    assertTrue(Authorizer.globMatches("*", "anything"));
    assertTrue(Authorizer.globMatches("orders-*", "orders-"));
    assertTrue(Authorizer.globMatches("orders-*", "orders-2026"));
    assertTrue(Authorizer.globMatches("*-v2", "products-v2"));
    assertTrue(Authorizer.globMatches("a*b*c", "aXXbYYc"));
    assertTrue(Authorizer.globMatches("products", "products"));
    assertFalse(Authorizer.globMatches("orders-*", "orders"));
    assertFalse(Authorizer.globMatches("products", "products-v2"));
    assertFalse(Authorizer.globMatches("a*b*c", "aXXbYY"));
    assertFalse(Authorizer.globMatches("", "x"));
  }
}
