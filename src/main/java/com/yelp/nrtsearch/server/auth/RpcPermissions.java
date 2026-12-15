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

import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.CrossIndexQuery;
import com.yelp.nrtsearch.server.grpc.LuceneServerGrpc;
import io.grpc.MethodDescriptor;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * The permission each LuceneServer RPC needs, and the indices each request message targets,
 * including indices referenced inside it, such as by a cross-index query. Every RPC must be listed;
 * a test enforces this so new RPCs can't skip authorization.
 */
public final class RpcPermissions {

  /**
   * What an RPC requires.
   *
   * @param permission permission needed on each target index
   * @param indices reads the target indices from one request message, or null for cluster-level
   *     RPCs, which need the permission on all indices. A stream message that continues an earlier
   *     one may return no indices.
   */
  public record Rule(Permission permission, Function<Object, List<String>> indices) {
    public boolean isClusterLevel() {
      return indices == null;
    }
  }

  private static final Map<String, Rule> RULES = new HashMap<>();

  static {
    index(LuceneServerGrpc.getSearchMethod(), SEARCH, r -> withReferences(r.getIndexName(), r));
    index(LuceneServerGrpc.getSearchV2Method(), SEARCH, r -> withReferences(r.getIndexName(), r));
    index(
        LuceneServerGrpc.getSearchStreamMethod(),
        SEARCH,
        r ->
            r.hasRankingRequest()
                ? withReferences(
                    r.getRankingRequest().getSearchRequest().getIndexName(),
                    r.getRankingRequest().getSearchRequest())
                : List.of());
    index(LuceneServerGrpc.getStatsMethod(), SEARCH, r -> List.of(r.getIndexName()));

    index(LuceneServerGrpc.getAddDocumentsMethod(), WRITE, RpcPermissions::addDocumentIndices);
    index(LuceneServerGrpc.getDeleteMethod(), WRITE, RpcPermissions::addDocumentIndices);
    // Indices referenced by its queries need WRITE too: stricter than needed, never looser.
    index(
        LuceneServerGrpc.getDeleteByQueryMethod(), WRITE, r -> withReferences(r.getIndexName(), r));
    index(LuceneServerGrpc.getDeleteAllMethod(), WRITE, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getRefreshMethod(), WRITE, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getCommitMethod(), WRITE, r -> List.of(r.getIndexName()));

    index(LuceneServerGrpc.getCreateIndexMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getDeleteIndexMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getLiveSettingsMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getLiveSettingsV2Method(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getRegisterFieldsMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getUpdateFieldsMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getSettingsMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getSettingsV2Method(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getStartIndexMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getStartIndexV2Method(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getStopIndexMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getCreateSnapshotMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getReleaseSnapshotMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(
        LuceneServerGrpc.getGetAllSnapshotIndexGenMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getBackupWarmingQueriesMethod(), ADMIN, r -> List.of(r.getIndex()));
    index(LuceneServerGrpc.getStateMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getIndexStateMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getForceMergeMethod(), ADMIN, r -> List.of(r.getIndexName()));
    index(LuceneServerGrpc.getForceMergeDeletesMethod(), ADMIN, r -> List.of(r.getIndexName()));

    Stream.of(
            LuceneServerGrpc.getReloadStateMethod(),
            LuceneServerGrpc.getNodeInfoMethod(),
            LuceneServerGrpc.getGlobalStateMethod(),
            LuceneServerGrpc.getIndicesMethod(),
            LuceneServerGrpc.getStatusMethod(),
            LuceneServerGrpc.getReadyMethod(),
            LuceneServerGrpc.getMetricsMethod(),
            LuceneServerGrpc.getCustomMethod())
        .forEach(m -> add(m, new Rule(ADMIN, null)));
  }

  /**
   * Message fields, anywhere in a request, that name another index the request reads, by message
   * type. A test fails if a reachable message names an index without an entry here.
   */
  static final Map<String, String> INDEX_REFERENCES =
      Map.of(CrossIndexQuery.getDescriptor().getFullName(), "index");

  private RpcPermissions() {}

  /** The request's own index plus every index referenced anywhere inside it. */
  private static List<String> withReferences(String index, Message request) {
    List<String> indices = new ArrayList<>();
    indices.add(index);
    collectReferences(request, indices);
    return indices;
  }

  // Walks every set message field, so references are found at any depth: in boolean clauses,
  // rescorers, retrievers or other cross-index queries.
  static void collectReferences(Message message, List<String> indices) {
    String field = INDEX_REFERENCES.get(message.getDescriptorForType().getFullName());
    if (field != null) {
      indices.add((String) message.getField(message.getDescriptorForType().findFieldByName(field)));
    }
    for (Map.Entry<FieldDescriptor, Object> entry : message.getAllFields().entrySet()) {
      if (entry.getKey().getJavaType() != FieldDescriptor.JavaType.MESSAGE) {
        continue;
      }
      if (entry.getKey().isRepeated()) {
        for (Object value : (List<?>) entry.getValue()) {
          collectReferences((Message) value, indices);
        }
      } else {
        collectReferences((Message) entry.getValue(), indices);
      }
    }
  }

  /**
   * @param fullMethodName gRPC full method name, e.g. {@code luceneserver.LuceneServer/search}
   * @return the rule, or null if the method is not a LuceneServer RPC
   */
  public static Rule get(String fullMethodName) {
    return RULES.get(fullMethodName);
  }

  static Map<String, Rule> rules() {
    return Map.copyOf(RULES);
  }

  // Both fields count, so a request can't name one index and write to another. Never empty, so
  // an unset name is checked (and denied) rather than skipped.
  private static List<String> addDocumentIndices(AddDocumentRequest r) {
    if (r.getIndexNamesCount() == 0) {
      return List.of(r.getIndexName());
    }
    return r.getIndexName().isEmpty()
        ? r.getIndexNamesList()
        : Stream.concat(Stream.of(r.getIndexName()), r.getIndexNamesList().stream()).toList();
  }

  @SuppressWarnings("unchecked")
  private static <ReqT> void index(
      MethodDescriptor<ReqT, ?> method,
      Permission permission,
      Function<ReqT, List<String>> indices) {
    add(method, new Rule(permission, m -> indices.apply((ReqT) m)));
  }

  private static void add(MethodDescriptor<?, ?> method, Rule rule) {
    if (RULES.put(method.getFullMethodName(), rule) != null) {
      throw new IllegalStateException("Duplicate rule: " + method.getFullMethodName());
    }
  }
}
