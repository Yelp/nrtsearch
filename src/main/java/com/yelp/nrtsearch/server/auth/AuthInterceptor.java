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

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import com.yelp.nrtsearch.server.grpc.LuceneServerGrpc;
import com.yelp.nrtsearch.server.security.CredentialSource;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Rejects calls on the client port that have no known caller, except for the configured
 * unauthenticated LuceneServer methods. The caller is attached to the gRPC context as {@link
 * #CALLER}.
 */
public class AuthInterceptor implements ServerInterceptor {
  public static final Context.Key<Caller> CALLER = Context.key("nrtsearch-caller");

  private final CredentialSource credentialSource;
  private final Set<String> unauthenticatedMethods;

  /**
   * @param credentialSource source of the current callers
   * @param unauthenticatedMethods LuceneServer method names allowed without credentials
   * @throws IllegalArgumentException if a name is not a LuceneServer method
   */
  public AuthInterceptor(CredentialSource credentialSource, List<String> unauthenticatedMethods) {
    this.credentialSource = credentialSource;
    Set<String> known =
        LuceneServerGrpc.getServiceDescriptor().getMethods().stream()
            .map(MethodDescriptor::getBareMethodName)
            .collect(Collectors.toSet());
    for (String method : unauthenticatedMethods) {
      if (!known.contains(method)) {
        throw new IllegalArgumentException("Unknown unauthenticatedMethods entry: " + method);
      }
    }
    this.unauthenticatedMethods =
        unauthenticatedMethods.stream()
            .map(m -> MethodDescriptor.generateFullMethodName(LuceneServerGrpc.SERVICE_NAME, m))
            .collect(Collectors.toUnmodifiableSet());
  }

  @Override
  public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
      ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
    Optional<Caller> caller =
        Authenticator.authenticate(
            headers,
            call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION),
            credentialSource.callers());
    if (caller.isPresent()) {
      return Contexts.interceptCall(
          Context.current().withValue(CALLER, caller.get()), call, headers, next);
    }
    if (unauthenticatedMethods.contains(call.getMethodDescriptor().getFullMethodName())) {
      return next.startCall(call, headers);
    }
    // Same message for missing and wrong credentials, so it reveals nothing about either.
    call.close(
        Status.UNAUTHENTICATED.withDescription("Missing or invalid credentials"), new Metadata());
    return new ServerCall.Listener<>() {};
  }
}
