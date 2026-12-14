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
import com.yelp.nrtsearch.server.monitoring.AuthMetrics;
import com.yelp.nrtsearch.server.security.CredentialSource;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.ForwardingServerCall;
import io.grpc.ForwardingServerCallListener;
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
 * unauthenticated LuceneServer methods, and LuceneServer calls the caller has no grant for. The
 * caller is attached to the gRPC context as {@link #CALLER}.
 */
public class AuthInterceptor implements ServerInterceptor {
  public static final Context.Key<Caller> CALLER = Context.key("nrtsearch-caller");
  private static final String LUCENE_SERVER_PREFIX = LuceneServerGrpc.SERVICE_NAME + "/";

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
    String method = call.getMethodDescriptor().getFullMethodName();
    if (caller.isPresent()) {
      Context context = Context.current().withValue(CALLER, caller.get());
      // Open methods need no grant. Other services (proto reflection) need only a caller.
      if (unauthenticatedMethods.contains(method) || !method.startsWith(LUCENE_SERVER_PREFIX)) {
        return Contexts.interceptCall(context, call, headers, next);
      }
      GuardedCall<ReqT, RespT> guarded = new GuardedCall<>(call);
      ServerCall.Listener<ReqT> listener = Contexts.interceptCall(context, guarded, headers, next);
      return new AuthorizingListener<>(listener, guarded, caller.get(), RpcPermissions.get(method));
    }
    if (unauthenticatedMethods.contains(method)) {
      return next.startCall(call, headers);
    }
    // Same message for missing and wrong credentials, so it reveals nothing about either.
    AuthMetrics.deniedRequests
        .labelValues(AuthMetrics.UNAUTHENTICATED, call.getMethodDescriptor().getBareMethodName())
        .inc();
    call.close(
        Status.UNAUTHENTICATED.withDescription("Missing or invalid credentials"), new Metadata());
    return new ServerCall.Listener<>() {};
  }

  /**
   * Checks every request message before the handler sees it. On a denial it closes the call, tells
   * the handler the call was cancelled, and drops everything after.
   */
  /**
   * The call as the handler sees it. After a denial the handler is told the call was cancelled, and
   * may still try to respond or close it; those are dropped since the call is already closed.
   */
  private static class GuardedCall<ReqT, RespT>
      extends ForwardingServerCall.SimpleForwardingServerCall<ReqT, RespT> {
    private volatile boolean denied;

    GuardedCall(ServerCall<ReqT, RespT> call) {
      super(call);
    }

    void deny(Status status) {
      denied = true;
      super.close(status, new Metadata());
    }

    @Override
    public void sendHeaders(Metadata headers) {
      if (!denied) {
        super.sendHeaders(headers);
      }
    }

    @Override
    public void sendMessage(RespT message) {
      if (!denied) {
        super.sendMessage(message);
      }
    }

    @Override
    public void close(Status status, Metadata trailers) {
      if (!denied) {
        super.close(status, trailers);
      }
    }
  }

  private static class AuthorizingListener<ReqT, RespT>
      extends ForwardingServerCallListener.SimpleForwardingServerCallListener<ReqT> {
    private final GuardedCall<ReqT, RespT> call;
    private final Caller caller;
    private final RpcPermissions.Rule rule;
    private boolean allowedBefore;
    private boolean denied;

    AuthorizingListener(
        ServerCall.Listener<ReqT> delegate,
        GuardedCall<ReqT, RespT> call,
        Caller caller,
        RpcPermissions.Rule rule) {
      super(delegate);
      this.call = call;
      this.caller = caller;
      this.rule = rule;
    }

    @Override
    public void onMessage(ReqT message) {
      if (denied) {
        return;
      }
      String denial = Authorizer.check(caller, rule, message, allowedBefore);
      if (denial == null) {
        allowedBefore = true;
        super.onMessage(message);
        return;
      }
      denied = true;
      AuthMetrics.deniedRequests
          .labelValues(
              AuthMetrics.PERMISSION_DENIED, call.getMethodDescriptor().getBareMethodName())
          .inc();
      call.deny(Status.PERMISSION_DENIED.withDescription(denial));
      super.onCancel();
    }

    @Override
    public void onHalfClose() {
      if (!denied) {
        super.onHalfClose();
      }
    }

    @Override
    public void onReady() {
      if (!denied) {
        super.onReady();
      }
    }

    @Override
    public void onCancel() {
      if (!denied) {
        super.onCancel();
      }
    }

    @Override
    public void onComplete() {
      if (!denied) {
        super.onComplete();
      }
    }
  }
}
