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
package com.yelp.nrtsearch.server.grpc;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;

import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.After;
import org.junit.Test;

public class ApiKeyCredentialsTest {
  private Server server;
  private ManagedChannel channel;

  @After
  public void tearDown() {
    if (channel != null) {
      channel.shutdownNow();
    }
    if (server != null) {
      server.shutdownNow();
    }
  }

  @Test
  public void testSendsBearerHeader() throws Exception {
    AtomicReference<String> received = new AtomicReference<>();
    ServerInterceptor capture =
        new ServerInterceptor() {
          @Override
          public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
              ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            received.set(headers.get(ApiKeyCredentials.AUTHORIZATION));
            return next.startCall(call, headers);
          }
        };
    LuceneServerGrpc.LuceneServerImplBase service =
        new LuceneServerGrpc.LuceneServerImplBase() {
          @Override
          public void status(
              HealthCheckRequest request, StreamObserver<HealthCheckResponse> observer) {
            observer.onNext(HealthCheckResponse.getDefaultInstance());
            observer.onCompleted();
          }
        };
    String name = InProcessServerBuilder.generateName();
    server =
        InProcessServerBuilder.forName(name)
            .addService(ServerInterceptors.intercept(service, capture))
            .build()
            .start();
    channel = InProcessChannelBuilder.forName(name).build();

    LuceneServerGrpc.newBlockingStub(channel)
        .withCallCredentials(new ApiKeyCredentials("my-key"))
        .status(HealthCheckRequest.getDefaultInstance());
    assertEquals("Bearer my-key", received.get());
  }

  @Test
  public void testToStringHidesKey() {
    assertFalse(new ApiKeyCredentials("my-key").toString().contains("my-key"));
  }

  @Test
  public void testEmptyKeyRejected() {
    assertThrows(IllegalArgumentException.class, () -> new ApiKeyCredentials(""));
    assertThrows(IllegalArgumentException.class, () -> new ApiKeyCredentials(null));
  }
}
