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
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import io.grpc.CallOptions;
import io.grpc.ConnectivityState;
import io.grpc.ManagedChannel;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.ServerCalls;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Regression test for RP-16584: the replica replication server must accept the keepalive pings sent
 * by primaries (ReplicationServerClient uses keepAliveWithoutCalls(true)). With grpc server
 * defaults (permitKeepAliveTime=5min, permitKeepAliveWithoutCalls=false) the server's
 * KeepAliveEnforcer sends GOAWAY ENHANCE_YOUR_CALM "too_many_pings" after 3 strikes and closes the
 * connection, killing in flight calls.
 *
 * <p>Uses real Netty transport since the in-process transport does not send HTTP/2 PINGs. The grpc
 * client clamps keepAliveTime to a minimum of 10 seconds
 * (KeepAliveManager.clampKeepAliveTimeInNanos, with no public or internal override), so the client
 * pings every 10s and the default server enforcer issues its GOAWAY on the third ping, about 30s
 * after the last HEADERS/DATA write.
 */
public class ReplicationKeepAliveTest {
  private static final String NETTY_CLIENT_HANDLER_LOGGER =
      "io.grpc.netty.shaded.io.grpc.netty.NettyClientHandler";
  // Minimum allowed by the grpc client
  private static final long CLIENT_KEEP_ALIVE_TIME_SEC = 10;
  private static final long CLIENT_KEEP_ALIVE_TIMEOUT_SEC = 5;
  // Long enough for at least 3 client pings, which is when the default enforcer sends GOAWAY
  private static final long QUIET_PERIOD_MS = 35_000;
  private static final String TOO_MANY_PINGS = "too_many_pings";

  // Keep a strong reference so the logger (and our handler) is not garbage collected
  private static final Logger clientHandlerLogger = Logger.getLogger(NETTY_CLIENT_HANDLER_LOGGER);

  private static final MethodDescriptor.Marshaller<String> STRING_MARSHALLER =
      new MethodDescriptor.Marshaller<>() {
        @Override
        public InputStream stream(String value) {
          return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public String parse(InputStream stream) {
          try {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
      };

  /**
   * Unary method, request is the number of ms the server waits (writing nothing) before replying.
   */
  private static final MethodDescriptor<String, String> DELAY_METHOD =
      MethodDescriptor.<String, String>newBuilder()
          .setType(MethodDescriptor.MethodType.UNARY)
          .setFullMethodName(
              MethodDescriptor.generateFullMethodName("keepalive.test.Delay", "Delay"))
          .setRequestMarshaller(STRING_MARSHALLER)
          .setResponseMarshaller(STRING_MARSHALLER)
          .build();

  private final List<String> clientLogMessages = new CopyOnWriteArrayList<>();
  private final Handler logHandler =
      new Handler() {
        private final SimpleFormatter formatter = new SimpleFormatter();

        @Override
        public void publish(LogRecord record) {
          clientLogMessages.add(formatter.formatMessage(record));
        }

        @Override
        public void flush() {}

        @Override
        public void close() {}
      };

  private ScheduledExecutorService scheduler;
  private Server server;
  private ManagedChannel channel;

  @Before
  public void setUp() {
    scheduler = Executors.newSingleThreadScheduledExecutor();
    logHandler.setLevel(Level.ALL);
    clientHandlerLogger.addHandler(logHandler);
  }

  @After
  public void tearDown() throws InterruptedException {
    clientHandlerLogger.removeHandler(logHandler);
    if (channel != null) {
      channel.shutdownNow();
      channel.awaitTermination(10, TimeUnit.SECONDS);
    }
    if (server != null) {
      server.shutdownNow();
      server.awaitTermination(10, TimeUnit.SECONDS);
    }
    scheduler.shutdownNow();
  }

  @Test
  public void testIdleConnectionSurvivesKeepAlivePings() throws Exception {
    startServer(true);
    startChannel();

    assertEquals("done", call(0, 10));
    Thread.sleep(QUIET_PERIOD_MS);

    assertNoTooManyPings();
    // The connection was never closed by the server
    assertEquals(ConnectivityState.READY, channel.getState(false));
    assertEquals("done", call(0, 10));
    assertNoTooManyPings();
  }

  @Test
  public void testSilentInFlightCallSurvivesKeepAlivePings() throws Exception {
    startServer(true);
    startChannel();

    // Server writes nothing for the quiet period, so the enforcer counters are never reset
    assertEquals("done", call(QUIET_PERIOD_MS, 60));
    assertNoTooManyPings();
    assertEquals(ConnectivityState.READY, channel.getState(false));
  }

  /** Negative control: without configureReplicationServer the failure reproduces. */
  @Test
  public void testDefaultServerKillsSilentInFlightCall() throws Exception {
    startServer(false);
    startChannel();

    long start = System.nanoTime();
    try {
      call(60_000, 90);
      fail("Expected call to fail with too_many_pings");
    } catch (StatusRuntimeException e) {
      Status.Code code = e.getStatus().getCode();
      assertTrue(
          "Unexpected status: " + e.getStatus(),
          code == Status.Code.RESOURCE_EXHAUSTED || code == Status.Code.UNAVAILABLE);
      assertNotNull(e.getStatus().getDescription());
      assertTrue(
          "Unexpected status: " + e.getStatus(),
          e.getStatus().getDescription().contains(TOO_MANY_PINGS));
    }
    long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    assertTrue("Call failed too late: " + elapsedMs + "ms", elapsedMs < 60_000);
    assertTooManyPingsLogged(0);
  }

  /** Negative control: without configureReplicationServer idle pings are rejected. */
  @Test
  public void testDefaultServerRejectsIdlePings() throws Exception {
    startServer(false);
    startChannel();

    assertEquals("done", call(0, 10));
    assertTooManyPingsLogged(QUIET_PERIOD_MS + 10_000);
    assertFalse(
        "Expected server to close the connection",
        channel.getState(false) == ConnectivityState.READY);
  }

  private void startServer(boolean applyReplicationConfig) throws Exception {
    NettyServerBuilder builder = NettyServerBuilder.forPort(0).addService(delayService());
    if (applyReplicationConfig) {
      NrtsearchServer.configureReplicationServer(builder, getConfig());
    }
    server = builder.build().start();
  }

  private void startChannel() {
    channel =
        NettyChannelBuilder.forAddress("localhost", server.getPort())
            .usePlaintext()
            .keepAliveTime(CLIENT_KEEP_ALIVE_TIME_SEC, TimeUnit.SECONDS)
            .keepAliveTimeout(CLIENT_KEEP_ALIVE_TIMEOUT_SEC, TimeUnit.SECONDS)
            .keepAliveWithoutCalls(true)
            .build();
  }

  private static NrtsearchConfig getConfig() {
    String config =
        String.join("\n", "nodeName: \"server_foo\"", "replicationPermitKeepAliveTimeSec: 1");
    return new NrtsearchConfig(new ByteArrayInputStream(config.getBytes()));
  }

  private ServerServiceDefinition delayService() {
    return ServerServiceDefinition.builder("keepalive.test.Delay")
        .addMethod(
            DELAY_METHOD,
            ServerCalls.asyncUnaryCall(
                (request, responseObserver) ->
                    scheduler.schedule(
                        () -> {
                          responseObserver.onNext("done");
                          responseObserver.onCompleted();
                        },
                        Long.parseLong(request),
                        TimeUnit.MILLISECONDS)))
        .build();
  }

  private String call(long serverDelayMs, long deadlineSec) {
    return ClientCalls.blockingUnaryCall(
        channel,
        DELAY_METHOD,
        CallOptions.DEFAULT.withDeadlineAfter(deadlineSec, TimeUnit.SECONDS),
        String.valueOf(serverDelayMs));
  }

  private boolean tooManyPingsLogged() {
    return clientLogMessages.stream()
        .anyMatch(m -> m.contains("ENHANCE_YOUR_CALM") && m.contains(TOO_MANY_PINGS));
  }

  private void assertNoTooManyPings() {
    assertFalse("Unexpected GOAWAY: " + clientLogMessages, tooManyPingsLogged());
  }

  private void assertTooManyPingsLogged(long waitMs) throws InterruptedException {
    long deadline = System.currentTimeMillis() + waitMs;
    while (!tooManyPingsLogged() && System.currentTimeMillis() < deadline) {
      Thread.sleep(100);
    }
    assertTrue("Expected too_many_pings GOAWAY, logs: " + clientLogMessages, tooManyPingsLogged());
  }
}
