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
package com.yelp.nrtsearch.server.security;

import static org.junit.Assert.assertEquals;

import io.grpc.Grpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials;
import io.grpc.health.v1.HealthCheckRequest;
import io.grpc.health.v1.HealthGrpc;
import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.OpenSslContextOption;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslProvider;
import io.grpc.protobuf.services.HealthStatusManager;
import io.grpc.testing.TlsTesting;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Test;

/**
 * Netty reads {@code jdk.tls.namedGroups} once per JVM, so each handshake check runs in a fresh JVM
 * through {@link #main}. The peer there offers only X25519MLKEM768, so the handshake succeeds only
 * if grpc's default TLS offers it too.
 */
public class PostQuantumTlsTest {
  private static final String PQ_ONLY = "X25519MLKEM768";
  private static final String SERVER = "server";
  private static final String CLIENT = "client";

  private final String originalProperty = System.getProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY);

  @After
  public void restoreProperty() {
    if (originalProperty == null) {
      System.clearProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY);
    } else {
      System.setProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY, originalProperty);
    }
  }

  @Test
  public void testSetsDefaultWhenUnset() {
    System.clearProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY);
    PostQuantumTls.preferByDefault();
    assertEquals(
        PostQuantumTls.DEFAULT_NAMED_GROUPS,
        System.getProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY));
  }

  @Test
  public void testKeepsOperatorSetting() {
    System.setProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY, "x25519");
    PostQuantumTls.preferByDefault();
    assertEquals("x25519", System.getProperty(PostQuantumTls.NAMED_GROUPS_PROPERTY));
  }

  @Test
  public void testServerAcceptsPostQuantumOnlyClient() throws Exception {
    assertEquals("OK", runHandshake(SERVER, true));
  }

  @Test
  public void testClientConnectsToPostQuantumOnlyServer() throws Exception {
    assertEquals("OK", runHandshake(CLIENT, true));
  }

  /** Shows the checks above would fail without the default, so they test something. */
  @Test
  public void testWithoutDefaultPostQuantumIsNotOffered() throws Exception {
    assertEquals("FAILED", runHandshake(SERVER, false));
    assertEquals("FAILED", runHandshake(CLIENT, false));
  }

  private static String runHandshake(String side, boolean preferPostQuantum)
      throws IOException, InterruptedException {
    List<String> command = new ArrayList<>();
    command.add(ProcessHandle.current().info().command().orElseThrow());
    command.add("--enable-native-access=ALL-UNNAMED");
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add(PostQuantumTlsTest.class.getName());
    command.add(side);
    command.add(Boolean.toString(preferPostQuantum));
    Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
    String output;
    try (InputStream in = process.getInputStream()) {
      output = new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
    if (!process.waitFor(60, TimeUnit.SECONDS) || process.exitValue() != 0) {
      process.destroyForcibly();
      throw new AssertionError("Handshake JVM failed:\n" + output);
    }
    String[] lines = output.strip().split("\n");
    return lines[lines.length - 1].strip();
  }

  /**
   * Runs in a fresh JVM. Args: which side uses grpc's default TLS ({@code server} or {@code
   * client}), and whether to call {@link PostQuantumTls#preferByDefault()}. Prints OK or FAILED.
   */
  public static void main(String[] args) throws Exception {
    if (Boolean.parseBoolean(args[1])) {
      PostQuantumTls.preferByDefault();
    }
    boolean defaultServer = SERVER.equals(args[0]);
    Server server = defaultServer ? defaultServer() : postQuantumOnlyServer();
    ManagedChannel channel =
        defaultServer ? postQuantumOnlyChannel(server.getPort()) : defaultChannel(server.getPort());
    try {
      HealthGrpc.newBlockingStub(channel)
          .withDeadlineAfter(10, TimeUnit.SECONDS)
          .check(HealthCheckRequest.getDefaultInstance());
      System.out.println("OK");
    } catch (StatusRuntimeException e) {
      System.out.println("FAILED");
    } finally {
      channel.shutdownNow();
      server.shutdownNow();
    }
  }

  /** Built like the nrtsearch server ports. */
  private static Server defaultServer() throws IOException {
    TlsServerCredentials.Builder credentials =
        TlsServerCredentials.newBuilder()
            .keyManager(TlsTesting.loadCert("server1.pem"), TlsTesting.loadCert("server1.key"));
    return Grpc.newServerBuilderForPort(0, credentials.build())
        .addService(new HealthStatusManager().getHealthService())
        .build()
        .start();
  }

  /** Built like replication and CLI channels. */
  private static ManagedChannel defaultChannel(int port) throws IOException {
    TlsChannelCredentials.Builder credentials =
        TlsChannelCredentials.newBuilder().trustManager(TlsTesting.loadCert("ca.pem"));
    return Grpc.newChannelBuilderForAddress("localhost", port, credentials.build())
        .overrideAuthority("foo.test.google.fr")
        .build();
  }

  private static Server postQuantumOnlyServer() throws IOException {
    SslContextBuilder ssl =
        GrpcSslContexts.configure(
                SslContextBuilder.forServer(
                    TlsTesting.loadCert("server1.pem"), TlsTesting.loadCert("server1.key")),
                SslProvider.OPENSSL)
            .option(OpenSslContextOption.GROUPS, new String[] {PQ_ONLY});
    return NettyServerBuilder.forPort(0)
        .sslContext(ssl.build())
        .addService(new HealthStatusManager().getHealthService())
        .build()
        .start();
  }

  private static ManagedChannel postQuantumOnlyChannel(int port) throws IOException {
    InputStream ca = TlsTesting.loadCert("ca.pem");
    SslContextBuilder ssl =
        GrpcSslContexts.configure(
                SslContextBuilder.forClient().trustManager(ca), SslProvider.OPENSSL)
            .option(OpenSslContextOption.GROUPS, new String[] {PQ_ONLY});
    return NettyChannelBuilder.forAddress("localhost", port)
        .sslContext(ssl.build())
        .overrideAuthority("foo.test.google.fr")
        .build();
  }
}
