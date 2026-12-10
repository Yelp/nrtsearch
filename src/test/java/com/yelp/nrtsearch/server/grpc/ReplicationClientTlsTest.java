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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;

import com.google.protobuf.ByteString;
import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient.DiscoveryFileAndPort;
import com.yelp.nrtsearch.server.security.CredentialSource.Port;
import com.yelp.nrtsearch.server.security.FileCredentialSource;
import com.yelp.nrtsearch.tools.cli.NrtsearchClientCommand;
import com.yelp.nrtsearch.tools.cli.WriteNRTPointCommand;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials;
import io.grpc.TlsServerCredentials.ClientAuth;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.TlsTesting;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import picocli.CommandLine;

/** Connects ReplicationServerClient over mTLS, with credentials from FileCredentialSource. */
public class ReplicationClientTlsTest {
  private static final long VERSION = 42;
  // Above gRPC's 4 MB default, so this fails unless the TLS channel sets the max message size.
  private static final int LARGE_MESSAGE_BYTES = 5 * 1024 * 1024;

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private FileCredentialSource source;
  private Server server;
  private ReplicationServerClient client;

  private String file(String testCert) throws IOException {
    File file = new File(folder.getRoot(), testCert);
    try (InputStream in = TlsTesting.loadCert(testCert)) {
      Files.copy(in, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
    }
    Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    return file.getAbsolutePath();
  }

  @Before
  public void setUp() throws Exception {
    TlsConfig tls =
        new TlsConfig(file("server1.pem"), file("server1.key"), file("ca.pem"), ClientAuth.REQUIRE);
    source =
        new FileCredentialSource(
            new SecurityConfig(
                "file", Optional.empty(), Optional.of(tls), Optional.empty(), 60, false));
    TlsServerCredentials.Builder credentials =
        TlsServerCredentials.newBuilder()
            .keyManager(source.keyManager(Port.REPLICATION))
            .trustManager(source.trustManager(Port.REPLICATION).get())
            .clientAuth(ClientAuth.REQUIRE);
    server =
        Grpc.newServerBuilderForPort(0, credentials.build())
            .addService(
                new ReplicationServerGrpc.ReplicationServerImplBase() {
                  @Override
                  public void recvCopyState(
                      CopyStateRequest request, StreamObserver<CopyState> observer) {
                    observer.onNext(
                        CopyState.newBuilder()
                            .setInfoBytes(ByteString.copyFrom(new byte[LARGE_MESSAGE_BYTES]))
                            .build());
                    observer.onCompleted();
                  }

                  @Override
                  public void writeNRTPoint(
                      IndexName request, StreamObserver<SearcherVersion> observer) {
                    observer.onNext(SearcherVersion.newBuilder().setVersion(VERSION).build());
                    observer.onCompleted();
                  }

                  @Override
                  public void getCurrentSearcherVersion(
                      IndexName request, StreamObserver<SearcherVersion> observer) {
                    observer.onNext(SearcherVersion.newBuilder().setVersion(VERSION).build());
                    observer.onCompleted();
                  }
                })
            .build()
            .start();
  }

  @After
  public void tearDown() throws Exception {
    if (client != null) {
      client.close();
    }
    server.shutdownNow();
    source.close();
  }

  @Test
  public void testHostAndPort() {
    // server1.pem is issued for *.test.google.fr, so this also shows hostnames aren't checked.
    client =
        new ReplicationServerClient(
            "localhost", server.getPort(), true, 5000, source.channelCredentials(Port.REPLICATION));
    assertEquals(VERSION, client.getCurrentSearcherVersion("index").getVersion());
  }

  @Test
  public void testDiscoveryFile() throws IOException {
    File discovery = folder.newFile("primary.json");
    Files.writeString(
        discovery.toPath(), "[{\"host\": \"localhost\", \"port\": " + server.getPort() + "}]");
    client =
        new ReplicationServerClient(
            new DiscoveryFileAndPort(discovery.getAbsolutePath(), 0),
            1000,
            5000,
            source.channelCredentials(Port.REPLICATION));
    assertEquals(VERSION, client.getCurrentSearcherVersion("index").getVersion());
  }

  @Test
  public void testPlaintextClientRejected() {
    client = new ReplicationServerClient("localhost", server.getPort(), true, 5000);
    assertThrows(StatusRuntimeException.class, () -> client.getCurrentSearcherVersion("index"));
  }

  @Test
  public void testCertFromOtherCaRejected() throws IOException {
    // badclient.pem is self-signed, not issued by ca.pem.
    client =
        new ReplicationServerClient(
            "localhost",
            server.getPort(),
            true,
            5000,
            TlsChannelCredentials.newBuilder()
                .keyManager(new File(file("badclient.pem")), new File(file("badclient.key")))
                .trustManager(source.trustManager(Port.REPLICATION).get())
                .build());
    assertThrows(StatusRuntimeException.class, () -> client.getCurrentSearcherVersion("index"));
  }

  @Test
  public void testInsecureCredentialsConstructorRejected() {
    client =
        new ReplicationServerClient(
            "localhost", server.getPort(), true, 5000, InsecureChannelCredentials.create());
    assertThrows(StatusRuntimeException.class, () -> client.getCurrentSearcherVersion("index"));
  }

  @Test
  public void testChannelCredentialsNeedTrustManager() throws Exception {
    TlsConfig noCa = new TlsConfig(file("server1.pem"), file("server1.key"), null, ClientAuth.NONE);
    try (FileCredentialSource clientOnly =
        new FileCredentialSource(
            new SecurityConfig(
                "file", Optional.of(noCa), Optional.empty(), Optional.empty(), 60, false))) {
      assertThrows(
          IllegalArgumentException.class, () -> clientOnly.channelCredentials(Port.CLIENT));
    }
  }

  @Test
  public void testLargeMessage() {
    client =
        new ReplicationServerClient(
            "localhost", server.getPort(), true, 5000, source.channelCredentials(Port.REPLICATION));
    assertEquals(LARGE_MESSAGE_BYTES, client.recvCopyState("index", "id", 0).getInfoBytes().size());
  }

  private int cli(String... args) {
    return new CommandLine(new NrtsearchClientCommand()).execute(args);
  }

  @Test
  public void testCliOverMtls() throws IOException {
    String port = String.valueOf(server.getPort());
    String[] tls = {
      "--tlsCaFile", file("ca.pem"),
      "--tlsCertFile", file("client.pem"),
      "--tlsKeyFile", file("client.key"),
      "--tlsAuthority", "foo.test.google.fr"
    };
    for (String command : List.of("currSearcherVer", WriteNRTPointCommand.WRITE_NRT_POINT)) {
      String[] args = {
        command, "--replicationTls", "-i", "index", "--host", "localhost", "-p", port
      };
      assertEquals(command, 0, cli(concat(tls, args)));
      // Without --replicationTls the replication connection is plaintext, which this port rejects.
      String[] plaintext = {command, "-i", "index", "--host", "localhost", "-p", port};
      assertNotEquals(command, 0, cli(concat(tls, plaintext)));
      assertNotEquals(command, 0, cli(plaintext));
    }
  }

  @Test
  public void testCliVerifiesHostname() throws IOException {
    // Unlike node-to-node connections, the CLI checks the hostname, so localhost doesn't match
    // server1.pem without --tlsAuthority.
    assertNotEquals(
        0,
        cli(
            "--tlsCaFile",
            file("ca.pem"),
            "--tlsCertFile",
            file("client.pem"),
            "--tlsKeyFile",
            file("client.key"),
            "currSearcherVer",
            "--replicationTls",
            "-i",
            "index",
            "--host",
            "localhost",
            "-p",
            String.valueOf(server.getPort())));
  }

  private static String[] concat(String[] a, String[] b) {
    String[] result = Arrays.copyOf(a, a.length + b.length);
    System.arraycopy(b, 0, result, a.length, b.length);
    return result;
  }

  @Test
  public void testCliTlsFlagsKeepReplicationPlaintext() throws IOException {
    // Client-port TLS flags alone must not switch a plaintext replication port to TLS.
    Server plaintext =
        Grpc.newServerBuilderForPort(0, InsecureServerCredentials.create())
            .addService(
                new ReplicationServerGrpc.ReplicationServerImplBase() {
                  @Override
                  public void getCurrentSearcherVersion(
                      IndexName request, StreamObserver<SearcherVersion> observer) {
                    observer.onNext(SearcherVersion.newBuilder().setVersion(VERSION).build());
                    observer.onCompleted();
                  }
                })
            .build()
            .start();
    try {
      assertEquals(
          0,
          cli(
              "--tlsCaFile",
              file("ca.pem"),
              "--tlsCertFile",
              file("client.pem"),
              "--tlsKeyFile",
              file("client.key"),
              "currSearcherVer",
              "-i",
              "index",
              "--host",
              "localhost",
              "-p",
              String.valueOf(plaintext.getPort())));
    } finally {
      plaintext.shutdownNow();
    }
  }
}
