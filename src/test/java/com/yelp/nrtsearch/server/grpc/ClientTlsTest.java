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
import static org.junit.Assert.assertTrue;

import com.google.inject.Guice;
import com.yelp.nrtsearch.module.TestNrtsearchModule;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import com.yelp.nrtsearch.test_utils.PortUtils;
import com.yelp.nrtsearch.tools.cli.NrtsearchClientCommand;
import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.grpc.TlsServerCredentials.ClientAuth;
import io.grpc.testing.TlsTesting;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.ClassRule;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import picocli.CommandLine;

/** Starts {@link NrtsearchServer} with TLS on the client port and connects to it. */
public class ClientTlsTest {
  private static final String BUCKET = "client-tls-test";

  @ClassRule public static final AmazonS3Provider S3_PROVIDER = new AmazonS3Provider(BUCKET);
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private NrtsearchServer server;
  private ExecutorFactory executorFactory;
  private ManagedChannel channel;
  private int port;

  @After
  public void tearDown() throws IOException {
    if (channel != null) {
      channel.shutdownNow();
    }
    if (server != null) {
      server.stop();
    }
    if (executorFactory != null) {
      executorFactory.close();
    }
  }

  private String file(String testCert) throws IOException {
    File file = new File(folder.getRoot(), testCert);
    try (InputStream in = TlsTesting.loadCert(testCert)) {
      Files.copy(in, file.toPath(), StandardCopyOption.REPLACE_EXISTING);
    }
    Files.setPosixFilePermissions(file.toPath(), PosixFilePermissions.fromString("rw-------"));
    return file.getAbsolutePath();
  }

  private void startServer(String clientAuth, String credentialSource) throws IOException {
    startServerWithConfig(
        "security:",
        "  credentialSource: " + credentialSource,
        "  tls:",
        "    certFile: " + file("server1.pem"),
        "    keyFile: " + file("server1.key"),
        "    caFile: " + file("ca.pem"),
        "    clientAuth: " + clientAuth);
  }

  private void startServerWithConfig(String... securityLines) throws IOException {
    port = PortUtils.findAvailablePort();
    String config =
        String.join(
            "\n",
            "port: " + port,
            "replicationPort: " + PortUtils.findAvailablePort(),
            "bucketName: " + BUCKET,
            "stateDir: " + folder.newFolder("state"),
            "indexDir: " + folder.newFolder("index"),
            String.join("\n", securityLines));
    NrtsearchConfig configuration =
        new NrtsearchConfig(new ByteArrayInputStream(config.getBytes()));
    executorFactory = new ExecutorFactory(configuration.getThreadPoolConfiguration());
    server =
        Guice.createInjector(
                new TestNrtsearchModule(
                    configuration,
                    S3_PROVIDER.getAmazonS3(),
                    S3_PROVIDER.getS3AsyncClient(),
                    executorFactory))
            .getInstance(NrtsearchServer.class);
    server.start();
  }

  private TlsChannelCredentials.Builder trustingCa() throws IOException {
    return TlsChannelCredentials.newBuilder().trustManager(new File(file("ca.pem")));
  }

  private TransferStatusCode status(ChannelCredentials credentials) {
    if (channel != null) {
      channel.shutdownNow();
    }
    channel =
        Grpc.newChannelBuilderForAddress("localhost", port, credentials)
            // server1.pem is issued for *.test.google.fr
            .overrideAuthority("foo.test.google.fr")
            .build();
    return LuceneServerGrpc.newBlockingStub(channel)
        .withDeadlineAfter(10, TimeUnit.SECONDS)
        .status(HealthCheckRequest.getDefaultInstance())
        .getHealth();
  }

  private ChannelCredentials clientWithCert() throws IOException {
    return trustingCa()
        .keyManager(new File(file("client.pem")), new File(file("client.key")))
        .build();
  }

  private void assertRejected(ChannelCredentials credentials) {
    assertThrows(StatusRuntimeException.class, () -> status(credentials));
  }

  @Test
  public void testNoSecurityConfigServesPlaintext() throws IOException {
    startServerWithConfig();
    assertEquals(TransferStatusCode.Done, status(InsecureChannelCredentials.create()));
  }

  @Test
  public void testEmptySecuritySectionServesPlaintext() throws IOException {
    startServerWithConfig("security:");
    assertEquals(TransferStatusCode.Done, status(InsecureChannelCredentials.create()));
  }

  @Test
  public void testTls() throws IOException {
    startServer("NONE", "file");
    assertEquals(TransferStatusCode.Done, status(trustingCa().build()));
  }

  @Test
  public void testPlaintextClientRejected() throws IOException {
    startServer("NONE", "file");
    assertEquals(TransferStatusCode.Done, status(trustingCa().build()));
    assertRejected(InsecureChannelCredentials.create());
  }

  @Test
  public void testMtls() throws IOException {
    startServer("REQUIRE", "file");
    assertEquals(TransferStatusCode.Done, status(clientWithCert()));
  }

  @Test
  public void testMtlsRejectsClientWithoutCert() throws IOException {
    startServer("REQUIRE", "file");
    assertEquals(TransferStatusCode.Done, status(clientWithCert()));
    assertRejected(trustingCa().build());
  }

  @Test
  public void testMtlsRejectsCertFromOtherCa() throws IOException {
    startServer("REQUIRE", "file");
    assertEquals(TransferStatusCode.Done, status(clientWithCert()));
    // badclient.pem is self-signed, not issued by ca.pem.
    assertRejected(
        trustingCa()
            .keyManager(new File(file("badclient.pem")), new File(file("badclient.key")))
            .build());
  }

  @Test
  public void testReplicationTlsNotSupportedYet() {
    SecurityConfig config =
        new SecurityConfig(
            "file",
            Optional.empty(),
            Optional.of(new TlsConfig("r.crt", "r.key", "ca.crt", ClientAuth.REQUIRE)),
            Optional.empty(),
            60,
            false);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> NrtsearchServer.createCredentialSource(config));
    assertTrue(e.getMessage().contains("replicationTls is not supported yet"));
  }

  @Test
  public void testNrtsearchClientOverTls() throws IOException {
    startServer("NONE", "file");
    try (NrtsearchClient client =
        new NrtsearchClient(
            "localhost",
            port,
            null,
            ClientTlsCredentials.create(file("ca.pem"), null, null),
            "foo.test.google.fr")) {
      assertEquals(
          TransferStatusCode.Done,
          client.getBlockingStub().status(HealthCheckRequest.getDefaultInstance()).getHealth());
    }
  }

  private int cli(String... args) {
    return new CommandLine(new NrtsearchClientCommand()).execute(args);
  }

  @Test
  public void testCliOverMtls() throws IOException {
    startServer("REQUIRE", "file");
    String port = String.valueOf(this.port);
    String authority = "foo.test.google.fr";
    String ca = file("ca.pem");
    String cert = file("client.pem");
    String key = file("client.key");
    assertEquals(
        0,
        cli(
            "-p",
            port,
            "--tlsCaFile",
            ca,
            "--tlsCertFile",
            cert,
            "--tlsKeyFile",
            key,
            "--tlsAuthority",
            authority,
            "indices"));
    // Uses indices: status calls System.exit on failure. Without a client certificate, or
    // without TLS, the server rejects the call.
    assertNotEquals(0, cli("-p", port, "--tlsCaFile", ca, "--tlsAuthority", authority, "indices"));
    assertNotEquals(0, cli("-p", port, "indices"));
  }

  @Test
  public void testCliTlsAuthorityImpliesTls() throws IOException {
    startServerWithConfig();
    String port = String.valueOf(this.port);
    assertEquals(0, cli("-p", port, "indices"));
    // A TLS handshake against this plaintext server fails, so success would mean plaintext.
    assertNotEquals(0, cli("-p", port, "--tlsAuthority", "foo.test.google.fr", "indices"));
  }

  @Test
  public void testClientCertNeedsKey() {
    assertThrows(
        IllegalArgumentException.class, () -> ClientTlsCredentials.create(null, "c.pem", null));
  }

  @Test
  public void testUnknownCredentialSource() {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> startServer("NONE", "vault"));
    assertTrue(e.getMessage().contains("Unknown credentialSource"));
  }
}
