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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.auth.Callers;
import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.AuthConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import com.yelp.nrtsearch.server.security.CredentialSource.Port;
import io.grpc.TlsServerCredentials.ClientAuth;
import io.grpc.testing.TlsTesting;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.X509ExtendedKeyManager;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;

public class FileCredentialSourceTest {
  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private Path copy(String testCert, String name) throws IOException {
    Path path = folder.getRoot().toPath().resolve(name);
    try (InputStream in = TlsTesting.loadCert(testCert)) {
      Files.copy(in, path, StandardCopyOption.REPLACE_EXISTING);
    }
    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
    return path;
  }

  private SecurityConfig config(TlsConfig tls, TlsConfig replicationTls) {
    return new SecurityConfig(
        "file",
        Optional.ofNullable(tls),
        Optional.ofNullable(replicationTls),
        Optional.empty(),
        60,
        false);
  }

  private TlsConfig serverTls(String caFile, ClientAuth clientAuth) throws IOException {
    return new TlsConfig(
        copy("server1.pem", "tls.crt").toString(),
        copy("server1.key", "tls.key").toString(),
        caFile,
        clientAuth);
  }

  private static String subject(X509ExtendedKeyManager keyManager) {
    String alias = keyManager.chooseServerAlias("RSA", null, null);
    return keyManager.getCertificateChain(alias)[0].getSubjectX500Principal().getName();
  }

  @Test
  public void testClientPortWithoutCa() throws Exception {
    try (FileCredentialSource source =
        new FileCredentialSource(config(serverTls(null, ClientAuth.NONE), null))) {
      assertTrue(subject(source.keyManager(Port.CLIENT)).contains("CN=*.test.google.com"));
      assertTrue(source.trustManager(Port.CLIENT).isEmpty());
      assertThrows(IllegalArgumentException.class, () -> source.keyManager(Port.REPLICATION));
    }
  }

  @Test
  public void testTrustManagerLoaded() throws Exception {
    String ca = copy("ca.pem", "ca.crt").toString();
    try (FileCredentialSource source =
        new FileCredentialSource(config(null, serverTls(ca, ClientAuth.REQUIRE)))) {
      assertEquals(1, source.trustManager(Port.REPLICATION).get().getAcceptedIssuers().length);
    }
  }

  @Test
  public void testRotation() throws Exception {
    // grpc reloads at most once a minute, so run its scheduled reload task directly.
    ScheduledExecutorService reloader = mock(ScheduledExecutorService.class);
    ArgumentCaptor<Runnable> reload = ArgumentCaptor.forClass(Runnable.class);
    doReturn(mock(ScheduledFuture.class))
        .when(reloader)
        .scheduleWithFixedDelay(reload.capture(), eq(60L), eq(60L), eq(TimeUnit.SECONDS));

    try (FileCredentialSource source =
        new FileCredentialSource(config(serverTls(null, ClientAuth.NONE), null), reloader)) {
      X509ExtendedKeyManager keyManager = source.keyManager(Port.CLIENT);
      assertTrue(subject(keyManager).contains("Chicago"));

      Path cert = copy("server0.pem", "tls.crt");
      Path key = copy("server0.key", "tls.key");
      long later = System.currentTimeMillis() + 10_000;
      assertTrue(cert.toFile().setLastModified(later) && key.toFile().setLastModified(later));
      reload.getValue().run();

      assertFalse(subject(keyManager).contains("Chicago"));
    }
  }

  @Test
  public void testWorldReadableKeyRejected() throws Exception {
    TlsConfig tls = serverTls(null, ClientAuth.NONE);
    Files.setPosixFilePermissions(
        Path.of(tls.keyFile()), PosixFilePermissions.fromString("rw-r--r--"));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new FileCredentialSource(config(tls, null)));
    assertTrue(e.getMessage().contains("world-readable"));
  }

  @Test
  public void testGroupReadableKeyAllowed() throws Exception {
    TlsConfig tls = serverTls(null, ClientAuth.NONE);
    Files.setPosixFilePermissions(
        Path.of(tls.keyFile()), PosixFilePermissions.fromString("r--r-----"));
    new FileCredentialSource(config(tls, null)).close();
  }

  @Test
  public void testInvalidCertFailsStartup() throws Exception {
    TlsConfig tls = serverTls(null, ClientAuth.NONE);
    Files.writeString(Path.of(tls.certFile()), "not a cert");
    assertThrows(GeneralSecurityException.class, () -> new FileCredentialSource(config(tls, null)));
  }

  @Test
  public void testMissingKeyFailsStartup() throws Exception {
    TlsConfig tls =
        new TlsConfig(
            copy("server1.pem", "tls.crt").toString(), "/no/such/key", null, ClientAuth.NONE);
    assertThrows(Exception.class, () -> new FileCredentialSource(config(tls, null)));
  }

  private static String callerYaml(String name, String apiKey) {
    return String.join(
        "\n",
        "callers:",
        "  - name: " + name,
        "    apiKeySha256: \"" + Callers.sha256Hex(apiKey) + "\"");
  }

  private Path callersFile(String contents) throws IOException {
    Path path = folder.getRoot().toPath().resolve("callers.yaml");
    Files.writeString(path, contents);
    Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
    return path;
  }

  private static SecurityConfig authConfig(Path callersFile) {
    // allowPlaintextReplication: auth alone otherwise requires replicationTls.
    return new SecurityConfig(
        "file",
        Optional.empty(),
        Optional.empty(),
        Optional.of(new AuthConfig(callersFile.toString(), List.of("status"))),
        60,
        true);
  }

  /** Mock reloader whose scheduled task the test runs directly. */
  private static ScheduledExecutorService capturingReloader(ArgumentCaptor<Runnable> task) {
    ScheduledExecutorService reloader = mock(ScheduledExecutorService.class);
    doReturn(mock(ScheduledFuture.class))
        .when(reloader)
        .scheduleWithFixedDelay(task.capture(), eq(60L), eq(60L), eq(TimeUnit.SECONDS));
    return reloader;
  }

  private static void touchLater(Path path) {
    assertTrue(path.toFile().setLastModified(System.currentTimeMillis() + 10_000));
  }

  @Test
  public void testCallersLoaded() throws Exception {
    try (FileCredentialSource source =
        new FileCredentialSource(authConfig(callersFile(callerYaml("app", "key-1"))))) {
      assertEquals("app", source.callers().forApiKey("key-1").get().name());
    }
  }

  @Test
  public void testCallersReload() throws Exception {
    ArgumentCaptor<Runnable> reload = ArgumentCaptor.forClass(Runnable.class);
    Path file = callersFile(callerYaml("app", "key-1"));
    try (FileCredentialSource source =
        new FileCredentialSource(authConfig(file), capturingReloader(reload))) {
      callersFile(callerYaml("app", "key-2"));
      touchLater(file);
      reload.getValue().run();
      assertTrue(source.callers().forApiKey("key-1").isEmpty());
      assertEquals("app", source.callers().forApiKey("key-2").get().name());
    }
  }

  @Test
  public void testBadReloadKeepsLastGoodCallers() throws Exception {
    ArgumentCaptor<Runnable> reload = ArgumentCaptor.forClass(Runnable.class);
    Path file = callersFile(callerYaml("app", "key-1"));
    try (FileCredentialSource source =
        new FileCredentialSource(authConfig(file), capturingReloader(reload))) {
      callersFile("callers: [{name: app, unknownKey: x}]");
      touchLater(file);
      reload.getValue().run();
      assertEquals("app", source.callers().forApiKey("key-1").get().name());
    }
  }

  @Test
  public void testInvalidCallersFailsStartup() throws Exception {
    Path file = callersFile("callers: [{name: app}]");
    assertThrows(IllegalArgumentException.class, () -> new FileCredentialSource(authConfig(file)));
  }

  @Test
  public void testWorldReadableCallersRejected() throws Exception {
    Path file = callersFile(callerYaml("app", "key-1"));
    Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-r--r--"));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new FileCredentialSource(authConfig(file)));
    assertTrue(e.getMessage().contains("world-readable"));
  }

  @Test
  public void testCallersWithoutAuth() throws Exception {
    try (FileCredentialSource source =
        new FileCredentialSource(config(serverTls(null, ClientAuth.NONE), null))) {
      assertThrows(IllegalStateException.class, source::callers);
    }
  }

  private void assertKeyFormatRejected(String header, String expectedHint) throws Exception {
    TlsConfig tls = serverTls(null, ClientAuth.NONE);
    Files.writeString(Path.of(tls.keyFile()), "-----BEGIN " + header + "-----\nAAAA\n");
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> new FileCredentialSource(config(tls, null)));
    assertTrue(e.getMessage(), e.getMessage().contains(tls.keyFile()));
    assertTrue(e.getMessage(), e.getMessage().contains(expectedHint));
  }

  @Test
  public void testPkcs1RsaKeyRejectedWithHint() throws Exception {
    assertKeyFormatRejected("RSA PRIVATE KEY", "openssl pkcs8 -topk8 -nocrypt");
    assertKeyFormatRejected("RSA PRIVATE KEY", "privateKey.encoding: PKCS8");
  }

  @Test
  public void testSec1EcKeyRejectedWithHint() throws Exception {
    assertKeyFormatRejected("EC PRIVATE KEY", "openssl pkcs8 -topk8 -nocrypt");
  }

  @Test
  public void testEncryptedKeyRejectedWithHint() throws Exception {
    assertKeyFormatRejected("ENCRYPTED PRIVATE KEY", "decrypt it");
  }
}
