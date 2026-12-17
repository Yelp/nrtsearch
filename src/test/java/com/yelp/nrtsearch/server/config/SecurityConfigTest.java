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
package com.yelp.nrtsearch.server.config;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.config.SecurityConfig.AuthConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import io.grpc.TlsServerCredentials.ClientAuth;
import java.io.ByteArrayInputStream;
import java.util.List;
import org.junit.Test;

public class SecurityConfigTest {
  private static SecurityConfig getConfig(String... lines) {
    String file = String.join("\n", lines);
    return SecurityConfig.fromConfig(
        new YamlConfigReader(new ByteArrayInputStream(file.getBytes())));
  }

  private static void assertInvalid(String message, String... lines) {
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> getConfig(lines));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  @Test
  public void testAbsentMeansOff() {
    SecurityConfig config = getConfig("nodeName: \"server_foo\"");
    assertEquals("file", config.credentialSource());
    assertTrue(config.tls().isEmpty());
    assertTrue(config.replicationTls().isEmpty());
    assertTrue(config.auth().isEmpty());
    assertEquals(60, config.reloadIntervalSeconds());
  }

  @Test
  public void testNrtsearchConfigDefault() {
    NrtsearchConfig config =
        new NrtsearchConfig(new ByteArrayInputStream("nodeName: \"server_foo\"".getBytes()));
    assertTrue(config.getSecurityConfig().tls().isEmpty());
  }

  @Test
  public void testAllSections() {
    SecurityConfig config =
        getConfig(
            "security:",
            "  credentialSource: custom",
            "  reloadIntervalSeconds: 120",
            "  tls:",
            "    certFile: c.crt",
            "    keyFile: c.key",
            "    caFile: ca.crt",
            "    clientAuth: OPTIONAL",
            "  replicationTls:",
            "    certFile: r.crt",
            "    keyFile: r.key",
            "    caFile: rca.crt",
            "  auth:",
            "    enabled: true",
            "    callersFile: callers.yaml",
            "    unauthenticatedMethods: [status]");
    assertEquals("custom", config.credentialSource());
    assertEquals(120, config.reloadIntervalSeconds());
    assertEquals(
        new TlsConfig("c.crt", "c.key", "ca.crt", ClientAuth.OPTIONAL), config.tls().get());
    assertEquals(
        new TlsConfig("r.crt", "r.key", "rca.crt", ClientAuth.REQUIRE),
        config.replicationTls().get());
    assertEquals(new AuthConfig("callers.yaml", List.of("status")), config.auth().get());
  }

  @Test
  public void testTlsDefaults() {
    SecurityConfig config =
        getConfig("security:", "  tls:", "    certFile: c.crt", "    keyFile: c.key");
    assertEquals(new TlsConfig("c.crt", "c.key", null, ClientAuth.NONE), config.tls().get());
  }

  @Test
  public void testAuthDefaults() {
    SecurityConfig config =
        getConfig(
            "security:",
            "  allowPlaintextReplication: true",
            "  auth:",
            "    enabled: true",
            "    callersFile: callers.yaml");
    assertEquals(
        List.of("status", "ready", "metrics"), config.auth().get().unauthenticatedMethods());
  }

  @Test
  public void testAuthDisabled() {
    SecurityConfig config =
        getConfig("security:", "  auth:", "    enabled: false", "    callersFile: callers.yaml");
    assertTrue(config.auth().isEmpty());
  }

  @Test
  public void testTlsMissingFiles() {
    assertInvalid("certFile is required", "security:", "  tls:", "    keyFile: c.key");
    assertInvalid("keyFile is required", "security:", "  tls:", "    certFile: c.crt");
  }

  @Test
  public void testClientAuthNeedsCa() {
    assertInvalid(
        "caFile is required",
        "security:",
        "  tls:",
        "    certFile: c.crt",
        "    keyFile: c.key",
        "    clientAuth: REQUIRE");
  }

  @Test
  public void testInvalidClientAuth() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            getConfig(
                "security:",
                "  tls:",
                "    certFile: c.crt",
                "    keyFile: c.key",
                "    clientAuth: SOMETIMES"));
  }

  @Test
  public void testReplicationTlsNeedsCa() {
    assertInvalid(
        "caFile is required",
        "security:",
        "  replicationTls:",
        "    certFile: r.crt",
        "    keyFile: r.key");
  }

  @Test
  public void testReplicationTlsRejectsClientAuth() {
    assertInvalid(
        "always mTLS",
        "security:",
        "  replicationTls:",
        "    certFile: r.crt",
        "    keyFile: r.key",
        "    caFile: rca.crt",
        "    clientAuth: NONE");
  }

  @Test
  public void testAuthNeedsReplicationTls() {
    assertInvalid(
        "auth requires replicationTls",
        "security:",
        "  auth:",
        "    enabled: true",
        "    callersFile: callers.yaml");
  }

  @Test
  public void testAuthNeedsCallersFile() {
    assertInvalid("callersFile is required", "security:", "  auth:", "    enabled: true");
  }

  @Test
  public void testInvalidReloadInterval() {
    assertInvalid("reloadIntervalSeconds", "security:", "  reloadIntervalSeconds: 59");
  }
}
