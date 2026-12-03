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

import io.grpc.TlsServerCredentials.ClientAuth;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Settings under {@code security}: TLS on the client and replication ports, and caller
 * authentication. Every section is optional; an absent section keeps today's plaintext, allow-all
 * behavior. Only file paths are read here, the files themselves are loaded by the credential
 * source.
 *
 * @param credentialSource name of the source that supplies certificates and callers
 * @param tls client port TLS, empty for plaintext
 * @param replicationTls replication port mTLS, empty for plaintext
 * @param auth caller authentication and authorization, empty to allow all calls
 * @param reloadIntervalSeconds how often credential files are re-read, at least 60 (grpc's minimum)
 * @param allowPlaintextReplication allow auth with a plaintext replication port, e.g. when a
 *     service mesh secures it. Otherwise auth requires replicationTls, since the replication port
 *     has no auth and would let peers bypass it.
 */
public record SecurityConfig(
    String credentialSource,
    Optional<TlsConfig> tls,
    Optional<TlsConfig> replicationTls,
    Optional<AuthConfig> auth,
    int reloadIntervalSeconds,
    boolean allowPlaintextReplication) {
  static final String PREFIX = "security.";
  static final String DEFAULT_CREDENTIAL_SOURCE = "file";
  static final int DEFAULT_RELOAD_INTERVAL_SECONDS = 60;
  static final List<String> DEFAULT_UNAUTHENTICATED_METHODS = List.of("status", "ready", "metrics");

  /**
   * TLS files for one port.
   *
   * @param certFile PEM certificate chain
   * @param keyFile PEM private key
   * @param caFile PEM CA bundle used to verify peers, null if peers are not verified
   * @param clientAuth whether peers must present a certificate
   */
  public record TlsConfig(String certFile, String keyFile, String caFile, ClientAuth clientAuth) {
    public TlsConfig {
      requireValue(certFile, "certFile");
      requireValue(keyFile, "keyFile");
      Objects.requireNonNull(clientAuth);
      if (clientAuth != ClientAuth.NONE && caFile == null) {
        throw new IllegalArgumentException("caFile is required when clientAuth is " + clientAuth);
      }
    }
  }

  /**
   * Caller authentication settings.
   *
   * @param callersFile file listing callers and their grants
   * @param unauthenticatedMethods LuceneServer methods allowed without credentials
   */
  public record AuthConfig(String callersFile, List<String> unauthenticatedMethods) {
    public AuthConfig {
      requireValue(callersFile, "callersFile");
      unauthenticatedMethods = List.copyOf(unauthenticatedMethods);
    }
  }

  public SecurityConfig {
    requireValue(credentialSource, "credentialSource");
    Objects.requireNonNull(tls);
    Objects.requireNonNull(replicationTls);
    Objects.requireNonNull(auth);
    // grpc silently raises shorter credential reload periods to one minute.
    if (reloadIntervalSeconds < 60) {
      throw new IllegalArgumentException(
          "reloadIntervalSeconds must be at least 60, got: " + reloadIntervalSeconds);
    }
    if (auth.isPresent() && replicationTls.isEmpty() && !allowPlaintextReplication) {
      throw new IllegalArgumentException(
          "auth requires replicationTls, or set allowPlaintextReplication: true");
    }
  }

  /**
   * Read from the {@code security} section of the server config.
   *
   * @param configReader config reader
   * @return parsed config, with every section empty if {@code security} is absent
   * @throws IllegalArgumentException if a present section is incomplete or invalid
   */
  public static SecurityConfig fromConfig(YamlConfigReader configReader) {
    return new SecurityConfig(
        configReader.getString(PREFIX + "credentialSource", DEFAULT_CREDENTIAL_SOURCE),
        readTls(configReader, PREFIX + "tls", false),
        readTls(configReader, PREFIX + "replicationTls", true),
        readAuth(configReader),
        configReader.getInteger(PREFIX + "reloadIntervalSeconds", DEFAULT_RELOAD_INTERVAL_SECONDS),
        configReader.getBoolean(PREFIX + "allowPlaintextReplication", false));
  }

  private static Optional<TlsConfig> readTls(
      YamlConfigReader configReader, String section, boolean replication) {
    if (configReader.getKeysOrEmpty(section).isEmpty()) {
      return Optional.empty();
    }
    String prefix = section + ".";
    String certFile = configReader.getString(prefix + "certFile", null);
    String keyFile = configReader.getString(prefix + "keyFile", null);
    String caFile = configReader.getString(prefix + "caFile", null);
    // Nodes always verify each other on the replication port.
    if (replication) {
      if (configReader.getString(prefix + "clientAuth", null) != null) {
        throw new IllegalArgumentException("replicationTls is always mTLS, remove clientAuth");
      }
      return Optional.of(new TlsConfig(certFile, keyFile, caFile, ClientAuth.REQUIRE));
    }
    ClientAuth clientAuth =
        ClientAuth.valueOf(configReader.getString(prefix + "clientAuth", ClientAuth.NONE.name()));
    return Optional.of(new TlsConfig(certFile, keyFile, caFile, clientAuth));
  }

  private static Optional<AuthConfig> readAuth(YamlConfigReader configReader) {
    String prefix = PREFIX + "auth.";
    if (!configReader.getBoolean(prefix + "enabled", false)) {
      return Optional.empty();
    }
    return Optional.of(
        new AuthConfig(
            configReader.getString(prefix + "callersFile", null),
            configReader.getStringList(
                prefix + "unauthenticatedMethods", DEFAULT_UNAUTHENTICATED_METHODS)));
  }

  private static void requireValue(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " is required");
    }
  }
}
