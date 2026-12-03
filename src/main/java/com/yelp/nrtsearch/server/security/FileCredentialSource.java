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

import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import io.grpc.util.AdvancedTlsX509KeyManager;
import io.grpc.util.AdvancedTlsX509TrustManager;
import io.grpc.util.AdvancedTlsX509TrustManager.Verification;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * Reads PEM files named in {@link SecurityConfig} and re-reads them every {@code
 * reloadIntervalSeconds}. Files that can't be loaded at startup fail construction; a bad file at
 * reload keeps the last good credentials.
 */
public class FileCredentialSource implements CredentialSource {
  private final ScheduledExecutorService reloader;
  private final Map<Port, X509ExtendedKeyManager> keyManagers = new EnumMap<>(Port.class);
  private final Map<Port, Optional<X509ExtendedTrustManager>> trustManagers =
      new EnumMap<>(Port.class);
  private final List<Runnable> stopReloads = new ArrayList<>();

  /**
   * @param config security config; ports without TLS are skipped
   * @throws IOException if a file can't be read
   * @throws GeneralSecurityException if a file isn't a valid certificate or key
   * @throws IllegalArgumentException if a private key is world-readable
   */
  public FileCredentialSource(SecurityConfig config) throws IOException, GeneralSecurityException {
    this(
        config,
        Executors.newSingleThreadScheduledExecutor(
            r -> {
              Thread t = new Thread(r, "credential-reload");
              t.setDaemon(true);
              return t;
            }));
  }

  FileCredentialSource(SecurityConfig config, ScheduledExecutorService reloader)
      throws IOException, GeneralSecurityException {
    this.reloader = reloader;
    try {
      if (config.tls().isPresent()) {
        load(Port.CLIENT, config.tls().get(), config.reloadIntervalSeconds());
      }
      if (config.replicationTls().isPresent()) {
        load(Port.REPLICATION, config.replicationTls().get(), config.reloadIntervalSeconds());
      }
    } catch (IOException | GeneralSecurityException | RuntimeException e) {
      close();
      throw e;
    }
  }

  private void load(Port port, TlsConfig tls, int intervalSeconds)
      throws IOException, GeneralSecurityException {
    File keyFile = new File(tls.keyFile());
    checkNotWorldReadable(keyFile.toPath());
    AdvancedTlsX509KeyManager keyManager = new AdvancedTlsX509KeyManager();
    AdvancedTlsX509KeyManager.Closeable keyReload =
        keyManager.updateIdentityCredentials(
            new File(tls.certFile()), keyFile, intervalSeconds, TimeUnit.SECONDS, reloader);
    stopReloads.add(keyReload::close);
    keyManagers.put(port, keyManager);

    if (tls.caFile() == null) {
      trustManagers.put(port, Optional.empty());
      return;
    }
    // Peers are trusted by CA alone. Replication discovery may return IPs, so no hostname check.
    AdvancedTlsX509TrustManager trustManager =
        AdvancedTlsX509TrustManager.newBuilder()
            .setVerification(Verification.CERTIFICATE_ONLY_VERIFICATION)
            .build();
    AdvancedTlsX509TrustManager.Closeable trustReload =
        trustManager.updateTrustCredentials(
            new File(tls.caFile()), intervalSeconds, TimeUnit.SECONDS, reloader);
    stopReloads.add(trustReload::close);
    trustManagers.put(port, Optional.of(trustManager));
  }

  /**
   * Refuses keys any local user can read. Group-read is allowed since sharing keys via a group is
   * common, e.g. Debian's ssl-cert group or Kubernetes fsGroup.
   */
  static void checkNotWorldReadable(Path keyFile) throws IOException {
    try {
      if (Files.getPosixFilePermissions(keyFile).contains(PosixFilePermission.OTHERS_READ)) {
        throw new IllegalArgumentException(
            "Private key is world-readable, remove read access for others: " + keyFile);
      }
    } catch (UnsupportedOperationException e) {
      // Not a POSIX file system, nothing to check.
    }
  }

  @Override
  public X509ExtendedKeyManager keyManager(Port port) {
    requireConfigured(port);
    return keyManagers.get(port);
  }

  @Override
  public Optional<X509ExtendedTrustManager> trustManager(Port port) {
    requireConfigured(port);
    return trustManagers.get(port);
  }

  private void requireConfigured(Port port) {
    if (!keyManagers.containsKey(port)) {
      throw new IllegalArgumentException("No TLS configured for port: " + port);
    }
  }

  @Override
  public void close() {
    stopReloads.forEach(Runnable::run);
    reloader.shutdownNow();
  }
}
