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

import com.yelp.nrtsearch.server.auth.Callers;
import com.yelp.nrtsearch.server.config.SecurityConfig;
import com.yelp.nrtsearch.server.config.SecurityConfig.TlsConfig;
import io.grpc.util.AdvancedTlsX509KeyManager;
import io.grpc.util.AdvancedTlsX509TrustManager;
import io.grpc.util.AdvancedTlsX509TrustManager.Verification;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the PEM files and callers file named in {@link SecurityConfig} and re-reads them every
 * {@code reloadIntervalSeconds}. Files that can't be loaded at startup fail construction; a bad
 * file at reload keeps the last good credentials.
 */
public class FileCredentialSource implements CredentialSource {
  private static final Logger logger = LoggerFactory.getLogger(FileCredentialSource.class);
  private static final List<String> UNSUPPORTED_KEY_HEADERS =
      List.of(
          "-----BEGIN RSA PRIVATE KEY-----",
          "-----BEGIN EC PRIVATE KEY-----",
          "-----BEGIN ENCRYPTED PRIVATE KEY-----");
  private final ScheduledExecutorService reloader;
  private final Map<Port, X509ExtendedKeyManager> keyManagers = new EnumMap<>(Port.class);
  private final Map<Port, Optional<X509ExtendedTrustManager>> trustManagers =
      new EnumMap<>(Port.class);
  private final List<Runnable> stopReloads = new ArrayList<>();
  private Path callersFile;
  private FileTime callersModified;
  private volatile Callers callers;

  /**
   * @param config security config; ports without TLS are skipped
   * @throws IOException if a file can't be read
   * @throws GeneralSecurityException if a file isn't a valid certificate or key
   * @throws IllegalArgumentException if a private key or the callers file is world-readable or the
   *     callers file is invalid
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
      if (config.auth().isPresent()) {
        callersFile = Path.of(config.auth().get().callersFile());
        readCallers();
        int interval = config.reloadIntervalSeconds();
        ScheduledFuture<?> reload =
            reloader.scheduleWithFixedDelay(
                this::reloadCallers, interval, interval, TimeUnit.SECONDS);
        stopReloads.add(() -> reload.cancel(false));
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
    checkKeyFormat(keyFile.toPath());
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

  private void readCallers() throws IOException {
    checkNotWorldReadable(callersFile);
    FileTime modified = Files.getLastModifiedTime(callersFile);
    callers = Callers.parse(Files.readString(callersFile));
    callersModified = modified;
  }

  /** A bad file is logged on every attempt until fixed, and the last good callers stay in use. */
  private void reloadCallers() {
    try {
      if (!Files.getLastModifiedTime(callersFile).equals(callersModified)) {
        readCallers();
        logger.info("Reloaded callers file {}", callersFile);
      }
    } catch (IOException | RuntimeException e) {
      logger.warn("Keeping previous callers, failed to reload {}: {}", callersFile, e.getMessage());
    }
  }

  /**
   * grpc reads only unencrypted PKCS#8 keys ({@code BEGIN PRIVATE KEY}) and otherwise fails with an
   * unhelpful error. cert-manager and Vault write PKCS#1 or SEC1 by default, so name the fix.
   */
  static void checkKeyFormat(Path keyFile) throws IOException {
    String pem = Files.readString(keyFile);
    String found = null;
    for (String header : UNSUPPORTED_KEY_HEADERS) {
      if (pem.contains(header)) {
        found = header;
      }
    }
    if (found == null) {
      return;
    }
    String hint =
        found.contains("ENCRYPTED")
            ? "decrypt it with: openssl pkcs8 -topk8 -nocrypt -in KEY -out KEY.pkcs8"
            : "convert it with: openssl pkcs8 -topk8 -nocrypt -in KEY -out KEY.pkcs8, or for"
                + " cert-manager set spec.privateKey.encoding: PKCS8";
    throw new IllegalArgumentException(
        String.format(
            "Private key %s starts with '%s', but only unencrypted PKCS#8 keys ('BEGIN PRIVATE KEY')"
                + " are supported; %s",
            keyFile, found, hint));
  }

  /**
   * Refuses keys any local user can read. Group-read is allowed since sharing keys via a group is
   * common, e.g. Debian's ssl-cert group or Kubernetes fsGroup.
   */
  static void checkNotWorldReadable(Path keyFile) throws IOException {
    try {
      if (Files.getPosixFilePermissions(keyFile).contains(PosixFilePermission.OTHERS_READ)) {
        throw new IllegalArgumentException(
            "File is world-readable, remove read access for others: " + keyFile);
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
  public Callers callers() {
    if (callers == null) {
      throw new IllegalStateException("No auth configured");
    }
    return callers;
  }

  @Override
  public void close() {
    stopReloads.forEach(Runnable::run);
    reloader.shutdownNow();
  }
}
