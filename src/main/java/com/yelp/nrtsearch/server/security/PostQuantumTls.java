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

/**
 * Prefers hybrid post-quantum key exchange (X25519MLKEM768) for TLS, so recorded traffic can't be
 * decrypted later by a quantum computer. grpc's bundled BoringSSL supports it, but Netty only
 * offers classical groups unless {@code jdk.tls.namedGroups} lists it.
 *
 * <p>Netty reads the property once, when its TLS classes load, so {@link #preferByDefault()} must
 * run at the start of {@code main}, before any TLS channel or server is built.
 */
public final class PostQuantumTls {
  static final String NAMED_GROUPS_PROPERTY = "jdk.tls.namedGroups";

  /**
   * Hybrid ML-KEM first, then classical groups for peers without it. Groups a TLS provider doesn't
   * support are skipped, so the JDK's own TLS falls back to x25519.
   */
  public static final String DEFAULT_NAMED_GROUPS = "X25519MLKEM768,x25519,secp256r1,secp384r1";

  private PostQuantumTls() {}

  /** Sets {@code jdk.tls.namedGroups} to {@link #DEFAULT_NAMED_GROUPS} unless it is already set. */
  public static void preferByDefault() {
    if (System.getProperty(NAMED_GROUPS_PROPERTY) == null) {
      System.setProperty(NAMED_GROUPS_PROPERTY, DEFAULT_NAMED_GROUPS);
    }
  }
}
