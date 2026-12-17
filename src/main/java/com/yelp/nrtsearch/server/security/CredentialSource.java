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
import io.grpc.ChannelCredentials;
import io.grpc.TlsChannelCredentials;
import java.io.Closeable;
import java.util.Optional;
import javax.net.ssl.X509ExtendedKeyManager;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * Supplies TLS credentials for the gRPC ports and the callers allowed to use the server. The
 * default reads files; plugins may add other sources. Returned values stay current as they rotate.
 */
public interface CredentialSource extends Closeable {
  enum Port {
    CLIENT,
    REPLICATION
  }

  /**
   * @param port port with TLS configured
   * @return this node's certificate and private key for the port
   * @throws IllegalArgumentException if the port has no TLS configured
   */
  X509ExtendedKeyManager keyManager(Port port);

  /**
   * @param port port with TLS configured
   * @return verifier for peer certificates, empty if the port does not verify peers
   * @throws IllegalArgumentException if the port has no TLS configured
   */
  Optional<X509ExtendedTrustManager> trustManager(Port port);

  /**
   * @return the current callers, kept current as the source changes
   * @throws IllegalStateException if auth is not configured
   */
  Callers callers();

  /**
   * @param port port with TLS configured
   * @return credentials for connecting to other nodes on the port: present this node's certificate
   *     and verify the peer with the port's trust manager
   * @throws IllegalArgumentException if the port has no trust manager, so node-to-node connections
   *     never fall back to the JVM's CAs
   */
  default ChannelCredentials channelCredentials(Port port) {
    return TlsChannelCredentials.newBuilder()
        .keyManager(keyManager(port))
        .trustManager(
            trustManager(port)
                .orElseThrow(
                    () -> new IllegalArgumentException("No trust manager for port: " + port)))
        .build();
  }

  /** Stops credential reloads. */
  @Override
  void close();
}
