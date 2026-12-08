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

import io.grpc.ChannelCredentials;
import io.grpc.TlsChannelCredentials;
import java.io.File;
import java.io.IOException;

/** Builds TLS credentials for connecting to an NrtSearch server from PEM files. */
public final class ClientTlsCredentials {
  private ClientTlsCredentials() {}

  /**
   * @param caFile CA bundle that issued the server certificate, or null to use the JVM's trusted
   *     CAs
   * @param certFile client certificate for mTLS, or null
   * @param keyFile client private key for mTLS, or null
   * @return TLS channel credentials
   * @throws IllegalArgumentException if only one of certFile and keyFile is set
   * @throws IOException if a file can't be read
   */
  public static ChannelCredentials create(String caFile, String certFile, String keyFile)
      throws IOException {
    if ((certFile == null) != (keyFile == null)) {
      throw new IllegalArgumentException("certFile and keyFile must be set together");
    }
    TlsChannelCredentials.Builder builder = TlsChannelCredentials.newBuilder();
    if (caFile != null) {
      builder.trustManager(new File(caFile));
    }
    if (certFile != null) {
      builder.keyManager(new File(certFile), new File(keyFile));
    }
    return builder.build();
  }
}
