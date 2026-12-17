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
package com.yelp.nrtsearch.server.auth;

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import io.grpc.Metadata;
import java.security.cert.Certificate;
import java.security.cert.CertificateParsingException;
import java.security.cert.X509Certificate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

/**
 * Finds the caller for a call. An API key, if sent, is the only credential checked: an unknown key
 * is rejected rather than falling back to the client certificate. Without a key, the client
 * certificate's subject DN and DNS or URI SANs are matched against the callers file.
 */
public final class Authenticator {
  public static final Metadata.Key<String> AUTHORIZATION =
      Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
  private static final String BEARER = "bearer ";
  private static final int SAN_DNS = 2;
  private static final int SAN_URI = 6;

  private Authenticator() {}

  /**
   * @param headers request headers
   * @param sslSession TLS session of the call, or null for plaintext
   * @param callers current callers
   * @return the caller, or empty if the credentials are missing, unknown or ambiguous
   */
  public static Optional<Caller> authenticate(
      Metadata headers, SSLSession sslSession, Callers callers) {
    String authorization = headers.get(AUTHORIZATION);
    if (authorization != null) {
      if (!authorization.regionMatches(true, 0, BEARER, 0, BEARER.length())) {
        return Optional.empty();
      }
      return callers.forApiKey(authorization.substring(BEARER.length()).trim());
    }
    X509Certificate cert = peerCertificate(sslSession);
    if (cert == null) {
      return Optional.empty();
    }
    // A certificate whose names match two different callers is rejected, not resolved by order.
    Caller match = null;
    for (String name : certificateNames(cert)) {
      Optional<Caller> caller = callers.forCertSubject(name);
      if (caller.isPresent()) {
        if (match != null && !match.equals(caller.get())) {
          return Optional.empty();
        }
        match = caller.get();
      }
    }
    return Optional.ofNullable(match);
  }

  private static X509Certificate peerCertificate(SSLSession sslSession) {
    if (sslSession == null) {
      return null;
    }
    try {
      Certificate[] chain = sslSession.getPeerCertificates();
      return chain.length > 0 && chain[0] instanceof X509Certificate x509 ? x509 : null;
    } catch (SSLPeerUnverifiedException e) {
      return null;
    }
  }

  static List<String> certificateNames(X509Certificate cert) {
    List<String> names = new ArrayList<>();
    names.add(cert.getSubjectX500Principal().getName());
    try {
      Collection<List<?>> sans = cert.getSubjectAlternativeNames();
      if (sans != null) {
        for (List<?> san : sans) {
          int type = (Integer) san.get(0);
          if ((type == SAN_DNS || type == SAN_URI) && san.get(1) instanceof String value) {
            names.add(value);
          }
        }
      }
    } catch (CertificateParsingException e) {
      // Fall back to the subject DN alone.
    }
    return names;
  }
}
