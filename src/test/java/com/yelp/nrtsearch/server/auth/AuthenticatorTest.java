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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.auth.Callers.Caller;
import io.grpc.Metadata;
import io.grpc.testing.TlsTesting;
import java.io.InputStream;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Optional;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;
import org.junit.Test;

public class AuthenticatorTest {
  // client.pem's subject, written with different spacing and case than the certificate.
  private static final Callers CALLERS =
      Callers.parse(
          String.join(
              "\n",
              "callers:",
              "  - name: app",
              "    apiKeySha256: \"" + Callers.sha256Hex("key-1") + "\"",
              "  - name: client",
              "    certSubject: \"cn=testclient,  O=Internet Widgits Pty Ltd, ST=Some-State, C=AU\"",
              "  - name: san",
              "    certSubject: waterzooi.test.google.be"));

  private static X509Certificate cert(String name) throws Exception {
    try (InputStream in = TlsTesting.loadCert(name)) {
      return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
    }
  }

  private static SSLSession session(String certName) throws Exception {
    SSLSession session = mock(SSLSession.class);
    when(session.getPeerCertificates()).thenReturn(new Certificate[] {cert(certName)});
    return session;
  }

  private static Metadata headers(String authorization) {
    Metadata headers = new Metadata();
    if (authorization != null) {
      headers.put(Authenticator.AUTHORIZATION, authorization);
    }
    return headers;
  }

  private static String name(Optional<Caller> caller) {
    return caller.map(Caller::name).orElse("<none>");
  }

  @Test
  public void testApiKey() {
    assertEquals("app", name(Authenticator.authenticate(headers("Bearer key-1"), null, CALLERS)));
    assertEquals("app", name(Authenticator.authenticate(headers("bearer key-1"), null, CALLERS)));
  }

  @Test
  public void testUnknownKeyDoesNotFallBackToCertificate() throws Exception {
    assertTrue(
        Authenticator.authenticate(headers("Bearer wrong"), session("client.pem"), CALLERS)
            .isEmpty());
  }

  @Test
  public void testNonBearerSchemeRejected() throws Exception {
    assertTrue(
        Authenticator.authenticate(headers("Basic key-1"), session("client.pem"), CALLERS)
            .isEmpty());
  }

  @Test
  public void testNoCredentials() {
    assertTrue(Authenticator.authenticate(headers(null), null, CALLERS).isEmpty());
  }

  @Test
  public void testCertificateSubjectDnNormalized() throws Exception {
    assertEquals(
        "client", name(Authenticator.authenticate(headers(null), session("client.pem"), CALLERS)));
  }

  @Test
  public void testCertificateSan() throws Exception {
    assertEquals(
        "san", name(Authenticator.authenticate(headers(null), session("server1.pem"), CALLERS)));
  }

  @Test
  public void testUnknownCertificate() throws Exception {
    assertTrue(
        Authenticator.authenticate(headers(null), session("badclient.pem"), CALLERS).isEmpty());
  }

  @Test
  public void testNoPeerCertificate() throws Exception {
    SSLSession session = mock(SSLSession.class);
    when(session.getPeerCertificates()).thenThrow(new SSLPeerUnverifiedException("none"));
    assertTrue(Authenticator.authenticate(headers(null), session, CALLERS).isEmpty());
  }

  @Test
  public void testAmbiguousCertificateRejected() throws Exception {
    X509Certificate server1 = cert("server1.pem");
    Callers callers =
        Callers.parse(
            String.join(
                "\n",
                "callers:",
                "  - name: by-dn",
                // Single quotes: the DN contains a backslash-escaped comma.
                "    certSubject: '" + server1.getSubjectX500Principal().getName() + "'",
                "  - name: by-san",
                "    certSubject: waterzooi.test.google.be"));
    assertTrue(
        Authenticator.authenticate(headers(null), session("server1.pem"), callers).isEmpty());
  }
}
