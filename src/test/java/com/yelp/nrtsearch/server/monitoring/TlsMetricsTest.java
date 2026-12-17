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
package com.yelp.nrtsearch.server.monitoring;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.security.CredentialSource;
import com.yelp.nrtsearch.server.security.CredentialSource.Port;
import io.grpc.testing.TlsTesting;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.GaugeSnapshot.GaugeDataPointSnapshot;
import java.io.InputStream;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.List;
import javax.net.ssl.X509ExtendedKeyManager;
import org.junit.Test;

public class TlsMetricsTest {

  @Test
  public void testExpiry() throws Exception {
    X509Certificate cert;
    try (InputStream in = TlsTesting.loadCert("server1.pem")) {
      cert = (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
    }
    X509ExtendedKeyManager keyManager = mock(X509ExtendedKeyManager.class);
    when(keyManager.chooseServerAlias("RSA", null, null)).thenReturn("default");
    when(keyManager.getCertificateChain("default")).thenReturn(new X509Certificate[] {cert});
    CredentialSource source = mock(CredentialSource.class);
    when(source.keyManager(Port.CLIENT)).thenReturn(keyManager);

    PrometheusRegistry registry = new PrometheusRegistry();
    TlsMetrics.register(registry, source, List.of(Port.CLIENT));

    GaugeSnapshot gauge = (GaugeSnapshot) registry.scrape().get(0);
    assertEquals(TlsMetrics.NAME, gauge.getMetadata().getPrometheusName());
    GaugeDataPointSnapshot point = gauge.getDataPoints().get(0);
    assertEquals("client", point.getLabels().get("port"));
    assertEquals(cert.getNotAfter().getTime() / 1000.0, point.getValue(), 0.001);
  }
}
