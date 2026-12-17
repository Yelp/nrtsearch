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

import com.yelp.nrtsearch.server.security.CredentialSource;
import com.yelp.nrtsearch.server.security.CredentialSource.Port;
import io.prometheus.metrics.core.metrics.GaugeWithCallback;
import io.prometheus.metrics.model.registry.PrometheusRegistry;
import java.security.cert.X509Certificate;
import java.util.List;
import java.util.Locale;
import javax.net.ssl.X509ExtendedKeyManager;

/**
 * Exposes when each port's current certificate expires. A failed reload keeps the old certificate,
 * so alert on this, e.g. {@code tls_certificate_expiry_timestamp_seconds - time() < 7 * 86400}.
 */
public class TlsMetrics {
  static final String NAME = "tls_certificate_expiry_timestamp_seconds";

  private TlsMetrics() {}

  /**
   * @param registry registry to add the gauge to
   * @param source source of the certificates
   * @param ports ports with TLS configured
   */
  public static void register(
      PrometheusRegistry registry, CredentialSource source, List<Port> ports) {
    GaugeWithCallback.builder()
        .name(NAME)
        .help("Expiry time of the port's current TLS certificate, in Unix seconds.")
        .labelNames("port")
        .callback(
            callback -> {
              for (Port port : ports) {
                X509Certificate cert = currentCertificate(source.keyManager(port));
                if (cert != null) {
                  callback.call(
                      cert.getNotAfter().getTime() / 1000.0, port.name().toLowerCase(Locale.ROOT));
                }
              }
            })
        .register(registry);
  }

  private static X509Certificate currentCertificate(X509ExtendedKeyManager keyManager) {
    for (String keyType : List.of("RSA", "EC")) {
      String alias = keyManager.chooseServerAlias(keyType, null, null);
      X509Certificate[] chain = alias == null ? null : keyManager.getCertificateChain(alias);
      if (chain != null && chain.length > 0) {
        return chain[0];
      }
    }
    return null;
  }
}
