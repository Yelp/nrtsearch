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

import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.lease.LeaseContext;
import com.yelp.nrtsearch.server.lease.PrimaryLease;
import com.yelp.nrtsearch.server.lease.PrimaryLeaseCreator;
import com.yelp.nrtsearch.server.lease.StoreBackedLease;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import java.io.IOException;
import java.util.List;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import software.amazon.awssdk.services.s3.S3Client;

/** Server startup with the high availability settings. */
public class HighAvailabilityStartupTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  static class FakeLeasePlugin extends Plugin implements PrimaryLeasePlugin {
    @Override
    public String getLeaseStoreName() {
      return "FAKE";
    }

    @Override
    public PrimaryLease createPrimaryLease(LeaseContext context) {
      return mock(PrimaryLease.class);
    }
  }

  @After
  public void cleanup() {
    TestServer.cleanupServers();
  }

  @AfterClass
  public static void cleanupClass() {
    TestServer.cleanupAll();
  }

  @Test
  public void testHaDisabledWithPluginStoreStartsNormally() throws IOException {
    TestServer.builder(folder)
        .withAdditionalConfig(String.join("\n", "highAvailability:", "  leaseStore: FAKE"))
        .withPlugins(List.of(new FakeLeasePlugin()))
        .build();
  }

  @Test
  public void testHaEnabledUsesBuiltInS3Store() throws IOException {
    TestServer.builder(folder)
        .withAdditionalConfig(
            String.join("\n", "hostName: host-a", "highAvailability:", "  enabled: true"))
        .build();
    assertTrue(PrimaryLeaseCreator.getInstance().createLease() instanceof StoreBackedLease);
    // Nothing runs the election yet, so no lease is written
    try (S3Client s3 = AmazonS3Provider.createTestS3Client(TestServer.S3_ENDPOINT)) {
      assertTrue(
          s3.listObjectsV2(
                  r -> r.bucket(TestServer.TEST_BUCKET).prefix(TestServer.SERVICE_NAME + "/_ha/"))
              .contents()
              .isEmpty());
    }
  }
}
