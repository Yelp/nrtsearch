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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.lease.PrimaryLease;
import com.yelp.nrtsearch.server.lease.PrimaryLeaseCreator;
import com.yelp.nrtsearch.server.lease.PrimaryLeaseFactory;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Server startup with the high availability settings. */
public class HighAvailabilityStartupTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  static class FakeLeasePlugin extends Plugin implements PrimaryLeasePlugin {
    @Override
    public Map<String, PrimaryLeaseFactory> getPrimaryLeaseFactories() {
      return Map.of("FAKE", context -> mock(PrimaryLease.class));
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
    assertEquals(Set.of("FAKE"), PrimaryLeaseCreator.getInstance().getLeaseStoreNames());
  }

  @Test
  public void testHaEnabledFailsStartup() {
    // Even with a valid plugin store, HA can't be turned on in this build yet
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () ->
                TestServer.builder(folder)
                    .withAdditionalConfig(
                        String.join(
                            "\n", "highAvailability:", "  enabled: true", "  leaseStore: FAKE"))
                    .withPlugins(List.of(new FakeLeasePlugin()))
                    .build());
    assertEquals("High availability is not available in this build yet", e.getMessage());
  }
}
