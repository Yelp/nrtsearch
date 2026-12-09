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
package com.yelp.nrtsearch.server.lease;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import org.junit.Before;
import org.junit.Test;

public class PrimaryLeaseCreatorTest {

  /** Registers a fake lease store under the given name and records the context it was given. */
  static class FakeLeasePlugin extends Plugin implements PrimaryLeasePlugin {
    final String name;
    final PrimaryLease lease = mock(PrimaryLease.class);
    PrimaryLeaseFactory.LeaseContext lastContext;

    FakeLeasePlugin(String name) {
      this.name = name;
    }

    @Override
    public Map<String, PrimaryLeaseFactory> getPrimaryLeaseFactories() {
      return Map.of(
          name,
          context -> {
            lastContext = context;
            return lease;
          });
    }
  }

  @Before
  public void setup() {
    PrimaryLeaseCreator.initialize(getConfig("nodeName: \"server_foo\""), List.of());
  }

  private static NrtsearchConfig getConfig(String... lines) {
    return new NrtsearchConfig(new ByteArrayInputStream(String.join("\n", lines).getBytes()));
  }

  private static NrtsearchConfig haConfig(String nodeName, String hostName, String store) {
    return getConfig(
        "nodeName: " + nodeName,
        "hostName: " + hostName,
        "port: 1111",
        "replicationPort: 2222",
        "highAvailability:",
        "  enabled: true",
        "  leaseStore: " + store);
  }

  private static void assertInvalid(String message, NrtsearchConfig config) {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> PrimaryLeaseCreator.initialize(config, List.of(new FakeLeasePlugin("FAKE"))));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  @Test
  public void testPluginStoreSelectedByName() throws IOException {
    FakeLeasePlugin fake = new FakeLeasePlugin("FAKE");
    FakeLeasePlugin other = new FakeLeasePlugin("OTHER");
    NrtsearchConfig config = haConfig("node-a", "host-a", "FAKE");
    // A plugin that isn't a lease plugin adds no store
    PrimaryLeaseCreator.initialize(config, List.of(other, fake, new Plugin() {}));
    assertEquals(Set.of("FAKE", "OTHER"), PrimaryLeaseCreator.getInstance().getLeaseStoreNames());

    RemoteBackend backend = mock(RemoteBackend.class);
    LongSupplier clock = () -> 42L;
    assertSame(fake.lease, PrimaryLeaseCreator.getInstance().createLease(backend, clock));
    assertNull(other.lastContext);

    PrimaryLeaseFactory.LeaseContext context = fake.lastContext;
    assertSame(config, context.configuration());
    assertSame(config.getHighAvailabilityConfig(), context.haConfig());
    assertSame(backend, context.remoteBackend());
    assertEquals(new LeaseHolder("node-a", "host-a", 1111, 2222), context.self());
    assertSame(clock, context.nanoTime());
  }

  @Test
  public void testChecksSkippedWithHaDisabled() {
    // Unknown store, default nodeName and default hostName are all fine with HA off
    PrimaryLeaseCreator.initialize(
        getConfig("highAvailability:", "  leaseStore: MISSING"), List.of());
    assertTrue(PrimaryLeaseCreator.getInstance().getLeaseStoreNames().isEmpty());
  }

  @Test
  public void testCreateLeaseWithHaDisabledThrows() {
    PrimaryLeaseCreator.initialize(
        getConfig("nodeName: n1", "highAvailability:", "  leaseStore: FAKE"),
        List.of(new FakeLeasePlugin("FAKE")));
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> PrimaryLeaseCreator.getInstance().createLease(mock(RemoteBackend.class)));
    assertEquals("High availability is not enabled", e.getMessage());
  }

  @Test
  public void testUnknownStoreThrows() {
    assertInvalid("Unknown primary lease store: MISSING", haConfig("node-a", "host-a", "MISSING"));
  }

  @Test
  public void testInvalidNodeNameThrows() {
    assertInvalid("nodeName", haConfig(NrtsearchConfig.DEFAULT_NODE_NAME, "host-a", "FAKE"));
    assertInvalid("nodeName", haConfig("\"\"", "host-a", "FAKE"));
    assertInvalid("nodeName", haConfig("\"  \"", "host-a", "FAKE"));
    // An unset ${VAR} is substituted with an empty string
    assertInvalid("nodeName", haConfig("${NRTSEARCH_TEST_UNSET_NODE_NAME_VAR}", "host-a", "FAKE"));
  }

  @Test
  public void testInvalidHostNameThrows() {
    assertInvalid("hostName", haConfig("node-a", NrtsearchConfig.DEFAULT_HOSTNAME, "FAKE"));
    assertInvalid("hostName", haConfig("node-a", "\"\"", "FAKE"));
    // hostName left unset falls back to the default
    assertInvalid(
        "hostName",
        getConfig(
            "nodeName: node-a", "highAvailability:", "  enabled: true", "  leaseStore: FAKE"));
  }

  @Test
  public void testDuplicateStoreNameThrows() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                PrimaryLeaseCreator.initialize(
                    getConfig("nodeName: n1"),
                    List.of(new FakeLeasePlugin("DUP"), new FakeLeasePlugin("DUP"))));
    assertEquals("Primary lease store DUP already exists", e.getMessage());
  }
}
