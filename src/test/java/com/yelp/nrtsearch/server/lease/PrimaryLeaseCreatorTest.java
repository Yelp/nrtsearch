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
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.plugins.PrimaryLeasePlugin;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.List;
import java.util.Map;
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

  private static NrtsearchConfig haConfig(String store) {
    return getConfig(
        "nodeName: node-a",
        "hostName: host-a",
        "port: 1111",
        "replicationPort: 2222",
        "highAvailability:",
        "  enabled: true",
        "  leaseStore: " + store);
  }

  @Test
  public void testPluginStoreSelectedByName() throws IOException {
    FakeLeasePlugin fake = new FakeLeasePlugin("FAKE");
    FakeLeasePlugin other = new FakeLeasePlugin("OTHER");
    NrtsearchConfig config = haConfig("FAKE");
    PrimaryLeaseCreator.initialize(config, List.of(other, fake, new Plugin() {}));

    assertSame(fake.lease, PrimaryLeaseCreator.getInstance().createLease());
    assertNull(other.lastContext);
    assertSame(config, fake.lastContext.configuration());
    assertEquals(new LeaseHolder("node-a", "host-a", 1111, 2222), fake.lastContext.self());
  }

  @Test
  public void testHaDisabled() {
    // An unknown store is fine with HA off, but no lease can be created
    PrimaryLeaseCreator.initialize(
        getConfig("nodeName: n1", "highAvailability:", "  leaseStore: MISSING"), List.of());
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class, () -> PrimaryLeaseCreator.getInstance().createLease());
    assertEquals("High availability is not enabled", e.getMessage());
  }

  @Test
  public void testUnknownStoreThrows() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                PrimaryLeaseCreator.initialize(
                    haConfig("MISSING"), List.of(new FakeLeasePlugin("FAKE"))));
    assertEquals("Unknown primary lease store: MISSING, must be one of: [FAKE]", e.getMessage());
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
