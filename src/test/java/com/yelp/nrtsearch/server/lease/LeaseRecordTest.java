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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.junit.Test;

public class LeaseRecordTest {
  private static final LeaseHolder HOLDER = new LeaseHolder("node-1", "host-1", 9000, 9001);

  private static LeaseRecord parse(String json) throws IOException {
    return LeaseRecord.fromBytes(json.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testRoundTrip() throws IOException {
    LeaseRecord record = new LeaseRecord(HOLDER, 7, 42, 123456789L, "token-1");
    assertEquals(record, LeaseRecord.fromBytes(record.toBytes()));
    assertFalse(record.isFree());
  }

  @Test
  public void testFreeRoundTrip() throws IOException {
    LeaseRecord record = LeaseRecord.freeLease(3, 10, 5L);
    assertNull(record.token());
    String json = new String(record.toBytes(), StandardCharsets.UTF_8);
    assertTrue(json, json.contains("\"holder\":null"));
    assertFalse(json, json.contains("free"));
    assertEquals(record, LeaseRecord.fromBytes(record.toBytes()));
    assertTrue(record.isFree());
  }

  @Test
  public void testUnknownFieldsIgnored() throws IOException {
    // A record written by a newer version, with extra fields
    String json =
        "{\"holder\":{\"id\":\"node-1\",\"host\":\"host-1\",\"port\":9000,\"replicationPort\":9001,"
            + "\"zone\":\"a\"},\"epoch\":2,\"sequence\":3,\"updatedAtMs\":4,\"futureCount\":5}";
    assertEquals(new LeaseRecord(HOLDER, 2, 3, 4, null), parse(json));
  }

  @Test
  public void testOptionalFieldsMayBeMissing() throws IOException {
    // A record written by an older version, without optional fields
    assertEquals(
        LeaseRecord.freeLease(2, 3, 0), parse("{\"holder\":null,\"epoch\":2,\"sequence\":3}"));
  }

  @Test
  public void testIncompleteRecordRejected() {
    // None of these may read as a free lease at epoch 0
    String[] incomplete = {
      "{}",
      "{\"epoch\":1,\"sequence\":2}",
      "{\"holder\":null,\"sequence\":2}",
      "{\"holder\":null,\"epoch\":1}",
      "{\"holder\":{},\"epoch\":1,\"sequence\":2}",
      "{\"holder\":null,\"epoch\":null,\"sequence\":null}",
      "{\"holder\":null,\"epoch\":\"\",\"sequence\":2}",
      "{\"holder\":null,\"epoch\":\"1\",\"sequence\":2}",
      "{\"holder\":null,\"epoch\":1.5,\"sequence\":2}",
    };
    for (String json : incomplete) {
      assertThrows(json, IOException.class, () -> parse(json));
    }
  }

  @Test
  public void testInvalidBytes() {
    assertThrows(IOException.class, () -> parse("not json"));
  }

  @Test
  public void testHolderValidation() {
    assertThrows(IllegalArgumentException.class, () -> new LeaseHolder(" ", "h", 1, 2));
    assertThrows(NullPointerException.class, () -> new LeaseHolder(null, "h", 1, 2));
    assertThrows(NullPointerException.class, () -> new LeaseHolder("id", null, 1, 2));
  }

  @Test
  public void testHolderFromConfig() {
    NrtsearchConfig config =
        new NrtsearchConfig(
            new ByteArrayInputStream(
                "nodeName: node-7\nhostName: my-host\nport: 1234\nreplicationPort: 5678"
                    .getBytes()));
    assertEquals(new LeaseHolder("node-7", "my-host", 1234, 5678), LeaseHolder.fromConfig(config));
  }
}
