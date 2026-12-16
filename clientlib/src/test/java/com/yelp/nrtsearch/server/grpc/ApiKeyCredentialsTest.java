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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.mockito.Mockito.mock;

import io.grpc.CallCredentials;
import io.grpc.Metadata;
import io.grpc.Status;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.Test;

public class ApiKeyCredentialsTest {

  @Test
  public void testSendsBearerHeader() {
    AtomicReference<Metadata> applied = new AtomicReference<>();
    CallCredentials.MetadataApplier applier =
        new CallCredentials.MetadataApplier() {
          @Override
          public void apply(Metadata headers) {
            applied.set(headers);
          }

          @Override
          public void fail(Status status) {
            throw new AssertionError(status);
          }
        };
    new ApiKeyCredentials("my-key")
        .applyRequestMetadata(mock(CallCredentials.RequestInfo.class), Runnable::run, applier);
    assertEquals("Bearer my-key", applied.get().get(ApiKeyCredentials.AUTHORIZATION));
  }

  @Test
  public void testToStringHidesKey() {
    assertFalse(new ApiKeyCredentials("my-key").toString().contains("my-key"));
  }

  @Test
  public void testEmptyKeyRejected() {
    assertThrows(IllegalArgumentException.class, () -> new ApiKeyCredentials(""));
    assertThrows(IllegalArgumentException.class, () -> new ApiKeyCredentials(null));
  }
}
