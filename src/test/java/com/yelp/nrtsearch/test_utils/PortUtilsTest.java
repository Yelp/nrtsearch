/*
 * Copyright 2025 Yelp Inc.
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
package com.yelp.nrtsearch.test_utils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;

public class PortUtilsTest {

  @Test
  public void testRetriesWhenPortIsTaken() throws IOException {
    Server holder = ServerBuilder.forPort(0).build().start();
    try {
      AtomicInteger attempts = new AtomicInteger();
      Server server =
          PortUtils.retryOnBindFailure(
              () -> {
                // The first attempt uses a port that is already bound, as if it were taken after
                // findAvailablePort returned it.
                int port =
                    attempts.getAndIncrement() == 0
                        ? holder.getPort()
                        : PortUtils.findAvailablePort();
                return ServerBuilder.forPort(port).build().start();
              });
      try {
        assertEquals(2, attempts.get());
        assertTrue(server.getPort() != holder.getPort());
      } finally {
        server.shutdownNow();
      }
    } finally {
      holder.shutdownNow();
    }
  }

  @Test
  public void testGivesUpAfterMaxAttempts() throws IOException {
    Server holder = ServerBuilder.forPort(0).build().start();
    try {
      AtomicInteger attempts = new AtomicInteger();
      IOException e =
          assertThrows(
              IOException.class,
              () ->
                  PortUtils.retryOnBindFailure(
                      () -> {
                        attempts.incrementAndGet();
                        return ServerBuilder.forPort(holder.getPort()).build().start();
                      }));
      assertTrue(PortUtils.isBindFailure(e));
      assertEquals(PortUtils.MAX_BIND_ATTEMPTS, attempts.get());
    } finally {
      holder.shutdownNow();
    }
  }

  @Test
  public void testOtherFailuresAreNotRetried() {
    AtomicInteger attempts = new AtomicInteger();
    IOException failure = new IOException("Invalid TLS certificate or key");
    IOException e =
        assertThrows(
            IOException.class,
            () ->
                PortUtils.retryOnBindFailure(
                    () -> {
                      attempts.incrementAndGet();
                      throw failure;
                    }));
    assertSame(failure, e);
    assertEquals(1, attempts.get());
    assertFalse(PortUtils.isBindFailure(e));
  }
}
