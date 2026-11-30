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
package com.yelp.nrtsearch.server.highlights;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.junit.Test;

public class HighlightSettingsTest {

  @Test
  public void testFixedHighlightQuery() {
    Query query = new MatchAllDocsQuery();
    HighlightSettings settings = new HighlightSettings.Builder().withHighlightQuery(query).build();
    assertSame(query, settings.getHighlightQuery());
  }

  @Test
  public void testNoHighlightQuery() {
    assertNull(new HighlightSettings.Builder().build().getHighlightQuery());
  }

  @Test
  public void testHighlightQuerySupplierNotResolvedUntilRead() {
    AtomicInteger resolved = new AtomicInteger();
    Query query = new MatchAllDocsQuery();
    Supplier<Query> supplier =
        () -> {
          resolved.incrementAndGet();
          return query;
        };

    HighlightSettings settings =
        new HighlightSettings.Builder().withHighlightQuerySupplier(supplier).build();
    HighlightSettings copy = settings.toBuilder().build();
    settings.toString();

    assertEquals(0, resolved.get());
    assertSame(query, copy.getHighlightQuery());
    assertEquals(1, resolved.get());
  }

  @Test
  public void testHighlightQuerySupplierFailureSurfacesOnRead() {
    HighlightSettings settings =
        new HighlightSettings.Builder()
            .withHighlightQuerySupplier(
                () -> {
                  throw new IllegalStateException("not available yet");
                })
            .build();
    assertThrows(IllegalStateException.class, settings::getHighlightQuery);
  }
}
