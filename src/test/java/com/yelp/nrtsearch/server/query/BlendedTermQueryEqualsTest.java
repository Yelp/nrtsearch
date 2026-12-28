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
package com.yelp.nrtsearch.server.query;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import org.apache.lucene.index.Term;
import org.junit.Test;

/** Tests equals and hashCode of {@link BlendedTermQuery#dismaxBlendedQuery}. */
public class BlendedTermQueryEqualsTest {
  private static Term[] terms() {
    return new Term[] {new Term("field1", "foo"), new Term("field2", "foo")};
  }

  @Test
  public void testDifferentTieBreakerNotEqual() {
    BlendedTermQuery low = BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.1f);
    BlendedTermQuery high = BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.9f);
    assertNotEquals(low, high);
    assertNotEquals(high, low);
  }

  @Test
  public void testSameTieBreakerEqual() {
    BlendedTermQuery query1 = BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.5f);
    BlendedTermQuery query2 = BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.5f);
    assertEquals(query1, query2);
    assertEquals(query2, query1);
    assertEquals(query1.hashCode(), query2.hashCode());
  }

  @Test
  public void testSameTieBreakerWithBoostsEqual() {
    float[] boosts = new float[] {1.0f, 2.0f};
    BlendedTermQuery query1 = BlendedTermQuery.dismaxBlendedQuery(terms(), boosts, 0.5f);
    BlendedTermQuery query2 =
        BlendedTermQuery.dismaxBlendedQuery(terms(), new float[] {1.0f, 2.0f}, 0.5f);
    assertEquals(query1, query2);
    assertEquals(query1.hashCode(), query2.hashCode());
    assertNotEquals(query1, BlendedTermQuery.dismaxBlendedQuery(terms(), boosts, 0.6f));
  }

  @Test
  public void testDifferentTermsNotEqual() {
    BlendedTermQuery query1 = BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.5f);
    BlendedTermQuery query2 =
        BlendedTermQuery.dismaxBlendedQuery(
            new Term[] {new Term("field1", "bar"), new Term("field2", "bar")}, null, 0.5f);
    assertNotEquals(query1, query2);
  }

  @Test
  public void testZeroTieBreakers() {
    assertEquals(
        BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.0f),
        BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.0f));
    assertNotEquals(
        BlendedTermQuery.dismaxBlendedQuery(terms(), null, 0.0f),
        BlendedTermQuery.dismaxBlendedQuery(terms(), null, 1.0f));
  }
}
