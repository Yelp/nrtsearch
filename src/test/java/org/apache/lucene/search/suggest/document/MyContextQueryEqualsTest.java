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
package org.apache.lucene.search.suggest.document;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

import java.util.List;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.index.Term;
import org.junit.Test;

public class MyContextQueryEqualsTest {
  private static final CompletionQuery INNER =
      new PrefixCompletionQuery(new StandardAnalyzer(), new Term("suggest", "piz"));

  private static MyContextQuery query(CompletionQuery inner, String... contexts) {
    MyContextQuery query = new MyContextQuery(inner);
    query.addContexts(List.of(contexts));
    return query;
  }

  private static void assertEqualQueries(MyContextQuery a, MyContextQuery b) {
    assertEquals(a, b);
    assertEquals(b, a);
    assertEquals(a.hashCode(), b.hashCode());
  }

  @Test
  public void testReflexive() {
    MyContextQuery query = query(INNER, "a");
    assertEquals(query, query);
    assertEquals(query.hashCode(), query.hashCode());
  }

  @Test
  public void testSameState() {
    assertEqualQueries(query(INNER), query(INNER));
    assertEqualQueries(query(INNER, "a", "b"), query(INNER, "b", "a"));

    MyContextQuery boosted1 = query(INNER);
    boosted1.addContext("a", 2.0f, false);
    MyContextQuery boosted2 = query(INNER);
    boosted2.addContext("a", 2.0f, false);
    assertEqualQueries(boosted1, boosted2);

    MyContextQuery all1 = query(INNER);
    all1.addAllContexts();
    MyContextQuery all2 = query(INNER);
    all2.addAllContexts();
    assertEqualQueries(all1, all2);
  }

  @Test
  public void testDifferentContexts() {
    assertNotEquals(query(INNER, "a"), query(INNER, "b"));
    assertNotEquals(query(INNER, "a"), query(INNER, "a", "b"));
    assertNotEquals(query(INNER), query(INNER, "a"));
  }

  @Test
  public void testDifferentContextBoostOrExact() {
    MyContextQuery base = query(INNER);
    base.addContext("a", 1.0f, true);
    MyContextQuery boost = query(INNER);
    boost.addContext("a", 2.0f, true);
    MyContextQuery prefix = query(INNER);
    prefix.addContext("a", 1.0f, false);
    assertNotEquals(base, boost);
    assertNotEquals(base, prefix);
  }

  @Test
  public void testDifferentMatchAllContexts() {
    MyContextQuery all = query(INNER);
    all.addAllContexts();
    assertNotEquals(query(INNER), all);
  }

  @Test
  public void testDifferentInnerQuery() {
    CompletionQuery other =
        new PrefixCompletionQuery(new StandardAnalyzer(), new Term("suggest", "bur"));
    assertNotEquals(query(INNER, "a"), query(other, "a"));
  }

  @Test
  public void testNotEqualToOtherTypes() {
    assertNotEquals(query(INNER), null);
    assertNotEquals(query(INNER), INNER);
  }
}
