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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.junit.Test;

public class MatchPhrasePrefixQueryVisitTest {
  private static final String FIELD = "text_field";

  /** Visitor that collects the fields, terms, and term matchers it is given. */
  private static class CollectingVisitor extends QueryVisitor {
    final Set<String> acceptedFields = new HashSet<>();
    final List<Term> terms = new ArrayList<>();
    final List<String> matchingFields = new ArrayList<>();
    final List<ByteRunAutomaton> matchers = new ArrayList<>();
    final List<BooleanClause.Occur> occurs = new ArrayList<>();
    Query parent;
    private final boolean acceptAll;

    CollectingVisitor(boolean acceptAll) {
      this.acceptAll = acceptAll;
    }

    @Override
    public boolean acceptField(String field) {
      acceptedFields.add(field);
      return acceptAll;
    }

    @Override
    public void consumeTerms(Query query, Term... terms) {
      parent = query;
      this.terms.addAll(List.of(terms));
    }

    @Override
    public void consumeTermsMatching(
        Query query, String field, Supplier<ByteRunAutomaton> automaton) {
      parent = query;
      matchingFields.add(field);
      matchers.add(automaton.get());
    }

    @Override
    public QueryVisitor getSubVisitor(BooleanClause.Occur occur, Query parent) {
      occurs.add(occur);
      return this;
    }
  }

  private static MatchPhrasePrefixQuery query(Term[]... termArrays) {
    ArrayList<Term[]> terms = new ArrayList<>();
    ArrayList<Integer> positions = new ArrayList<>();
    for (int i = 0; i < termArrays.length; ++i) {
      terms.add(termArrays[i]);
      positions.add(i);
    }
    return new MatchPhrasePrefixQuery(FIELD, terms, positions, 50, 0);
  }

  private static Term term(String text) {
    return new Term(FIELD, text);
  }

  private static boolean matches(ByteRunAutomaton automaton, String text) {
    BytesRef bytes = new BytesRef(text);
    return automaton.run(bytes.bytes, bytes.offset, bytes.length);
  }

  @Test
  public void testVisitTermsAndPrefix() {
    MatchPhrasePrefixQuery query =
        query(
            new Term[] {term("t1")},
            new Term[] {term("t2"), term("t2_syn")},
            new Term[] {term("p")});
    CollectingVisitor visitor = new CollectingVisitor(true);
    query.visit(visitor);

    assertEquals(Set.of(FIELD), visitor.acceptedFields);
    assertSame(query, visitor.parent);
    assertEquals(BooleanClause.Occur.MUST, visitor.occurs.get(0));
    // complete terms at the non-prefix positions
    assertEquals(List.of(term("t1"), term("t2"), term("t2_syn")), visitor.terms);
    // the last position is a prefix, which matches any term starting with it
    assertEquals(List.of(FIELD), visitor.matchingFields);
    ByteRunAutomaton prefix = visitor.matchers.get(0);
    assertTrue(matches(prefix, "p"));
    assertTrue(matches(prefix, "p1"));
    assertTrue(matches(prefix, "prefix"));
    assertFalse(matches(prefix, "q1"));
    assertFalse(matches(prefix, "t1"));
  }

  @Test
  public void testVisitMultiplePrefixes() {
    MatchPhrasePrefixQuery query =
        query(new Term[] {term("t1")}, new Term[] {term("pa"), term("qb")});
    CollectingVisitor visitor = new CollectingVisitor(true);
    query.visit(visitor);

    assertEquals(List.of(term("t1")), visitor.terms);
    assertEquals(2, visitor.matchers.size());
    assertTrue(matches(visitor.matchers.get(0), "pab"));
    assertFalse(matches(visitor.matchers.get(0), "qbc"));
    assertTrue(matches(visitor.matchers.get(1), "qbc"));
    assertFalse(matches(visitor.matchers.get(1), "pab"));
  }

  @Test
  public void testVisitPrefixOnly() {
    MatchPhrasePrefixQuery query = query(new Term[] {term("p")});
    CollectingVisitor visitor = new CollectingVisitor(true);
    query.visit(visitor);

    assertTrue(visitor.terms.isEmpty());
    assertEquals(1, visitor.matchers.size());
    assertTrue(matches(visitor.matchers.get(0), "p1"));
  }

  @Test
  public void testVisitFieldNotAccepted() {
    MatchPhrasePrefixQuery query = query(new Term[] {term("t1")}, new Term[] {term("p")});
    CollectingVisitor visitor = new CollectingVisitor(false);
    query.visit(visitor);

    assertEquals(Set.of(FIELD), visitor.acceptedFields);
    assertTrue(visitor.terms.isEmpty());
    assertTrue(visitor.matchers.isEmpty());
    assertTrue(visitor.occurs.isEmpty());
  }

  @Test
  public void testTermCollector() {
    // Lucene's term collector, as used for term extraction, gets the non-prefix terms
    MatchPhrasePrefixQuery query =
        query(new Term[] {term("t1")}, new Term[] {term("t2")}, new Term[] {term("p")});
    Set<Term> terms = new HashSet<>();
    query.visit(QueryVisitor.termCollector(terms));
    assertEquals(Set.of(term("t1"), term("t2")), terms);
  }
}
