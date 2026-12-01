/*
 * Copyright 2022 Yelp Inc.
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

import java.util.Arrays;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;
import org.apache.lucene.search.Query;

/** Holds the context from the search request required to build highlights. */
public class HighlightSettings {

  private final Highlighter highlighter;
  private final String[] preTags;
  private final String[] postTags;
  private final int fragmentSize;
  private final int maxNumFragments;
  private final Supplier<Query> highlightQuery;
  private final boolean fieldMatch;
  private final boolean scoreOrdered;
  private final String fragmenter;
  private final boolean discreteMultivalue;
  private final Map<String, Object> customHighlighterParams;
  private final String boundaryScanner;
  private final char[] boundaryChars;
  private final int boundaryMaxScan;
  private final Locale boundaryScannerLocale;
  private final boolean topBoostOnly;
  private final int maxNumberOfHighlightedPhrasePerFragment;

  public HighlightSettings(
      Highlighter highlighter,
      String[] preTags,
      String[] postTags,
      int fragmentSize,
      int maxNumFragments,
      Query highlightQuery,
      boolean fieldMatch,
      boolean scoreOrdered,
      String fragmenter,
      boolean discreteMultivalue,
      String boundaryScanner,
      char[] boundaryChars,
      int boundaryMaxScan,
      Locale boundaryScannerLocale,
      boolean topBoostOnly,
      int maxNumberOfHighlightedPhrasePerFragment,
      Map<String, Object> customHighlighterParams) {
    this(
        highlighter,
        preTags,
        postTags,
        fragmentSize,
        maxNumFragments,
        fixed(highlightQuery),
        fieldMatch,
        scoreOrdered,
        fragmenter,
        discreteMultivalue,
        boundaryScanner,
        boundaryChars,
        boundaryMaxScan,
        boundaryScannerLocale,
        topBoostOnly,
        maxNumberOfHighlightedPhrasePerFragment,
        customHighlighterParams);
  }

  private HighlightSettings(
      Highlighter highlighter,
      String[] preTags,
      String[] postTags,
      int fragmentSize,
      int maxNumFragments,
      Supplier<Query> highlightQuery,
      boolean fieldMatch,
      boolean scoreOrdered,
      String fragmenter,
      boolean discreteMultivalue,
      String boundaryScanner,
      char[] boundaryChars,
      int boundaryMaxScan,
      Locale boundaryScannerLocale,
      boolean topBoostOnly,
      int maxNumberOfHighlightedPhrasePerFragment,
      Map<String, Object> customHighlighterParams) {
    this.highlighter = highlighter;
    this.preTags = preTags;
    this.postTags = postTags;
    this.fragmentSize = fragmentSize;
    this.maxNumFragments = maxNumFragments;
    this.highlightQuery = highlightQuery;
    this.fieldMatch = fieldMatch;
    this.scoreOrdered = scoreOrdered;
    this.fragmenter = fragmenter;
    this.discreteMultivalue = discreteMultivalue;
    this.boundaryScanner = boundaryScanner;
    this.boundaryChars = boundaryChars;
    this.boundaryMaxScan = boundaryMaxScan;
    this.boundaryScannerLocale = boundaryScannerLocale;
    this.topBoostOnly = topBoostOnly;
    this.maxNumberOfHighlightedPhrasePerFragment = maxNumberOfHighlightedPhrasePerFragment;
    this.customHighlighterParams = customHighlighterParams;
  }

  private static Supplier<Query> fixed(Query query) {
    return () -> query;
  }

  public Builder toBuilder() {
    return new Builder()
        .withHighlighter(this.highlighter)
        .withPreTags(this.preTags)
        .withPostTags(this.postTags)
        .withFragmentSize(this.fragmentSize)
        .withMaxNumFragments(this.maxNumFragments)
        .withHighlightQuerySupplier(this.highlightQuery)
        .withFieldMatch(this.fieldMatch)
        .withScoreOrdered(this.scoreOrdered)
        .withFragmenter(this.fragmenter)
        .withDiscreteMultivalue(this.discreteMultivalue)
        .withBoundaryScanner(this.boundaryScanner)
        .withBoundaryChars(this.boundaryChars)
        .withBoundaryMaxScan(this.boundaryMaxScan)
        .withBoundaryScannerLocale(this.boundaryScannerLocale)
        .withTopBoostOnly(this.topBoostOnly)
        .withmaxNumberOfHighlightedPhrasePerFragment(this.maxNumberOfHighlightedPhrasePerFragment)
        .withCustomHighlighterParams(this.customHighlighterParams);
  }

  public Highlighter getHighlighter() {
    return highlighter;
  }

  public String[] getPreTags() {
    return preTags;
  }

  public String[] getPostTags() {
    return postTags;
  }

  public int getFragmentSize() {
    return fragmentSize;
  }

  public int getMaxNumFragments() {
    return maxNumFragments;
  }

  /**
   * Get the query to highlight. It may be resolved lazily, so this can throw if the query is not
   * available yet.
   */
  public Query getHighlightQuery() {
    return highlightQuery == null ? null : highlightQuery.get();
  }

  /** Get the highlight query without resolving it, so that it can be passed on lazily. */
  Supplier<Query> getHighlightQuerySupplier() {
    return highlightQuery;
  }

  public boolean getFieldMatch() {
    return fieldMatch;
  }

  public boolean isScoreOrdered() {
    return scoreOrdered;
  }

  public String getFragmenter() {
    return fragmenter;
  }

  public boolean getDiscreteMultivalue() {
    return discreteMultivalue;
  }

  public String getBoundaryScanner() {
    return boundaryScanner;
  }

  public char[] getBoundaryChars() {
    return boundaryChars;
  }

  public int getBoundaryMaxScan() {
    return boundaryMaxScan;
  }

  public Locale getBoundaryScannerLocale() {
    return boundaryScannerLocale;
  }

  public boolean getTopBoostOnly() {
    return topBoostOnly;
  }

  public int getMaxNumberOfHighlightedPhrasePerFragment() {
    return maxNumberOfHighlightedPhrasePerFragment;
  }

  public Map<String, Object> getCustomHighlighterParams() {
    return customHighlighterParams;
  }

  @Override
  public String toString() {
    return "HighlightSettings{"
        + "highlighter="
        + highlighter
        + ", preTags="
        + Arrays.toString(preTags)
        + ", postTags="
        + Arrays.toString(postTags)
        + ", fragmentSize="
        + fragmentSize
        + ", maxNumFragments="
        + maxNumFragments
        + ", highlightQuery="
        + (highlightQuery == null ? null : "<lazy>")
        + ", fieldMatch="
        + fieldMatch
        + ", scoreOrdered="
        + scoreOrdered
        + ", fragmenter='"
        + fragmenter
        + '\''
        + ", discreteMultivalue="
        + discreteMultivalue
        + ", customHighlighterParams="
        + customHighlighterParams
        + ", boundaryScanner='"
        + boundaryScanner
        + '\''
        + ", boundaryChars="
        + Arrays.toString(boundaryChars)
        + ", boundaryMaxScan="
        + boundaryMaxScan
        + ", boundaryScannerLocale="
        + boundaryScannerLocale
        + ", topBoostOnly="
        + topBoostOnly
        + ", maxNumberOfHighlightedPhrasePerFragment="
        + maxNumberOfHighlightedPhrasePerFragment
        + '}';
  }

  public static final class Builder {

    private Highlighter highlighter;
    private String[] preTags;
    private String[] postTags;
    private int fragmentSize;
    private int maxNumFragments;
    private Supplier<Query> highlightQuery;
    private boolean fieldMatch;
    private boolean scoreOrdered;
    private String fragmenter;
    private boolean discreteMultivalue;
    private String boundaryScanner;
    private char[] boundaryChars;
    private int boundaryMaxScan;
    private Locale boundaryScannerLocale;
    private boolean topBoostOnly;
    private int maxNumberOfHighlightedPhrasePerFragment;
    private Map<String, Object> customHighlighterParams;

    public Builder() {}

    public Builder withHighlighter(Highlighter highlighter) {
      this.highlighter = highlighter;
      return this;
    }

    public Builder withPreTags(String[] preTags) {
      this.preTags = preTags;
      return this;
    }

    public Builder withPostTags(String[] postTags) {
      this.postTags = postTags;
      return this;
    }

    public Builder withFragmentSize(int fragmentSize) {
      this.fragmentSize = fragmentSize;
      return this;
    }

    public Builder withMaxNumFragments(int maxNumFragments) {
      this.maxNumFragments = maxNumFragments;
      return this;
    }

    public Builder withHighlightQuery(Query highlightQuery) {
      this.highlightQuery = fixed(highlightQuery);
      return this;
    }

    /**
     * Set the highlight query to be resolved when it is first needed, not when settings are built.
     */
    public Builder withHighlightQuerySupplier(Supplier<Query> highlightQuery) {
      this.highlightQuery = highlightQuery;
      return this;
    }

    public Builder withFieldMatch(boolean fieldMatch) {
      this.fieldMatch = fieldMatch;
      return this;
    }

    public Builder withScoreOrdered(boolean scoreOrdered) {
      this.scoreOrdered = scoreOrdered;
      return this;
    }

    public Builder withFragmenter(String fragmenter) {
      this.fragmenter = fragmenter;
      return this;
    }

    public Builder withDiscreteMultivalue(boolean discreteMultivalue) {
      this.discreteMultivalue = discreteMultivalue;
      return this;
    }

    public Builder withBoundaryScanner(String boundaryScanner) {
      this.boundaryScanner = boundaryScanner;
      return this;
    }

    public Builder withBoundaryChars(char[] boundaryChars) {
      this.boundaryChars = boundaryChars;
      return this;
    }

    public Builder withBoundaryMaxScan(int boundaryMaxScan) {
      this.boundaryMaxScan = boundaryMaxScan;
      return this;
    }

    public Builder withBoundaryScannerLocale(Locale boundaryScannerLocale) {
      this.boundaryScannerLocale = boundaryScannerLocale;
      return this;
    }

    public Builder withTopBoostOnly(boolean topBoostOnly) {
      this.topBoostOnly = topBoostOnly;
      return this;
    }

    public Builder withmaxNumberOfHighlightedPhrasePerFragment(
        int maxNumberOfHighlightedPhrasePerFragment) {
      this.maxNumberOfHighlightedPhrasePerFragment = maxNumberOfHighlightedPhrasePerFragment;
      return this;
    }

    public Builder withCustomHighlighterParams(Map<String, Object> customHighlighterParams) {
      this.customHighlighterParams = customHighlighterParams;
      return this;
    }

    public HighlightSettings build() {
      return new HighlightSettings(
          highlighter,
          preTags,
          postTags,
          fragmentSize,
          maxNumFragments,
          highlightQuery,
          fieldMatch,
          scoreOrdered,
          fragmenter,
          discreteMultivalue,
          boundaryScanner,
          boundaryChars,
          boundaryMaxScan,
          boundaryScannerLocale,
          topBoostOnly,
          maxNumberOfHighlightedPhrasePerFragment,
          customHighlighterParams);
    }
  }
}
