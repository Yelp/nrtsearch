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
package com.yelp.nrtsearch.server.query.multifunction;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import com.google.type.LatLng;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.BoostMode;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.DecayFunction;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.DecayType;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FilterFunction;
import com.yelp.nrtsearch.server.grpc.MultiFunctionScoreQuery.FunctionScoreMode;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import io.grpc.StatusRuntimeException;
import java.util.List;
import java.util.Map;
import org.apache.lucene.geo.GeoEncodingUtils;
import org.apache.lucene.util.SloppyMath;
import org.junit.Test;

/** Geo point decay functions applied in real searches. */
public class GeoPointDecayFilterFunctionSearchTest extends MultiFunctionScoreQueryTestBase {
  private static final LatLng ORIGIN =
      LatLng.newBuilder().setLatitude(ORIGIN_LAT).setLongitude(ORIGIN_LON).build();
  private static final List<DecayType> DECAY_TYPES =
      List.of(
          DecayType.DECAY_TYPE_GUASSIAN,
          DecayType.DECAY_TYPE_EXPONENTIAL,
          DecayType.DECAY_TYPE_LINEAR);

  /** Distance in meters from the origin to a point, as it is stored in doc values. */
  private static double indexedDistance(double lat, double lon) {
    double indexedLat = GeoEncodingUtils.decodeLatitude(GeoEncodingUtils.encodeLatitude(lat));
    double indexedLon = GeoEncodingUtils.decodeLongitude(GeoEncodingUtils.encodeLongitude(lon));
    return SloppyMath.haversinMeters(ORIGIN_LAT, ORIGIN_LON, indexedLat, indexedLon);
  }

  // distances to docs 2 and 4
  private static final double OAKLAND_DISTANCE = indexedDistance(37.8044, -122.2712);
  private static final double LA_DISTANCE = indexedDistance(34.0522, -118.2437);

  private static DecayFunction.Builder decay(
      DecayType type, String scale, String offset, float decay) {
    return DecayFunction.newBuilder()
        .setFieldName("lat_lon_field")
        .setDecayType(type)
        .setGeoPoint(ORIGIN)
        .setScale(scale)
        .setOffset(offset)
        .setDecay(decay);
  }

  private static FilterFunction decayFunction(DecayFunction.Builder decay, float weight) {
    return FilterFunction.newBuilder().setDecayFunction(decay).setWeight(weight).build();
  }

  /** Replace the query score with the function score, for docs with a geo value. */
  private static Query decayQuery(FilterFunction function) {
    return mfsq(
        match("apple"),
        List.of(function),
        FunctionScoreMode.SCORE_MODE_MULTIPLY,
        BoostMode.BOOST_MODE_REPLACE);
  }

  private static double expectedDecay(
      DecayType type, double distance, double offset, double scale, double decay) {
    double x = Math.max(0.0, distance - offset);
    return switch (type) {
      case DECAY_TYPE_GUASSIAN -> Math.pow(decay, (x * x) / (scale * scale));
      case DECAY_TYPE_EXPONENTIAL -> Math.pow(decay, x / scale);
      case DECAY_TYPE_LINEAR -> Math.max(0.0, 1.0 - (1.0 - decay) * x / scale);
      default -> throw new IllegalArgumentException(type.toString());
    };
  }

  @Test
  public void testScoreEqualsDecayAtOffsetPlusScale() {
    double offset = 1000;
    double scale = OAKLAND_DISTANCE - offset;
    for (DecayType type : DECAY_TYPES) {
      SearchResponse response =
          search(decayQuery(decayFunction(decay(type, scale + " m", "1 km", 0.5f), 1.0f)), true);
      // the origin doc is within the offset, the doc at offset + scale gets the decay value
      assertScores(
          response,
          Map.of("1", 1.0, "2", 0.5, "4", expectedDecay(type, LA_DISTANCE, offset, scale, 0.5)));
      assertExplainMatchesScore(response);
    }
  }

  @Test
  public void testDecayWithWeight() {
    double scale = 100_000;
    for (DecayType type : DECAY_TYPES) {
      SearchResponse response =
          search(decayQuery(decayFunction(decay(type, "100 km", "", 0.3f), 2.5f)), true);
      assertScores(
          response,
          Map.of(
              "1",
              2.5 * expectedDecay(type, indexedDistance(ORIGIN_LAT, ORIGIN_LON), 0, scale, 0.3),
              "2",
              2.5 * expectedDecay(type, OAKLAND_DISTANCE, 0, scale, 0.3),
              "4",
              2.5 * expectedDecay(type, LA_DISTANCE, 0, scale, 0.3)));
      assertExplainMatchesScore(response);
      for (String explain : explainById(response).values()) {
        assertTrue(
            explain,
            explain.contains("final score with the provided decay function calculated by score"));
        assertTrue(explain, explain.contains("weight with 2.5 weight value"));
        assertTrue(explain, explain.contains("arc distance calculated between two geoPoints"));
      }
    }
  }

  @Test
  public void testOffsetCoversAllDocs() {
    for (DecayType type : DECAY_TYPES) {
      SearchResponse response =
          search(decayQuery(decayFunction(decay(type, "1 mi", "1000 km", 0.1f), 1.0f)), true);
      assertScores(response, Map.of("1", 1.0, "2", 1.0, "4", 1.0));
      assertExplainMatchesScore(response);
    }
  }

  @Test
  public void testLinearDecayReachesZero() {
    // linear decay is 0 beyond offset + scale / (1 - decay) = 20 km
    SearchResponse response =
        search(
            decayQuery(decayFunction(decay(DecayType.DECAY_TYPE_LINEAR, "10 km", "0", 0.5f), 1.0f)),
            true);
    Map<String, Double> scores = scoresById(response);
    assertEquals(1.0, scores.get("1"), DELTA);
    assertEquals(
        expectedDecay(DecayType.DECAY_TYPE_LINEAR, OAKLAND_DISTANCE, 0, 10_000, 0.5),
        scores.get("2"),
        DELTA);
    assertEquals(0.0, scores.get("4"), 0.0);
    assertExplainMatchesScore(response);
  }

  @Test
  public void testFilteredDecayFunction() {
    // only docs with banana get the decay, others get no function matched
    Query query =
        mfsq(
            match("apple"),
            List.of(
                FilterFunction.newBuilder()
                    .setFilter(match("banana durian"))
                    .setDecayFunction(
                        decay(DecayType.DECAY_TYPE_EXPONENTIAL, "100 km", "0 km", 0.5f))
                    .build()),
            FunctionScoreMode.SCORE_MODE_SUM,
            BoostMode.BOOST_MODE_REPLACE);
    SearchResponse response = search(query, true);
    assertScores(
        response,
        Map.of(
            "1",
            expectedDecay(
                DecayType.DECAY_TYPE_EXPONENTIAL,
                indexedDistance(ORIGIN_LAT, ORIGIN_LON),
                0,
                100_000,
                0.5),
            "2",
            1.0,
            "4",
            expectedDecay(DecayType.DECAY_TYPE_EXPONENTIAL, LA_DISTANCE, 0, 100_000, 0.5)));
    assertExplainMatchesScore(response);
  }

  @Test
  public void testDocWithoutGeoValue_explainMatchesScore() {
    // doc 3 has no geo value; the explanation must agree with the search score
    for (DecayType type : DECAY_TYPES) {
      SearchResponse response =
          search(
              mfsq(
                  match("banana"),
                  List.of(decayFunction(decay(type, "10 km", "", 0.5f), 1.0f)),
                  FunctionScoreMode.SCORE_MODE_MULTIPLY,
                  BoostMode.BOOST_MODE_REPLACE),
              true);
      assertEquals(2, response.getHitsCount());
      assertExplainMatchesScore(response);
    }
  }

  private void assertSearchError(FilterFunction function, String message) {
    StatusRuntimeException e =
        assertThrows(StatusRuntimeException.class, () -> search(decayQuery(function), false));
    assertTrue(e.getMessage(), e.getMessage().contains(message));
  }

  @Test
  public void testFieldNotLatLon() {
    assertSearchError(
        decayFunction(
            decay(DecayType.DECAY_TYPE_GUASSIAN, "1 km", "", 0.5f).setFieldName("double_field"),
            1.0f),
        "double_field should be a LAT_LON to apply geoPoint decay function but it is: DOUBLE");
  }

  @Test
  public void testFieldMultiValued() {
    assertSearchError(
        decayFunction(
            decay(DecayType.DECAY_TYPE_GUASSIAN, "1 km", "", 0.5f).setFieldName("lat_lon_multi"),
            1.0f),
        "Multivalued fields are not supported for decay functions yet");
  }

  @Test
  public void testFieldNoDocValues() {
    assertSearchError(
        decayFunction(
            decay(DecayType.DECAY_TYPE_GUASSIAN, "1 km", "", 0.5f)
                .setFieldName("lat_lon_no_doc_values"),
            1.0f),
        "No doc values present for LAT_LON field: lat_lon_no_doc_values");
  }

  @Test
  public void testUnknownField() {
    assertSearchError(
        decayFunction(
            decay(DecayType.DECAY_TYPE_GUASSIAN, "1 km", "", 0.5f).setFieldName("not_a_field"),
            1.0f),
        "not_a_field");
  }

  @Test
  public void testDecayOutOfRange() {
    for (float decay : new float[] {0.0f, 1.0f, -0.5f, 1.5f}) {
      assertSearchError(
          decayFunction(decay(DecayType.DECAY_TYPE_LINEAR, "1 km", "", decay), 1.0f),
          "decay rate should be between (0, 1) but is " + decay);
    }
  }

  @Test
  public void testUnknownDecayType() {
    assertSearchError(
        decayFunction(
            decay(DecayType.DECAY_TYPE_LINEAR, "1 km", "", 0.5f).setDecayTypeValue(100), 1.0f),
        "Only exponential, guassian and linear decay functions are supported");
  }

  @Test
  public void testInvalidScale() {
    assertSearchError(
        decayFunction(decay(DecayType.DECAY_TYPE_LINEAR, "1 parsec", "", 0.5f), 1.0f),
        "Invalid distance 1 parsec");
  }

  @Test
  public void testNoGeoPoint() {
    assertSearchError(
        decayFunction(
            DecayFunction.newBuilder()
                .setFieldName("lat_lon_field")
                .setDecayType(DecayType.DECAY_TYPE_LINEAR)
                .setScale("1 km")
                .setDecay(0.5f),
            1.0f),
        "Decay Function should contain a geoPoint for Origin field");
  }
}
