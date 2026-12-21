/*
 * Copyright 2020 Yelp Inc.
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
package com.yelp.nrtsearch.server.field;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

import com.google.gson.Gson;
import com.google.protobuf.ListValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.type.LatLng;
import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.*;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.Polygon;
import java.io.IOException;
import java.util.*;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.LatLonShape;
import org.apache.lucene.document.ShapeField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.junit.Test;

public class PolygonFieldDefTest extends ServerTestCase {

  private static final Gson GSON = new Gson();

  private PolygonfieldDef createFieldDef(Field field) {
    return new PolygonfieldDef(
        "test_field", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
  }

  protected List<String> getIndices() {
    return Collections.singletonList(DEFAULT_TEST_INDEX);
  }

  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/field/registerFieldsPolygon.json");
  }

  protected void initIndex(String name) throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();

    // Doc "1": polygon at lat 0-1, lon 100-101 (with a hole), used by existing tests
    Map<String, Object> doc1 = new HashMap<>();
    doc1.put("type", "Polygon");
    List<List<Double>> outer = new ArrayList<>();
    outer.add(List.of(100.0, 0.0));
    outer.add(List.of(101.0, 0.0));
    outer.add(List.of(101.0, 1.0));
    outer.add(List.of(100.0, 1.0));
    outer.add(List.of(100.0, 0.0));
    List<List<Double>> hole = new ArrayList<>();
    hole.add(List.of(100.2, 0.2));
    hole.add(List.of(100.8, 0.2));
    hole.add(List.of(100.8, 0.8));
    hole.add(List.of(100.2, 0.8));
    hole.add(List.of(100.2, 0.2));
    doc1.put("coordinates", List.of(outer, hole));
    docs.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(name)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields("polygon", MultiValuedField.newBuilder().addValue(GSON.toJson(doc1)).build())
            .putFields(
                "single_stored", MultiValuedField.newBuilder().addValue(GSON.toJson(doc1)).build())
            .build());

    // Doc "2": polygon at lat 40-41, lon -75 to -74 (roughly New Jersey), used by geo query tests
    docs.add(buildPolygonDoc(name, "2", buildRectPolygon(40.0, -75.0, 41.0, -74.0)));

    addDocuments(docs.stream());
  }

  @Test
  public void testStoredFields() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .setTopHits(3)
                    .addRetrieveFields("single_stored")
                    .addRetrieveFields("single_none_stored")
                    .setQuery(
                        Query.newBuilder()
                            .setTermQuery(
                                TermQuery.newBuilder().setField("doc_id").setTextValue("1").build())
                            .build())
                    .build());
    assertEquals(1, response.getHitsCount());

    SearchResponse.Hit doc1Hit = response.getHits(0);

    Struct expectedStruct =
        Struct.newBuilder()
            .putFields(
                "coordinates",
                Value.newBuilder()
                    .setListValue(
                        ListValue.newBuilder()
                            .addValues(
                                Value.newBuilder()
                                    .setListValue(
                                        ListValue.newBuilder()
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.0)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.0)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(101.0)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.0)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(101.0)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(1.0)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.0)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(1.0)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.0)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.0)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .addValues(
                                Value.newBuilder()
                                    .setListValue(
                                        ListValue.newBuilder()
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.2)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.2)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.8)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.2)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.8)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.8)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.2)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.8)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .addValues(
                                                Value.newBuilder()
                                                    .setListValue(
                                                        ListValue.newBuilder()
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(100.2)
                                                                    .build())
                                                            .addValues(
                                                                Value.newBuilder()
                                                                    .setNumberValue(0.2)
                                                                    .build())
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .build())
                    .build())
            .putFields("type", Value.newBuilder().setStringValue("Polygon").build())
            .build();

    assertEquals(1, doc1Hit.getFieldsOrThrow("single_stored").getFieldValueCount());
    assertEquals(
        expectedStruct,
        doc1Hit.getFieldsOrThrow("single_stored").getFieldValue(0).getStructValue());
    assertEquals(0, doc1Hit.getFieldsOrThrow("single_none_stored").getFieldValueCount());
  }

  @Test
  public void testGeoPointQuery() {
    GeoPointQuery inGeoPolygonQuery =
        GeoPointQuery.newBuilder()
            .setField("polygon")
            .setPoint(LatLng.newBuilder().setLatitude(0.9).setLongitude(100.9).build())
            .build();
    queryAndVerifyIds(inGeoPolygonQuery, "1");

    // No result in the hole
    GeoPointQuery outGeoPolygonQuery =
        GeoPointQuery.newBuilder()
            .setField("polygon")
            .setPoint(LatLng.newBuilder().setLatitude(0.5).setLongitude(100.5).build())
            .build();
    queryAndVerifyIds(outGeoPolygonQuery);
  }

  @Test
  public void testRetrievePolygon() {
    GeoPointQuery inGeoPolygonQuery =
        GeoPointQuery.newBuilder()
            .setField("polygon")
            .setPoint(LatLng.newBuilder().setLatitude(0.9).setLongitude(100.9).build())
            .build();
    Query query = Query.newBuilder().setGeoPointQuery(inGeoPolygonQuery).build();
    SearchResponse response = doQuery(query, "polygon");
    for (SearchResponse.Hit hit : response.getHitsList()) {
      Struct struct = hit.getFieldsOrThrow("polygon").getFieldValue(0).getStructValue();
      assertEquals("Polygon", struct.getFieldsOrThrow("type").getStringValue());
    }
  }

  @Test
  public void testEmptyIndexing() {
    PolygonfieldDef polygonfieldDef =
        new PolygonfieldDef(
            "polygon",
            Field.newBuilder().setStore(true).setStoreDocValues(true).build(),
            mock(FieldDefCreator.FieldDefCreatorContext.class));
    Document document = new Document();
    polygonfieldDef.parseDocumentField(document, Collections.emptyList(), Collections.emptyList());
    assertEquals(0, document.getFields().size());
  }

  private SearchResponse doQuery(Query query, String retrieveFields) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setStartHit(0)
                .setTopHits(10)
                .setQuery(query)
                .addRetrieveFields(retrieveFields)
                .build());
  }

  private void queryAndVerifyIds(GeoPointQuery geoPolygonQuery, String... expectedIds) {
    Query query = Query.newBuilder().setGeoPointQuery(geoPolygonQuery).build();
    SearchResponse response = doQuery(query, "doc_id");
    List<String> idList = Arrays.asList(expectedIds);
    assertEquals(idList.size(), response.getHitsCount());
    for (SearchResponse.Hit hit : response.getHitsList()) {
      assertTrue(idList.contains(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue()));
    }
  }

  // Builds a simple rectangular GeoJSON polygon from (lat1,lon1) to (lat2,lon2)
  private String buildRectPolygon(double lat1, double lon1, double lat2, double lon2) {
    Map<String, Object> doc = new HashMap<>();
    doc.put("type", "Polygon");
    List<List<Double>> ring = new ArrayList<>();
    ring.add(List.of(lon1, lat1));
    ring.add(List.of(lon2, lat1));
    ring.add(List.of(lon2, lat2));
    ring.add(List.of(lon1, lat2));
    ring.add(List.of(lon1, lat1));
    doc.put("coordinates", List.of(ring));
    return GSON.toJson(doc);
  }

  private AddDocumentRequest buildPolygonDoc(String name, String id, String polygonJson) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(name)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(id).build())
        .putFields("polygon", MultiValuedField.newBuilder().addValue(polygonJson).build())
        .build();
  }

  @Test
  public void testGeoRadiusQuery() {
    // Query centered at (0.5, 100.5) with 100km radius — should intersect doc "1"
    GeoRadiusQuery nearDoc1 =
        GeoRadiusQuery.newBuilder()
            .setField("polygon")
            .setCenter(LatLng.newBuilder().setLatitude(0.5).setLongitude(100.5).build())
            .setRadius("100 km")
            .build();
    queryAndVerifyGeoRadiusIds(nearDoc1, "1");

    // Query centered at (40.5, -74.5) with 100km radius — should intersect doc "2"
    GeoRadiusQuery nearDoc2 =
        GeoRadiusQuery.newBuilder()
            .setField("polygon")
            .setCenter(LatLng.newBuilder().setLatitude(40.5).setLongitude(-74.5).build())
            .setRadius("100 km")
            .build();
    queryAndVerifyGeoRadiusIds(nearDoc2, "2");
  }

  @Test
  public void testGeoRadiusQueryNoIntersection() {
    // Query centered over the Pacific Ocean, far from the test polygon
    GeoRadiusQuery noMatch =
        GeoRadiusQuery.newBuilder()
            .setField("polygon")
            .setCenter(LatLng.newBuilder().setLatitude(0.0).setLongitude(-150.0).build())
            .setRadius("100 km")
            .build();
    queryAndVerifyGeoRadiusIds(noMatch);
  }

  @Test
  public void testGeoRadiusQueryPartialOverlap() {
    // Query circle centered just outside the polygon's east edge (lon=101.1) but large enough
    // to reach back into the polygon (which extends to lon=101.0), verifying INTERSECTS semantics.
    GeoRadiusQuery partialOverlap =
        GeoRadiusQuery.newBuilder()
            .setField("polygon")
            .setCenter(LatLng.newBuilder().setLatitude(0.5).setLongitude(101.1).build())
            .setRadius("50 km")
            .build();
    queryAndVerifyGeoRadiusIds(partialOverlap, "1");
  }

  @Test
  public void testGeoBoundingBoxQueryOnPolygon() {
    // Bounding box that overlaps doc "1" (lat 0-1, lon 100-101)
    GeoBoundingBoxQuery boxForDoc1 =
        GeoBoundingBoxQuery.newBuilder()
            .setField("polygon")
            .setTopLeft(LatLng.newBuilder().setLatitude(2.0).setLongitude(99.0).build())
            .setBottomRight(LatLng.newBuilder().setLatitude(-1.0).setLongitude(102.0).build())
            .build();
    Query q1 = Query.newBuilder().setGeoBoundingBoxQuery(boxForDoc1).build();
    SearchResponse r1 = doQuery(q1, "doc_id");
    assertEquals(1, r1.getHitsCount());
    assertEquals("1", r1.getHits(0).getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());

    // Bounding box that does not overlap either polygon
    GeoBoundingBoxQuery noOverlapBox =
        GeoBoundingBoxQuery.newBuilder()
            .setField("polygon")
            .setTopLeft(LatLng.newBuilder().setLatitude(50.0).setLongitude(50.0).build())
            .setBottomRight(LatLng.newBuilder().setLatitude(45.0).setLongitude(60.0).build())
            .build();
    Query qNone = Query.newBuilder().setGeoBoundingBoxQuery(noOverlapBox).build();
    SearchResponse rNone = doQuery(qNone, "doc_id");
    assertEquals(0, rNone.getHitsCount());
  }

  @Test
  public void testGeoPolygonQueryOnPolygon() {
    // Query polygon that intersects doc "1"
    Polygon queryPolygon =
        Polygon.newBuilder()
            .addPoints(LatLng.newBuilder().setLatitude(2.0).setLongitude(99.0).build())
            .addPoints(LatLng.newBuilder().setLatitude(2.0).setLongitude(102.0).build())
            .addPoints(LatLng.newBuilder().setLatitude(-1.0).setLongitude(102.0).build())
            .addPoints(LatLng.newBuilder().setLatitude(-1.0).setLongitude(99.0).build())
            .build();
    GeoPolygonQuery geoPolygonQuery =
        GeoPolygonQuery.newBuilder().setField("polygon").addPolygons(queryPolygon).build();
    Query q = Query.newBuilder().setGeoPolygonQuery(geoPolygonQuery).build();
    SearchResponse r = doQuery(q, "doc_id");
    assertEquals(1, r.getHitsCount());
    assertEquals("1", r.getHits(0).getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue());
  }

  @Test
  public void testGeoRadiusQueryNotSearchable() {
    // "doc_id" is ATOM type, not GeoQueryable — should throw
    GeoRadiusQuery query =
        GeoRadiusQuery.newBuilder()
            .setField("doc_id")
            .setCenter(LatLng.newBuilder().setLatitude(0.5).setLongitude(100.5).build())
            .setRadius("100 km")
            .build();
    try {
      doQuery(Query.newBuilder().setGeoRadiusQuery(query).build(), "doc_id");
      fail("Expected exception");
    } catch (io.grpc.StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("does not support GeoRadiusQuery"));
    }
  }

  private void queryAndVerifyGeoRadiusIds(GeoRadiusQuery geoRadiusQuery, String... expectedIds) {
    Query query = Query.newBuilder().setGeoRadiusQuery(geoRadiusQuery).build();
    SearchResponse response = doQuery(query, "doc_id");
    List<String> idList = Arrays.asList(expectedIds);
    assertEquals(idList.size(), response.getHitsCount());
    for (SearchResponse.Hit hit : response.getHitsList()) {
      assertTrue(idList.contains(hit.getFieldsOrThrow("doc_id").getFieldValue(0).getTextValue()));
    }
  }

  @Test
  public void testCreateUpdatedFieldDef() {
    PolygonfieldDef fieldDef =
        createFieldDef(Field.newBuilder().setName("field").setStoreDocValues(true).build());
    FieldDef updatedField =
        fieldDef.createUpdatedFieldDef(
            "field",
            Field.newBuilder().setStoreDocValues(false).build(),
            mock(FieldDefCreator.FieldDefCreatorContext.class));
    assertTrue(updatedField instanceof PolygonfieldDef);
    PolygonfieldDef updatedFieldDef = (PolygonfieldDef) updatedField;

    assertNotSame(fieldDef, updatedFieldDef);
    assertEquals("field", updatedFieldDef.getName());
    assertTrue(fieldDef.hasDocValues());
    assertFalse(updatedFieldDef.hasDocValues());
  }

  private static LatLng latLng(double lat, double lon) {
    return LatLng.newBuilder().setLatitude(lat).setLongitude(lon).build();
  }

  private PolygonfieldDef searchableFieldDef() {
    return createFieldDef(Field.newBuilder().setName("test_field").setSearch(true).build());
  }

  private PolygonfieldDef nonSearchableFieldDef() {
    return createFieldDef(
        Field.newBuilder().setName("test_field").setSearch(false).setStore(true).build());
  }

  // open square polygon, lat 0-1, lon 100-101
  private static Polygon openSquare() {
    return Polygon.newBuilder()
        .addPoints(latLng(0, 100))
        .addPoints(latLng(0, 101))
        .addPoints(latLng(1, 101))
        .addPoints(latLng(1, 100))
        .build();
  }

  private static org.apache.lucene.geo.Polygon luceneSquare(
      org.apache.lucene.geo.Polygon... holes) {
    return new org.apache.lucene.geo.Polygon(
        new double[] {0, 0, 1, 1, 0}, new double[] {100, 101, 101, 100, 100}, holes);
  }

  private static GeoPolygonQuery polygonQuery(Polygon... polygons) {
    return GeoPolygonQuery.newBuilder()
        .setField("test_field")
        .addAllPolygons(Arrays.asList(polygons))
        .build();
  }

  @Test
  public void testGetType() {
    assertEquals("POLYGON", searchableFieldDef().getType());
  }

  @Test
  public void testAnalyzerNotAllowed() {
    Analyzer analyzer = Analyzer.newBuilder().setPredefined("standard").build();
    for (Field field :
        List.of(
            Field.newBuilder().setAnalyzer(analyzer).build(),
            Field.newBuilder().setIndexAnalyzer(analyzer).build(),
            Field.newBuilder().setSearchAnalyzer(analyzer).build())) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> createFieldDef(field));
      assertEquals("no analyzer allowed on polygon field", e.getMessage());
    }
  }

  @Test
  public void testParseDocumentField_storedWithDocValues() {
    PolygonfieldDef fieldDef =
        createFieldDef(
            Field.newBuilder().setSearch(true).setStore(true).setStoreDocValues(true).build());
    Document document = new Document();
    String polygonJson = buildRectPolygon(0, 100, 1, 101);
    fieldDef.parseDocumentField(document, List.of(polygonJson), List.of());

    IndexableField[] fields = document.getFields("test_field");
    int shapeFields = 0;
    int storedFields = 0;
    int docValueFields = 0;
    for (IndexableField field : fields) {
      if (field instanceof ShapeField.Triangle) {
        shapeFields++;
      } else if (field instanceof StoredField) {
        storedFields++;
        assertEquals(
            ObjectFieldDef.jsonToStruct(polygonJson),
            fieldDef.getStoredFieldValue(field.storedValue()).getStructValue());
      } else if (field instanceof BinaryDocValuesField) {
        docValueFields++;
      } else {
        fail("Unexpected field: " + field);
      }
    }
    assertEquals(
        LatLonShape.createIndexableFields("test_field", luceneSquare()).length, shapeFields);
    assertEquals(1, storedFields);
    assertEquals(1, docValueFields);
  }

  @Test
  public void testParseDocumentField_multipleValues() {
    PolygonfieldDef fieldDef = searchableFieldDef();
    String polygonJson = buildRectPolygon(0, 100, 1, 101);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                fieldDef.parseDocumentField(
                    new Document(), List.of(polygonJson, polygonJson), List.of()));
    assertEquals("polygon length cannot be more than 1.", e.getMessage());
  }

  @Test
  public void testParseDocumentField_invalidGeoJson() {
    PolygonfieldDef fieldDef = searchableFieldDef();
    RuntimeException e =
        assertThrows(
            RuntimeException.class,
            () -> fieldDef.parseDocumentField(new Document(), List.of("not geojson"), List.of()));
    assertTrue(e.getMessage().startsWith("Invalid geojson not geojson"));
  }

  @Test
  public void testParseDocumentField_multiPolygon() {
    PolygonfieldDef fieldDef = searchableFieldDef();
    String multiPolygon =
        "{\"type\": \"MultiPolygon\", \"coordinates\": ["
            + "[[[100.0, 0.0], [101.0, 0.0], [101.0, 1.0], [100.0, 1.0], [100.0, 0.0]]],"
            + "[[[102.0, 2.0], [103.0, 2.0], [103.0, 3.0], [102.0, 3.0], [102.0, 2.0]]]]}";
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> fieldDef.parseDocumentField(new Document(), List.of(multiPolygon), List.of()));
    assertEquals("Multipolygon not supported", e.getMessage());
  }

  @Test
  public void testGetDocValues_noDocValues() {
    PolygonfieldDef fieldDef = searchableFieldDef();
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> fieldDef.getDocValues(mock(LeafReaderContext.class)));
    assertEquals("Unsupported doc value type NONE for field test_field", e.getMessage());
  }

  @Test
  public void testGeoPolygonQuery_openPolygonIsClosed() {
    assertEquals(
        LatLonShape.newPolygonQuery(
            "test_field", ShapeField.QueryRelation.INTERSECTS, luceneSquare()),
        searchableFieldDef().getGeoPolygonQuery(polygonQuery(openSquare())));
  }

  @Test
  public void testGeoPolygonQuery_explicitlyClosedPolygon() {
    Polygon closed = openSquare().toBuilder().addPoints(latLng(0, 100)).build();
    PolygonfieldDef fieldDef = searchableFieldDef();
    assertEquals(
        fieldDef.getGeoPolygonQuery(polygonQuery(openSquare())),
        fieldDef.getGeoPolygonQuery(polygonQuery(closed)));
  }

  @Test
  public void testGeoPolygonQuery_multiplePolygons() {
    Polygon other =
        Polygon.newBuilder()
            .addPoints(latLng(40, -75))
            .addPoints(latLng(40, -74))
            .addPoints(latLng(41, -74))
            .build();
    org.apache.lucene.geo.Polygon luceneOther =
        new org.apache.lucene.geo.Polygon(
            new double[] {40, 40, 41, 40}, new double[] {-75, -74, -74, -75});
    assertEquals(
        LatLonShape.newPolygonQuery(
            "test_field", ShapeField.QueryRelation.INTERSECTS, luceneSquare(), luceneOther),
        searchableFieldDef().getGeoPolygonQuery(polygonQuery(openSquare(), other)));
  }

  @Test
  public void testGeoPolygonQuery_withHole() {
    Polygon hole =
        Polygon.newBuilder()
            .addPoints(latLng(0.25, 100.25))
            .addPoints(latLng(0.25, 100.75))
            .addPoints(latLng(0.75, 100.75))
            .addPoints(latLng(0.75, 100.25))
            .build();
    Polygon withHole = openSquare().toBuilder().addHoles(hole).build();
    org.apache.lucene.geo.Polygon luceneHole =
        new org.apache.lucene.geo.Polygon(
            new double[] {0.25, 0.25, 0.75, 0.75, 0.25},
            new double[] {100.25, 100.75, 100.75, 100.25, 100.25});
    assertEquals(
        LatLonShape.newPolygonQuery(
            "test_field", ShapeField.QueryRelation.INTERSECTS, luceneSquare(luceneHole)),
        searchableFieldDef().getGeoPolygonQuery(polygonQuery(withHole)));
  }

  @Test
  public void testGeoPolygonQuery_holeExcludesIndexedPolygon() {
    // query polygon surrounds doc "1" (lat 0-1, lon 100-101), but doc "1" lies entirely in the hole
    Polygon hole =
        Polygon.newBuilder()
            .addPoints(latLng(-0.5, 99.5))
            .addPoints(latLng(-0.5, 101.5))
            .addPoints(latLng(1.5, 101.5))
            .addPoints(latLng(1.5, 99.5))
            .build();
    Polygon queryPolygon =
        Polygon.newBuilder()
            .addPoints(latLng(2.0, 99.0))
            .addPoints(latLng(2.0, 102.0))
            .addPoints(latLng(-1.0, 102.0))
            .addPoints(latLng(-1.0, 99.0))
            .addHoles(hole)
            .build();
    GeoPolygonQuery geoPolygonQuery =
        GeoPolygonQuery.newBuilder().setField("polygon").addPolygons(queryPolygon).build();
    SearchResponse response =
        doQuery(Query.newBuilder().setGeoPolygonQuery(geoPolygonQuery).build(), "doc_id");
    assertEquals(0, response.getHitsCount());
  }

  @Test
  public void testGeoPolygonQuery_tooFewPoints() {
    Polygon twoPoints =
        Polygon.newBuilder().addPoints(latLng(0, 100)).addPoints(latLng(1, 101)).build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> searchableFieldDef().getGeoPolygonQuery(polygonQuery(twoPoints)));
    assertEquals("Polygon must have at least three points", e.getMessage());
  }

  @Test
  public void testGeoPolygonQuery_closedTooFewPoints() {
    Polygon closedThreePoints =
        Polygon.newBuilder()
            .addPoints(latLng(0, 100))
            .addPoints(latLng(1, 101))
            .addPoints(latLng(0, 100))
            .build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> searchableFieldDef().getGeoPolygonQuery(polygonQuery(closedThreePoints)));
    assertEquals("Closed Polygon must have at least four points", e.getMessage());
  }

  @Test
  public void testGeoPolygonQuery_invalidHole() {
    Polygon withBadHole =
        openSquare().toBuilder()
            .addHoles(Polygon.newBuilder().addPoints(latLng(0.5, 100.5)).build())
            .build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> searchableFieldDef().getGeoPolygonQuery(polygonQuery(withBadHole)));
    assertEquals("Polygon must have at least three points", e.getMessage());
  }

  @Test
  public void testGeoPolygonQuery_noPolygons() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> searchableFieldDef().getGeoPolygonQuery(polygonQuery()));
    assertEquals("GeoPolygonQuery must contain at least one polygon", e.getMessage());
  }

  @Test
  public void testGeoPolygonQuery_notSearchable() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> nonSearchableFieldDef().getGeoPolygonQuery(polygonQuery(openSquare())));
    assertEquals("field test_field is not searchable", e.getMessage());
  }

  @Test
  public void testGeoRadiusQuery_notSearchable() {
    GeoRadiusQuery query =
        GeoRadiusQuery.newBuilder()
            .setField("test_field")
            .setCenter(latLng(0.5, 100.5))
            .setRadius("100 km")
            .build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> nonSearchableFieldDef().getGeoRadiusQuery(query));
    assertEquals("field test_field is not searchable", e.getMessage());
  }

  @Test
  public void testGeoBoundingBoxQuery_notSearchable() {
    GeoBoundingBoxQuery query =
        GeoBoundingBoxQuery.newBuilder()
            .setField("test_field")
            .setTopLeft(latLng(2.0, 99.0))
            .setBottomRight(latLng(-1.0, 102.0))
            .build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> nonSearchableFieldDef().getGeoBoundingBoxQuery(query));
    assertEquals("field test_field is not searchable", e.getMessage());
  }
}
