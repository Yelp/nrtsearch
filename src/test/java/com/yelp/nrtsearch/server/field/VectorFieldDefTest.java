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
package com.yelp.nrtsearch.server.field;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;

import com.google.common.primitives.Floats;
import com.google.protobuf.ByteString;
import com.google.protobuf.Int32Value;
import com.google.type.LatLng;
import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.doc.LoadedDocValues;
import com.yelp.nrtsearch.server.grpc.*;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Diagnostics.VectorDiagnostics;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.FieldValue.Vector;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.query.vector.NrtKnnFloatVectorQuery;
import com.yelp.nrtsearch.server.query.vector.VectorRescoreQuery;
import com.yelp.nrtsearch.test_utils.TestDocumentHelper;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.Set;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager;
import org.apache.lucene.index.ByteVectorValues;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.KnnVectorValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.util.VectorUtil;
import org.junit.Assert;
import org.junit.Test;

public class VectorFieldDefTest extends ServerTestCase {

  private VectorFieldDef.FloatVectorFieldDef createFloatFieldDef(Field field) {
    return new VectorFieldDef.FloatVectorFieldDef(
        "test_field", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
  }

  private VectorFieldDef.ByteVectorFieldDef createByteFieldDef(Field field) {
    return new VectorFieldDef.ByteVectorFieldDef(
        "test_field", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
  }

  public static final String VECTOR_SEARCH_INDEX_NAME = "vector_search_index";
  public static final String NESTED_VECTOR_SEARCH_INDEX_NAME = "nested_vector_search_index";
  private static final String FIELD_NAME = "vector_field";
  private static final String FIELD_TYPE = "VECTOR";
  private static final List<String> VECTOR_FIELD_VALUES =
      Arrays.asList("[1.0, 2.5, 1000.1000]", "[0.1, -2.0, 5.6]");

  @Override
  protected List<String> getIndices() {
    return List.of(DEFAULT_TEST_INDEX, VECTOR_SEARCH_INDEX_NAME, NESTED_VECTOR_SEARCH_INDEX_NAME);
  }

  private Map<String, MultiValuedField> getFieldsMapForOneDocument(String value) {
    Map<String, AddDocumentRequest.MultiValuedField> fieldsMap = new HashMap<>();
    fieldsMap.put(
        FIELD_NAME, AddDocumentRequest.MultiValuedField.newBuilder().addValue(value).build());
    return fieldsMap;
  }

  private List<AddDocumentRequest> buildDocuments(
      String indexName, List<String> vectorFieldValues) {
    List<AddDocumentRequest> documentRequests = new ArrayList<>();
    for (String value : vectorFieldValues) {
      documentRequests.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(indexName)
              .putFields("id", TestDocumentHelper.nextId())
              .putAllFields(getFieldsMapForOneDocument(value))
              .build());
    }
    return documentRequests;
  }

  private void indexVectorSearchDocs() throws Exception {
    IndexWriter writer =
        getGlobalState().getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME).getShard(0).writer;
    // don't want any merges for these tests to verify parallel search
    writer.getConfig().setMergePolicy(NoMergePolicy.INSTANCE);
    getGlobalState()
        .getIndexStateManagerOrThrow(DEFAULT_TEST_INDEX)
        .updateLiveSettings(
            IndexLiveSettings.newBuilder().setSliceMaxSegments(Int32Value.of(1)).build(), false);

    // make testing deterministic
    Random random = new Random(12345678L);
    for (int i = 0; i < 10; ++i) {
      List<AddDocumentRequest> docs = new ArrayList<>();

      for (int j = 0; j < 1000; ++j) {
        docs.add(
            AddDocumentRequest.newBuilder()
                .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                .putFields("id", TestDocumentHelper.nextId())
                .putFields(
                    "vector_l2_norm",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, false))
                        .build())
                .putFields(
                    "vector_cosine",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, false))
                        .build())
                .putFields(
                    "vector_dot",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, true))
                        .build())
                .putFields(
                    "vector_mip",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, true))
                        .build())
                .putFields(
                    "byte_vector_l2_norm",
                    MultiValuedField.newBuilder()
                        .addValue(createByteVectorString(random, 3))
                        .build())
                .putFields(
                    "byte_vector_cosine",
                    MultiValuedField.newBuilder()
                        .addValue(createByteVectorString(random, 3))
                        .build())
                .putFields(
                    "byte_vector_dot",
                    MultiValuedField.newBuilder()
                        .addValue(createByteVectorString(random, 3))
                        .build())
                .putFields(
                    "byte_vector_mip",
                    MultiValuedField.newBuilder()
                        .addValue(createByteVectorString(random, 3))
                        .build())
                .putFields(
                    "binary_quantized_vector",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, false))
                        .build())
                .putFields(
                    "quantized_vector_4",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 4, false))
                        .build())
                .putFields(
                    "quantized_vector_7",
                    MultiValuedField.newBuilder()
                        .addValue(createVectorString(random, 3, false))
                        .build())
                .putFields(
                    "filter", MultiValuedField.newBuilder().addValue("term" + j % 10).build())
                // all docs are in the Boston area
                .putFields(
                    "lat_lon",
                    MultiValuedField.newBuilder()
                        .addValue(String.valueOf(42.35 + (j % 10) * 0.001))
                        .addValue("-71.05")
                        .build())
                .build());
      }

      addDocuments(docs.stream());
      writer.flush();
    }
  }

  private void indexNestedVectorSearchDocs() throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();
    docs.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
            .putFields("id", MultiValuedField.newBuilder().addValue("0").build())
            .putFields("filter_field", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(
                "nested_object",
                MultiValuedField.newBuilder()
                    .addValue(
                        "{\"float_vector\": \"[0.25, 0.5, 0.1]\", \"byte_vector\": \"[-50, -5, 0]\"}")
                    .addValue(
                        "{\"float_vector\": \"[0.2, 0.4, 0.3]\", \"byte_vector\": \"[-8, -10, -1]\"}")
                    .build())
            .build());
    docs.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
            .putFields("id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields("filter_field", MultiValuedField.newBuilder().addValue("2").build())
            .putFields(
                "nested_object",
                MultiValuedField.newBuilder()
                    .addValue(
                        "{\"float_vector\": \"[0.75, 0.9, 0.6]\", \"byte_vector\": \"[50, 5, 0]\"}")
                    .addValue(
                        "{\"float_vector\": \"[0.7, 0.8, 0.9]\", \"byte_vector\": \"[8, 10, 1]\"}")
                    .build())
            .build());
    addDocuments(docs.stream());
  }

  private String createVectorString(Random random, int size, boolean normalize) {
    List<Float> vector = new ArrayList<>();
    for (int i = 0; i < size; ++i) {
      vector.add(random.nextFloat());
    }
    if (normalize) {
      vector = normalizeVector(vector);
    }
    return vector.toString();
  }

  private List<Float> normalizeVector(List<Float> vec) {
    float magnitude = 0;
    for (Float v : vec) {
      magnitude += v * v;
    }
    magnitude = (float) Math.sqrt(magnitude);
    List<Float> normVec = new ArrayList<>(vec.size());
    for (Float v : vec) {
      normVec.add(v / magnitude);
    }
    return normVec;
  }

  private String createByteVectorString(Random random, int size) {
    byte[] vector = new byte[size];
    for (int i = 0; i < size; ++i) {
      vector[i] = (byte) (random.nextInt(256) - 128);
    }
    return Arrays.toString(vector);
  }

  @Override
  public FieldDefRequest getIndexDef(String name) throws IOException {
    if (DEFAULT_TEST_INDEX.equals(name)) {
      return getFieldsFromResourceFile("/field/registerFieldsVector.json");
    } else if (VECTOR_SEARCH_INDEX_NAME.equals(name)) {
      return getFieldsFromResourceFile("/field/registerFieldsVectorSearch.json");
    } else if (NESTED_VECTOR_SEARCH_INDEX_NAME.equals(name)) {
      return getFieldsFromResourceFile("/field/registerFieldsNestedVectorSearch.json");
    }
    throw new IllegalArgumentException("Unknown index name: " + name);
  }

  @Override
  public void initIndex(String name) throws Exception {
    if (DEFAULT_TEST_INDEX.equals(name)) {
      List<AddDocumentRequest> documents = buildDocuments(name, VECTOR_FIELD_VALUES);
      addDocuments(documents.stream());
    } else if (VECTOR_SEARCH_INDEX_NAME.equals(name)) {
      indexVectorSearchDocs();
    } else if (NESTED_VECTOR_SEARCH_INDEX_NAME.equals(name)) {
      indexNestedVectorSearchDocs();
    } else {
      throw new IllegalArgumentException("Unknown index name: " + name);
    }
  }

  public FieldDef getFieldDef(String testIndex, String fieldName) throws IOException {
    return getGrpcServer().getGlobalState().getIndexOrThrow(testIndex).getFieldOrThrow(fieldName);
  }

  @Test
  public void validVectorFieldDefTest() throws IOException {
    FieldDef vectorFieldDef = getFieldDef(DEFAULT_TEST_INDEX, FIELD_NAME);
    assertEquals(FIELD_TYPE, vectorFieldDef.getType());
    assertEquals(FIELD_NAME, vectorFieldDef.getName());

    float[] expectedVector1 = {1.0f, 2.5f, 1000.1000f};
    float[] expectedVector2 = {0.1f, -2.0f, 5.6f};

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .addRetrieveFields(FIELD_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .setQuery(Query.newBuilder().build())
                    .build());
    Vector fieldValue1 =
        searchResponse.getHits(0).getFieldsOrThrow(FIELD_NAME).getFieldValue(0).getVectorValue();
    Vector fieldValue2 =
        searchResponse.getHits(1).getFieldsOrThrow(FIELD_NAME).getFieldValue(0).getVectorValue();
    assertEquals(Floats.asList(expectedVector1), fieldValue1.getValueList());
    assertEquals(Floats.asList(expectedVector2), fieldValue2.getValueList());
  }

  @Test
  public void vectorDimensionMismatchTest() {
    List<String> vectorFields = Arrays.asList("[1.0, 2.5]");
    List<AddDocumentRequest> documents = buildDocuments(DEFAULT_TEST_INDEX, vectorFields);
    Exception exception =
        Assert.assertThrows(RuntimeException.class, () -> addDocuments(documents.stream()));
    assertTrue(
        exception
            .getMessage()
            .contains(
                "The size of the vector data: 2 should match vectorDimensions field property: 3"));
  }

  @Test
  public void vectorFieldMultiValueExceptionTest() {
    List<AddDocumentRequest> documentRequests = new ArrayList<>();
    documentRequests.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("id", TestDocumentHelper.nextId())
            .putFields(
                FIELD_NAME,
                AddDocumentRequest.MultiValuedField.newBuilder()
                    .addAllValue(VECTOR_FIELD_VALUES)
                    .build())
            .build());
    Exception exception =
        Assert.assertThrows(RuntimeException.class, () -> addDocuments(documentRequests.stream()));
    assertTrue(
        exception
            .getMessage()
            .contains("Cannot index multiple values into single value field: vector_field"));
  }

  @Test
  public void parseVectorFieldToFloatArrTest() throws Exception {
    float[] expected = {1.0f, 2.5f, 1000.1000f};

    List<String> vectorFields = Arrays.asList("[1.0, 2.5, 1000.1000]");
    List<AddDocumentRequest> documents = buildDocuments(DEFAULT_TEST_INDEX, vectorFields);
    addDocuments(documents.stream());

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(DEFAULT_TEST_INDEX)
                    .addRetrieveFields(FIELD_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .setQuery(Query.newBuilder().build())
                    .build());
    Vector fieldValue =
        searchResponse.getHits(0).getFieldsOrThrow(FIELD_NAME).getFieldValue(0).getVectorValue();
    assertEquals(Floats.asList(expected), fieldValue.getValueList());
  }

  @Test
  public void parseVectorFieldToFloatArrFailTest() {
    List<String> invalidJsonList = Arrays.asList("[a, b, c]");
    List<AddDocumentRequest> documents = buildDocuments(DEFAULT_TEST_INDEX, invalidJsonList);
    Exception exception =
        Assert.assertThrows(RuntimeException.class, () -> addDocuments(documents.stream()));
    assertTrue(exception.getMessage().contains("For input string: \"a\""));
  }

  @Test
  public void vectorStoreRequestFailTest() {
    Exception exception =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                getGrpcServer()
                    .getBlockingStub()
                    .updateFields(
                        FieldDefRequest.newBuilder()
                            .setIndexName(DEFAULT_TEST_INDEX)
                            .addField(
                                Field.newBuilder()
                                    .setName("vector_field_store")
                                    .setType(FieldType.VECTOR)
                                    .setStoreDocValues(true)
                                    .setStore(true)
                                    .build())
                            .build()));
    assertTrue(exception.getMessage().contains("Vector fields cannot be stored"));
  }

  @Test
  public void vectorMultiValueRequestFailTest() {
    Exception exception =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                getGrpcServer()
                    .getBlockingStub()
                    .updateFields(
                        FieldDefRequest.newBuilder()
                            .setIndexName(DEFAULT_TEST_INDEX)
                            .addField(
                                Field.newBuilder()
                                    .setName("vector_field_multi_value")
                                    .setType(FieldType.VECTOR)
                                    .setStoreDocValues(true)
                                    .setMultiValued(true)
                                    .build())
                            .build()));
    assertTrue(exception.getMessage().contains("Vector fields cannot be multivalued"));
  }

  @Test
  public void vectorInvalidDimensionRequestFailTest() {
    Exception exception =
        Assert.assertThrows(
            RuntimeException.class,
            () ->
                getGrpcServer()
                    .getBlockingStub()
                    .updateFields(
                        FieldDefRequest.newBuilder()
                            .setIndexName(DEFAULT_TEST_INDEX)
                            .addField(
                                Field.newBuilder()
                                    .setName("vector_field_missing_dimensions")
                                    .setType(FieldType.VECTOR)
                                    .setStoreDocValues(true)
                                    .build())
                            .build()));
    assertTrue(exception.getMessage().contains("Vector dimension should be > 0"));
  }

  @Test
  public void testVectorSearch_l2_norm() {
    singleVectorQueryAndVerify(
        "vector_l2_norm", List.of(0.25f, 0.5f, 0.75f), VectorSimilarityFunction.EUCLIDEAN, 1.0f);
  }

  @Test
  public void testVectorSearch_cosine() {
    singleVectorQueryAndVerify(
        "vector_cosine", List.of(0.25f, 0.5f, 0.75f), VectorSimilarityFunction.COSINE, 1.0f);
  }

  @Test
  public void testVectorSearch_normCosine() {
    singleNormCosineQueryAndVerify(List.of(0.25f, 0.5f, 0.75f), 1.0f);
  }

  @Test
  public void testVectorSearch_normCosineDV() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields("vector_cosine")
                    .addRetrieveFields("vector_cosine.normalized_doc_values")
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("vector_cosine.normalized_doc_values")
                            .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(5, response.getHitsCount());
    for (Hit hit : response.getHitsList()) {
      float[] vector =
          floatListToArray(
              hit.getFieldsOrThrow("vector_cosine")
                  .getFieldValue(0)
                  .getVectorValue()
                  .getValueList());
      float[] vectorDV =
          floatListToArray(
              hit.getFieldsOrThrow("vector_cosine.normalized_doc_values")
                  .getFieldValue(0)
                  .getVectorValue()
                  .getValueList());
      assertArrayEquals(vector, vectorDV, 0.0001f);
    }
  }

  @Test
  public void testVectorSearch_dot() {
    singleVectorQueryAndVerify(
        "vector_dot",
        normalizeVector(List.of(0.25f, 0.5f, 0.75f)),
        VectorSimilarityFunction.DOT_PRODUCT,
        1.0f);
  }

  @Test
  public void testVectorSearch_mip() {
    singleVectorQueryAndVerify(
        "vector_mip",
        List.of(0.25f, 0.5f, 0.75f),
        VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT,
        1.0f);
  }

  @Test
  public void testByteVectorSearch_l2_norm() {
    singleByteVectorQueryAndVerify(
        "byte_vector_l2_norm", new byte[] {-50, 5, 100}, VectorSimilarityFunction.EUCLIDEAN, 1.0f);
  }

  @Test
  public void testByteVectorSearch_cosine() {
    singleByteVectorQueryAndVerify(
        "byte_vector_cosine", new byte[] {-50, 5, 100}, VectorSimilarityFunction.COSINE, 1.0f);
  }

  @Test
  public void testByteVectorSearch_dot() {
    singleByteVectorQueryAndVerify(
        "byte_vector_dot", new byte[] {-50, 5, 100}, VectorSimilarityFunction.DOT_PRODUCT, 1.0f);
  }

  @Test
  public void testByteVectorSearch_mip() {
    singleByteVectorQueryAndVerify(
        "byte_vector_mip",
        new byte[] {-50, 5, 100},
        VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT,
        1.0f);
  }

  @Test
  public void testQuantizedVectorSearch_4() {
    singleVectorQueryAndVerify(
        "quantized_vector_4",
        List.of(0.25f, 0.5f, 0.75f, 0.1f),
        VectorSimilarityFunction.COSINE,
        1.0f,
        0.01);
  }

  @Test
  public void testQuantizedVectorSearch_7() {
    singleVectorQueryAndVerify(
        "quantized_vector_7",
        List.of(0.25f, 0.5f, 0.75f),
        VectorSimilarityFunction.COSINE,
        1.0f,
        0.001);
  }

  @Test
  public void testQuantizedVectorSearch_7_normCosine() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    singleVectorQueryAndVerify(
        "quantized_vector_7.normalized", queryVector, VectorSimilarityFunction.COSINE, 1.0f, 0.001);
    float magnitude = (float) Math.sqrt(0.25f * 0.25f + 0.5f * 0.5f + 0.75f * 0.75f);
    List<Float> normalizedQueryVector = new ArrayList<>();
    for (Float v : queryVector) {
      normalizedQueryVector.add(v / magnitude);
    }
    singleVectorQueryAndVerify(
        "quantized_vector_7.normalized",
        normalizedQueryVector,
        VectorSimilarityFunction.DOT_PRODUCT,
        1.0f,
        0.001);
  }

  @Test
  public void testBinaryQuantizedVectorSearch() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    singleVectorQueryAndVerify(
        "binary_quantized_vector", queryVector, VectorSimilarityFunction.COSINE, 1.0f, 0.05);
  }

  @Test
  public void testVectorSearch_boost() {
    singleVectorQueryAndVerify(
        "vector_l2_norm", List.of(0.25f, 0.5f, 0.75f), VectorSimilarityFunction.EUCLIDEAN, 2.0f);
  }

  @Test
  public void testByteVectorSearch_boost() {
    singleByteVectorQueryAndVerify(
        "byte_vector_l2_norm", new byte[] {-50, 5, 100}, VectorSimilarityFunction.EUCLIDEAN, 2.0f);
  }

  @Test
  public void testVectorSearch_default_boost() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.0001);
  }

  @Test
  public void testVectorSearch_index_value_loading() {
    singleVectorQueryAndVerify(
        "vector_l2_norm.no_doc_values",
        List.of(0.25f, 0.5f, 0.75f),
        VectorSimilarityFunction.EUCLIDEAN,
        1.0f);
  }

  @Test
  public void testByteVectorSearch_index_value_loading() {
    singleByteVectorQueryAndVerify(
        "byte_vector_l2_norm.no_doc_values",
        new byte[] {-50, 5, 100},
        VectorSimilarityFunction.EUCLIDEAN,
        1.0f);
  }

  @Test
  public void testVectorSearch_index_value_no_data() {
    String field = "vector_no_data";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setTopHits(3)
                    .build());
    assertEquals(3, searchResponse.getHitsCount());
    assertEquals(0, searchResponse.getHits(0).getFieldsOrThrow(field).getFieldValueCount());
    assertEquals(0, searchResponse.getHits(1).getFieldsOrThrow(field).getFieldValueCount());
    assertEquals(0, searchResponse.getHits(2).getFieldsOrThrow(field).getFieldValueCount());
  }

  @Test
  public void testByteVectorSearch_index_value_no_data() {
    String field = "byte_vector_no_data";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setTopHits(3)
                    .build());
    assertEquals(3, searchResponse.getHitsCount());
    assertEquals(0, searchResponse.getHits(0).getFieldsOrThrow(field).getFieldValueCount());
    assertEquals(0, searchResponse.getHits(1).getFieldsOrThrow(field).getFieldValueCount());
    assertEquals(0, searchResponse.getHits(2).getFieldsOrThrow(field).getFieldValueCount());
  }

  @Test
  public void testVectorSearch_start_hit() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(2)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(3, searchResponse.getHitsCount());
  }

  @Test
  public void testVectorSearch_top_hits() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(4)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(4, searchResponse.getHitsCount());
  }

  @Test
  public void testVectorSearch_filter() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .addRetrieveFields("filter")
                    .setStartHit(0)
                    .setTopHits(20)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(20)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter")
                                            .setTextValue("term2")
                                            .build())
                                    .build())
                            .build())
                    .build());
    assertEquals(20, searchResponse.getHitsCount());
    for (Hit hit : searchResponse.getHitsList()) {
      assertEquals("term2", hit.getFieldsOrThrow("filter").getFieldValue(0).getTextValue());
    }
  }

  @Test
  public void testVectorSearch_filterAcorn() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .addRetrieveFields("filter")
                    .setStartHit(0)
                    .setTopHits(20)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(20)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter")
                                            .setTextValue("term2")
                                            .build())
                                    .build())
                            .setFilterStrategy(KnnQuery.FilterStrategy.ACORN)
                            .build())
                    .build());
    assertEquals(20, searchResponse.getHitsCount());
    for (Hit hit : searchResponse.getHitsList()) {
      assertEquals("term2", hit.getFieldsOrThrow("filter").getFieldValue(0).getTextValue());
    }
  }

  private SearchResponse geoBoxFilterVectorSearch(
      KnnQuery.Builder knnQueryBuilder, LatLng topLeft, LatLng bottomRight) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                .setStartHit(0)
                .setTopHits(10)
                .addKnn(
                    knnQueryBuilder
                        .setNumCandidates(10)
                        .setK(10)
                        .setFilter(
                            Query.newBuilder()
                                .setGeoBoundingBoxQuery(
                                    GeoBoundingBoxQuery.newBuilder()
                                        .setField("lat_lon")
                                        .setTopLeft(topLeft)
                                        .setBottomRight(bottomRight)
                                        .build())
                                .build())
                        .build())
                .build());
  }

  private static LatLng latLng(double lat, double lon) {
    return LatLng.newBuilder().setLatitude(lat).setLongitude(lon).build();
  }

  private void assertNoVectorHits(SearchResponse searchResponse) {
    assertEquals(0, searchResponse.getHitsCount());
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertEquals(0, vectorDiagnostics.getTotalHits().getValue());
    assertEquals(
        com.yelp.nrtsearch.server.grpc.TotalHits.Relation.EQUAL_TO,
        vectorDiagnostics.getTotalHits().getRelation());
  }

  @Test
  public void testVectorSearch_geoBoxFilterNoMatches() {
    // Box in the Arctic, outside the range of all indexed points, so the filter rewrites to
    // MatchNoDocsQuery
    assertNoVectorHits(
        geoBoxFilterVectorSearch(
            KnnQuery.newBuilder()
                .setField("vector_cosine")
                .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f)),
            latLng(82.9604965954353, -72.51178545089641),
            latLng(82.66554224552333, -71.9024593372486)));
  }

  @Test
  public void testByteVectorSearch_geoBoxFilterNoMatches() {
    assertNoVectorHits(
        geoBoxFilterVectorSearch(
            KnnQuery.newBuilder()
                .setField("byte_vector_cosine")
                .setQueryByteVector(ByteString.copyFrom(new byte[] {10, -20, 30})),
            latLng(82.9604965954353, -72.51178545089641),
            latLng(82.66554224552333, -71.9024593372486)));
  }

  @Test
  public void testVectorSearch_geoBoxFilterMatches() {
    SearchResponse searchResponse =
        geoBoxFilterVectorSearch(
            KnnQuery.newBuilder()
                .setField("vector_cosine")
                .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f)),
            latLng(42.40, -71.15),
            latLng(42.30, -70.95));
    assertEquals(10, searchResponse.getHitsCount());
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getTotalHits().getValue() > 0);
  }

  @Test
  public void testMultipleVectorSearch() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields("vector_cosine")
                    .addRetrieveFields("vector_l2_norm")
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("vector_cosine")
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(2)
                            .setBoost(5)
                            .build())
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("vector_l2_norm")
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertTrue(searchResponse.getHitsCount() >= 5);
    assertTrue(searchResponse.getHits(0).getScore() > 1.0);
    assertTrue(searchResponse.getHits(1).getScore() > 1.0);
    assertTrue(searchResponse.getHits(2).getScore() <= 1.0);
    assertEquals(2, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
  }

  @Test
  public void testHybridVectorSearch() {
    List<Float> queryVector = List.of(0.05f, 0.5f, 0.75f);
    String field = "vector_cosine";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .addRetrieveFields("filter")
                    .setStartHit(0)
                    .setTopHits(30)
                    .setQuery(
                        Query.newBuilder()
                            .setTermQuery(
                                TermQuery.newBuilder()
                                    .setField("filter")
                                    .setTextValue("term1")
                                    .build())
                            .build())
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(30)
                            .setK(15)
                            .setBoost(50)
                            .build())
                    .build());
    assertEquals(30, searchResponse.getHitsCount());
    // hits with vector component
    float[] queryVectorArray = floatListToArray(queryVector);
    Set<String> terms = new HashSet<>();
    for (int i = 0; i < 15; ++i) {
      Hit hit = searchResponse.getHits(i);
      String term = hit.getFieldsOrThrow("filter").getFieldValue(0).getTextValue();
      terms.add(term);
      float similarity =
          VectorSimilarityFunction.COSINE.compare(
                  queryVectorArray,
                  floatListToArray(
                      hit.getFieldsOrThrow(field).getFieldValue(0).getVectorValue().getValueList()))
              * 50.0f;
      if ("term1".equals(term)) {
        // vector + query score
        assertTrue(hit.getScore() > similarity + 0.0001);
      } else {
        // only vector score
        assertEquals(similarity, hit.getScore(), 0.0001);
      }
    }
    assertTrue(terms.size() > 1);
    assertTrue(terms.contains("term1"));

    // just query component
    for (int i = 15; i < 30; ++i) {
      Hit hit = searchResponse.getHits(i);
      assertTrue(hit.getScore() < 10.0);
      String term = hit.getFieldsOrThrow("filter").getFieldValue(0).getTextValue();
      assertEquals("term1", term);
    }
  }

  private void singleVectorQueryAndVerify(
      String field,
      List<Float> queryVector,
      VectorSimilarityFunction similarityFunction,
      float boost) {
    singleVectorQueryAndVerify(field, queryVector, similarityFunction, boost, 0.0001);
  }

  private void singleNormCosineQueryAndVerify(List<Float> queryVector, float boost) {
    singleNormCosineQueryAndVerify(queryVector, boost, 0.0001);
  }

  private void singleVectorQueryAndVerify(
      String field,
      List<Float> queryVector,
      VectorSimilarityFunction similarityFunction,
      float boost,
      double delta) {
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .setBoost(boost)
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertTrue(vectorDiagnostics.getTotalHits().getValue() > 0);
    verifyHitsSimilarity(field, queryVector, searchResponse, similarityFunction, boost, delta);
  }

  private void singleNormCosineQueryAndVerify(List<Float> queryVector, float boost, double delta) {
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields("vector_cosine")
                    .addRetrieveFields("vector_cosine.normalized")
                    .addRetrieveFields("vector_cosine.normalized._magnitude")
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("vector_cosine.normalized")
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .setBoost(boost)
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertTrue(vectorDiagnostics.getTotalHits().getValue() > 0);
    verifyHitsNormCosine(queryVector, searchResponse, boost, delta);
  }

  private void verifyHitsSimilarity(
      String field,
      List<Float> queryVector,
      SearchResponse response,
      VectorSimilarityFunction similarityFunction,
      float boost,
      double delta) {
    float[] queryVectorArray = floatListToArray(queryVector);
    for (Hit hit : response.getHitsList()) {
      float similarity =
          similarityFunction.compare(
                  queryVectorArray,
                  floatListToArray(
                      hit.getFieldsOrThrow(field).getFieldValue(0).getVectorValue().getValueList()))
              * boost;
      assertEquals(similarity, hit.getScore(), delta);
    }
  }

  private void verifyHitsNormCosine(
      List<Float> queryVector, SearchResponse response, float boost, double delta) {
    float[] queryVectorArray = floatListToArray(queryVector);
    VectorUtil.l2normalize(queryVectorArray);
    for (Hit hit : response.getHitsList()) {
      float[] vector =
          floatListToArray(
              hit.getFieldsOrThrow("vector_cosine.normalized")
                  .getFieldValue(0)
                  .getVectorValue()
                  .getValueList());
      assertTrue(VectorUtil.isUnitVector(vector));
      float similarity =
          VectorSimilarityFunction.DOT_PRODUCT.compare(queryVectorArray, vector) * boost;
      assertEquals(similarity, hit.getScore(), delta);

      float[] nonNormalizedVector =
          floatListToArray(
              hit.getFieldsOrThrow("vector_cosine")
                  .getFieldValue(0)
                  .getVectorValue()
                  .getValueList());
      float magnitude =
          hit.getFieldsOrThrow("vector_cosine.normalized._magnitude")
              .getFieldValue(0)
              .getFloatValue();
      for (int i = 0; i < vector.length; i++) {
        vector[i] *= magnitude;
      }
      assertArrayEquals(nonNormalizedVector, vector, (float) delta);
    }
  }

  private float[] floatListToArray(List<Float> list) {
    float[] array = new float[list.size()];
    for (int i = 0; i < list.size(); ++i) {
      array[i] = list.get(i);
    }
    return array;
  }

  private void singleByteVectorQueryAndVerify(
      String field, byte[] queryVector, VectorSimilarityFunction similarityFunction, float boost) {
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .setQueryByteVector(ByteString.copyFrom(queryVector))
                            .setNumCandidates(10)
                            .setK(5)
                            .setBoost(boost)
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertTrue(vectorDiagnostics.getTotalHits().getValue() > 0);
    verifyByteHitsSimilarity(field, queryVector, searchResponse, similarityFunction, boost);
  }

  private void verifyByteHitsSimilarity(
      String field,
      byte[] queryVector,
      SearchResponse response,
      VectorSimilarityFunction similarityFunction,
      float boost) {
    for (Hit hit : response.getHitsList()) {
      float similarity =
          similarityFunction.compare(
                  queryVector,
                  hit.getFieldsOrThrow(field)
                      .getFieldValue(0)
                      .getVectorValue()
                      .getBytesValue()
                      .toByteArray())
              * boost;
      assertEquals(similarity, hit.getScore(), 0.0001);
    }
  }

  @Test
  public void testVectorFormat_none() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .build();
    VectorFieldDef<?> vectorFieldDef =
        VectorFieldDef.createField(
            "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertNotNull(format);
    assertEquals(
        "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, maxConn=16, beamWidth=100, tinySegmentsThreshold=100, flatVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer()))",
        format.toString());
  }

  @Test
  public void testVectorFormat_set_m() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder().setType("hnsw").setHnswM(5).build())
            .build();
    VectorFieldDef<?> vectorFieldDef =
        VectorFieldDef.createField(
            "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertNotNull(format);
    assertEquals(
        "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, maxConn=5, beamWidth=100, tinySegmentsThreshold=100, flatVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer()))",
        format.toString());
  }

  @Test
  public void testVectorFormat_set_ef_construction() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder()
                    .setType("hnsw")
                    .setHnswEfConstruction(50)
                    .build())
            .build();
    VectorFieldDef<?> vectorFieldDef =
        VectorFieldDef.createField(
            "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertNotNull(format);
    assertEquals(
        "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, maxConn=16, beamWidth=50, tinySegmentsThreshold=100, flatVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer()))",
        format.toString());
  }

  @Test
  public void testVectorFormat_invalid_type() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(VectorIndexingOptions.newBuilder().setType("invalid").build())
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertTrue(
          e.getMessage()
              .startsWith("Unexpected vector search type \"invalid\", expected one of: ["));
    }
  }

  @Test
  public void testVectorFormat_invalid_similarity() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("invalid")
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertTrue(
          e.getMessage()
              .startsWith("Unexpected vector similarity \"invalid\", expected one of: ["));
    }
  }

  @Test
  public void testMaxDocValueDimensions() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setVectorDimensions(4097)
            .setStoreDocValues(true)
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Vector dimension must be <= 4096", e.getMessage());
    }
  }

  @Test
  public void testMaxSearchDimensions() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setVectorDimensions(4097)
            .setSearch(true)
            .setVectorSimilarity("cosine")
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Vector dimension must be <= 4096", e.getMessage());
    }
  }

  @Test
  public void testVectorFormat_invalidNormCosineByte() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("normalized_cosine")
            .setVectorElementType(VectorElementType.VECTOR_ELEMENT_BYTE)
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals(
          "Normalized cosine similarity is not supported for byte vectors", e.getMessage());
    }
  }

  @Test
  public void testValidateVector_nan() throws IOException {
    VectorFieldDef.FloatVectorFieldDef vectorFieldDef = getCosineField();
    try {
      vectorFieldDef.validateVectorForSearch(new float[] {1.0f, Float.NaN, 1.0f});
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("non-finite value at vector[1]=NaN", e.getMessage());
    }
  }

  @Test
  public void testValidateVector_inf() throws IOException {
    VectorFieldDef.FloatVectorFieldDef vectorFieldDef = getCosineField();
    try {
      vectorFieldDef.validateVectorForSearch(new float[] {1.0f, Float.POSITIVE_INFINITY, 1.0f});
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("non-finite value at vector[1]=Infinity", e.getMessage());
    }
  }

  @Test
  public void testValidateVector_zero_magnitude() throws IOException {
    VectorFieldDef.FloatVectorFieldDef vectorFieldDef = getL2Field();
    vectorFieldDef.validateVectorForSearch(new float[] {0.0f, 0.0f, 0.0f});

    vectorFieldDef = getCosineField();
    try {
      vectorFieldDef.validateVectorForSearch(new float[] {0.0f, 0.0f, 0.0f});
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Vector magnitude cannot be 0 when using cosine similarity", e.getMessage());
    }
  }

  @Test
  public void testValidateByteVector_zero_magnitude() throws IOException {
    VectorFieldDef.ByteVectorFieldDef vectorFieldDef = getL2ByteField();
    vectorFieldDef.validateVectorForSearch(new byte[] {0, 0, 0});

    vectorFieldDef = getCosineByteField();
    try {
      vectorFieldDef.validateVectorForSearch(new byte[] {0, 0, 0});
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Vector magnitude cannot be 0 when using cosine similarity", e.getMessage());
    }
  }

  @Test
  public void testValidateVector_not_normalized() throws IOException {
    VectorFieldDef.FloatVectorFieldDef vectorFieldDef = getDotField();
    try {
      vectorFieldDef.validateVectorForSearch(new float[] {1.0f, 1.0f, 1.0f});
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Vector must be normalized when using dot product similarity", e.getMessage());
    }
  }

  private VectorFieldDef.FloatVectorFieldDef getCosineField() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("vector_cosine");
  }

  private VectorFieldDef.FloatVectorFieldDef getNormCosineField() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("vector_cosine.normalized");
  }

  private VectorFieldDef.FloatVectorFieldDef getL2Field() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("vector_l2_norm");
  }

  private VectorFieldDef.FloatVectorFieldDef getDotField() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("vector_dot");
  }

  private VectorFieldDef.ByteVectorFieldDef getCosineByteField() throws IOException {
    return (VectorFieldDef.ByteVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("byte_vector_cosine");
  }

  private VectorFieldDef.ByteVectorFieldDef getL2ByteField() throws IOException {
    return (VectorFieldDef.ByteVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("byte_vector_l2_norm");
  }

  private VectorFieldDef.FloatVectorFieldDef getQuantizedField() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("quantized_vector_7");
  }

  private VectorFieldDef.FloatVectorFieldDef getBinaryQuantizedField() throws IOException {
    return (VectorFieldDef.FloatVectorFieldDef)
        getGrpcServer()
            .getGlobalState()
            .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
            .getFieldOrThrow("binary_quantized_vector");
  }

  @Test
  public void testFieldNotExist() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("non_existent_field")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(10)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("field \"non_existent_field\" is unknown"));
    }
  }

  @Test
  public void testFieldNotVector() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("filter")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(10)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Field does not support vector search: filter"));
    }
  }

  @Test
  public void testFieldNotSearchable() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("vector_not_search")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(10)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Vector field is not searchable: vector_not_search"));
    }
  }

  @Test
  public void testInvalidVectorSize() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("vector_l2_norm")
                          .addAllQueryVector(List.of(0.25f, 0.5f))
                          .setNumCandidates(10)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Invalid query vector size, expected: 3, found: 2"));
    }
  }

  @Test
  public void testInvalidK() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("vector_l2_norm")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(10)
                          .setK(0)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Vector search k must be >= 1"));
    }
  }

  @Test
  public void testNumCandidatesLessThanK() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("vector_l2_norm")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(4)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Vector search numCandidates must be >= k"));
    }
  }

  @Test
  public void testNumCandidatesMaxLimit() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setStartHit(0)
                  .setTopHits(10)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("vector_l2_norm")
                          .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f))
                          .setNumCandidates(10001)
                          .setK(5)
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Vector search numCandidates > 10000"));
    }
  }

  @Test
  public void testIndexByteOutOfRange() {
    List<AddDocumentRequest> documents = new ArrayList<>();
    documents.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(VECTOR_SEARCH_INDEX_NAME)
            .putFields("id", TestDocumentHelper.nextId())
            .putFields(
                "byte_vector_l2_norm",
                AddDocumentRequest.MultiValuedField.newBuilder().addValue("[128, 5, 100]").build())
            .build());
    try {
      addDocuments(documents.stream());
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().contains("Byte value out of range: 128 at index: 0"));
    }
  }

  @Test
  public void testIndexFloatAsByte() {
    List<AddDocumentRequest> documents = new ArrayList<>();
    documents.add(
        AddDocumentRequest.newBuilder()
            .setIndexName(VECTOR_SEARCH_INDEX_NAME)
            .putFields("id", TestDocumentHelper.nextId())
            .putFields(
                "byte_vector_l2_norm",
                AddDocumentRequest.MultiValuedField.newBuilder()
                    .addValue("[0, 5.0, 100.1]")
                    .build())
            .build());
    try {
      addDocuments(documents.stream());
      fail();
    } catch (Exception e) {
      assertTrue(e.getMessage().contains("Byte value is not an integer: 100.1 at index: 2"));
    }
  }

  @Test
  public void testGetVectorFormat() throws IOException {
    VectorFieldDef<?> vectorFieldDef = getCosineField();
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertEquals(
        "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, maxConn=16, beamWidth=100, tinySegmentsThreshold=100, flatVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer()))",
        format.toString());
  }

  @Test
  public void testGetQuantizedVectorFormat() throws IOException {
    VectorFieldDef<?> vectorFieldDef = getQuantizedField();
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertEquals(
        "Lucene104HnswScalarQuantizedVectorsFormat(name=Lucene104HnswScalarQuantizedVectorsFormat, maxConn=16, beamWidth=100, tinySegmentsThreshold=100, flatVectorFormat=Lucene104ScalarQuantizedVectorsFormat(name=Lucene104ScalarQuantizedVectorsFormat, encoding=SEVEN_BIT, flatVectorScorer=Lucene104ScalarQuantizedVectorScorer(nonQuantizedDelegate=DefaultFlatVectorScorer()), rawVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer())))",
        format.toString());
  }

  @Test
  public void testGetBinaryQuantizedVectorFormat() throws IOException {
    VectorFieldDef<?> vectorFieldDef = getBinaryQuantizedField();
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertEquals(
        "Lucene104HnswScalarQuantizedVectorsFormat(name=Lucene104HnswScalarQuantizedVectorsFormat, maxConn=16, beamWidth=100, tinySegmentsThreshold=100, flatVectorFormat=Lucene104ScalarQuantizedVectorsFormat(name=Lucene104ScalarQuantizedVectorsFormat, encoding=SINGLE_BIT_QUERY_NIBBLE, flatVectorScorer=Lucene104ScalarQuantizedVectorScorer(nonQuantizedDelegate=DefaultFlatVectorScorer()), rawVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer())))",
        format.toString());
  }

  @Test
  public void testGetVectorFormat_tinySegmentsThreshold() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder()
                    .setType("hnsw")
                    .setTinySegmentsThreshold(50)
                    .build())
            .build();
    VectorFieldDef<?> vectorFieldDef =
        VectorFieldDef.createField(
            "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
    KnnVectorsFormat format = vectorFieldDef.getVectorsFormat();
    assertEquals(
        "Lucene99HnswVectorsFormat(name=Lucene99HnswVectorsFormat, maxConn=16, beamWidth=100, tinySegmentsThreshold=50, flatVectorFormat=Lucene99FlatVectorsFormat(vectorsScorer=DefaultFlatVectorScorer()))",
        format.toString());
  }

  @Test
  public void testInvalidBits() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder()
                    .setType("hnsw_scalar_quantized")
                    .setQuantizedBits(9)
                    .build())
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("No encoding for 9 bits", e.getMessage());
    }
  }

  @Test
  public void testInvalidQuantizedByteVector() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorElementType(VectorElementType.VECTOR_ELEMENT_BYTE)
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder().setType("hnsw_scalar_quantized").build())
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals(
          "HNSW scalar quantized search type is only supported for float vectors", e.getMessage());
    }
  }

  @Test
  public void testInvalidScalarQuantizedByteVector_1bit() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorElementType(VectorElementType.VECTOR_ELEMENT_BYTE)
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder()
                    .setType("hnsw_scalar_quantized")
                    .setQuantizedBits(1)
                    .build())
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals(
          "HNSW scalar quantized search type is only supported for float vectors", e.getMessage());
    }
  }

  @Test
  public void testInvalid4BitsOddDimensions() {
    Field field =
        Field.newBuilder()
            .setName("vector")
            .setType(FieldType.VECTOR)
            .setSearch(true)
            .setVectorDimensions(3)
            .setVectorSimilarity("l2_norm")
            .setVectorIndexingOptions(
                VectorIndexingOptions.newBuilder()
                    .setType("hnsw_scalar_quantized")
                    .setQuantizedBits(4)
                    .build())
            .build();
    try {
      VectorFieldDef.createField(
          "vector", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals(
          "HNSW scalar quantized search type with 4 bits requires vector dimensions to be a multiple of 2",
          e.getMessage());
    }
  }

  @Test
  public void testNestedFloatVectorSearch() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addRetrieveFields("id")
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("nested_object.float_vector")
                            .addAllQueryVector(List.of(0.6f, 0.5f, 0.75f))
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(2, response.getHitsCount());
    assertEquals("1", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(
            new float[] {0.6f, 0.5f, 0.75f}, new float[] {0.7f, 0.8f, 0.9f}),
        response.getHits(0).getScore(),
        0.0001);
    assertEquals("0", response.getHits(1).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(
            new float[] {0.6f, 0.5f, 0.75f}, new float[] {0.2f, 0.4f, 0.3f}),
        response.getHits(1).getScore(),
        0.0001);

    assertEquals(1, response.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = response.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertEquals(4, vectorDiagnostics.getTotalHits().getValue());
  }

  @Test
  public void testNestedFloatVectorSearchWithFilter() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addRetrieveFields("id")
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("nested_object.float_vector")
                            .addAllQueryVector(List.of(0.6f, 0.5f, 0.75f))
                            .setNumCandidates(10)
                            .setK(5)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter_field")
                                            .setIntValue(1)
                                            .build())
                                    .build())
                            .build())
                    .build());
    assertEquals(1, response.getHitsCount());
    assertEquals("0", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(
            new float[] {0.6f, 0.5f, 0.75f}, new float[] {0.2f, 0.4f, 0.3f}),
        response.getHits(0).getScore(),
        0.0001);
  }

  @Test
  public void testNestedByteVectorSearch() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addRetrieveFields("id")
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("nested_object.byte_vector")
                            .setQueryByteVector(ByteString.copyFrom(new byte[] {1, 2, 3}))
                            .setNumCandidates(10)
                            .setK(5)
                            .build())
                    .build());
    assertEquals(2, response.getHitsCount());
    assertEquals("1", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(new byte[] {1, 2, 3}, new byte[] {8, 10, 1}),
        response.getHits(0).getScore(),
        0.0001);
    assertEquals("0", response.getHits(1).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(new byte[] {1, 2, 3}, new byte[] {-50, -5, 0}),
        response.getHits(1).getScore(),
        0.0001);

    assertEquals(1, response.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = response.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertEquals(4, vectorDiagnostics.getTotalHits().getValue());
  }

  @Test
  public void testNestedByteVectorSearchWithFilter() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addRetrieveFields("id")
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("nested_object.byte_vector")
                            .setQueryByteVector(ByteString.copyFrom(new byte[] {1, 2, 3}))
                            .setNumCandidates(10)
                            .setK(5)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter_field")
                                            .setIntValue(1)
                                            .build())
                                    .build())
                            .build())
                    .build());
    assertEquals(1, response.getHitsCount());
    assertEquals("0", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(new byte[] {1, 2, 3}, new byte[] {-50, -5, 0}),
        response.getHits(0).getScore(),
        0.0001);
  }

  @Test
  public void testFloatExactSearch() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_l2_norm";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setExactVectorQuery(
                                ExactVectorQuery.newBuilder()
                                    .setField(field)
                                    .addAllQueryFloatVector(queryVector)
                                    .build())
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.EUCLIDEAN, 1.0f, 0.0001);
    TotalHits totalHits = searchResponse.getTotalHits();
    assertEquals(10000, totalHits.getValue());
    List<VectorSearchResult> trueTopHits =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.EUCLIDEAN, null);
    assertEquals(trueTopHits.size(), searchResponse.getHitsCount());
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.0001);
    }
  }

  @Test
  public void testFloatExactSearch_normCosine() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine.normalized";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .addRetrieveFields("vector_cosine")
                    .addRetrieveFields("vector_cosine.normalized._magnitude")
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setExactVectorQuery(
                                ExactVectorQuery.newBuilder()
                                    .setField(field)
                                    .addAllQueryFloatVector(queryVector)
                                    .build())
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsNormCosine(queryVector, searchResponse, 1.0f, 0.0001);
    TotalHits totalHits = searchResponse.getTotalHits();
    assertEquals(10000, totalHits.getValue());
    List<VectorSearchResult> trueTopHitsCosine =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.COSINE, null);
    float magnitude2 = queryVector.stream().map(x -> x * x).reduce(0.0f, Float::sum);
    float magnitude = (float) Math.sqrt(magnitude2);
    List<Float> normalizedQueryVector = queryVector.stream().map(x -> x / magnitude).toList();
    List<VectorSearchResult> trueTopHitsDotProduct =
        getTrueFloatTopHits(
            field, 5, normalizedQueryVector, VectorSimilarityFunction.DOT_PRODUCT, null);
    assertEquals(trueTopHitsCosine.size(), searchResponse.getHitsCount());
    assertEquals(trueTopHitsCosine.size(), trueTopHitsDotProduct.size());
    for (int i = 0; i < trueTopHitsCosine.size(); ++i) {
      assertEquals(trueTopHitsCosine.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHitsCosine.get(i).docId, trueTopHitsDotProduct.get(i).docId);
      assertEquals(trueTopHitsCosine.get(i).score, searchResponse.getHits(i).getScore(), 0.0001);
      assertEquals(trueTopHitsCosine.get(i).score, trueTopHitsDotProduct.get(i).score, 0.0001);
    }
  }

  @Test
  public void testFloatExactSearchWithFilter() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_l2_norm";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setBooleanQuery(
                                BooleanQuery.newBuilder()
                                    .addClauses(
                                        BooleanClause.newBuilder()
                                            .setOccur(BooleanClause.Occur.FILTER)
                                            .setQuery(
                                                Query.newBuilder()
                                                    .setTermQuery(
                                                        TermQuery.newBuilder()
                                                            .setField("filter")
                                                            .setTextValue("term1")
                                                            .build())
                                                    .build())
                                            .build())
                                    .addClauses(
                                        BooleanClause.newBuilder()
                                            .setOccur(BooleanClause.Occur.MUST)
                                            .setQuery(
                                                Query.newBuilder()
                                                    .setExactVectorQuery(
                                                        ExactVectorQuery.newBuilder()
                                                            .setField(field)
                                                            .addAllQueryFloatVector(queryVector)
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.EUCLIDEAN, 1.0f, 0.0001);
    TotalHits totalHits = searchResponse.getTotalHits();
    assertEquals(1000, totalHits.getValue());
    List<VectorSearchResult> trueTopHits =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.EUCLIDEAN, "term1");
    assertEquals(trueTopHits.size(), searchResponse.getHitsCount());
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.0001);
    }
  }

  @Test
  public void testByteExactSearch() throws IOException {
    String field = "byte_vector_cosine";
    byte[] queryVectorBytes = new byte[] {-50, 5, 100};
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setExactVectorQuery(
                                ExactVectorQuery.newBuilder()
                                    .setField(field)
                                    .setQueryByteVector(ByteString.copyFrom(queryVectorBytes))
                                    .build())
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyByteHitsSimilarity(
        field, queryVectorBytes, searchResponse, VectorSimilarityFunction.COSINE, 1.0f);
    TotalHits totalHits = searchResponse.getTotalHits();
    assertEquals(10000, totalHits.getValue());
    List<VectorSearchResult> trueTopHits =
        getTrueByteTopHits(field, 5, queryVectorBytes, VectorSimilarityFunction.COSINE, null);
    assertEquals(trueTopHits.size(), searchResponse.getHitsCount());
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.0001);
    }
  }

  @Test
  public void testByteExactSearchWithFilter() throws IOException {
    String field = "byte_vector_cosine";
    byte[] queryVectorBytes = new byte[] {-50, 5, 100};
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setBooleanQuery(
                                BooleanQuery.newBuilder()
                                    .addClauses(
                                        BooleanClause.newBuilder()
                                            .setOccur(BooleanClause.Occur.FILTER)
                                            .setQuery(
                                                Query.newBuilder()
                                                    .setTermQuery(
                                                        TermQuery.newBuilder()
                                                            .setField("filter")
                                                            .setTextValue("term1")
                                                            .build())
                                                    .build())
                                            .build())
                                    .addClauses(
                                        BooleanClause.newBuilder()
                                            .setOccur(BooleanClause.Occur.MUST)
                                            .setQuery(
                                                Query.newBuilder()
                                                    .setExactVectorQuery(
                                                        ExactVectorQuery.newBuilder()
                                                            .setField(field)
                                                            .setQueryByteVector(
                                                                ByteString.copyFrom(
                                                                    queryVectorBytes))
                                                            .build())
                                                    .build())
                                            .build())
                                    .build())
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyByteHitsSimilarity(
        field, queryVectorBytes, searchResponse, VectorSimilarityFunction.COSINE, 1.0f);
    TotalHits totalHits = searchResponse.getTotalHits();
    assertEquals(1000, totalHits.getValue());
    List<VectorSearchResult> trueTopHits =
        getTrueByteTopHits(field, 5, queryVectorBytes, VectorSimilarityFunction.COSINE, "term1");
    assertEquals(trueTopHits.size(), searchResponse.getHitsCount());
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.0001);
    }
  }

  @Test
  public void testExactSearch_notVector() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "filter";
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .addRetrieveFields(field)
                  .setStartHit(0)
                  .setTopHits(5)
                  .setQuery(
                      Query.newBuilder()
                          .setExactVectorQuery(
                              ExactVectorQuery.newBuilder()
                                  .setField(field)
                                  .addAllQueryFloatVector(queryVector)
                                  .build())
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Field: filter does not support ExactVectorQuery"));
    }
  }

  @Test
  public void testExactSearch_notSearchable() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_not_search";
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .addRetrieveFields(field)
                  .setStartHit(0)
                  .setTopHits(5)
                  .setQuery(
                      Query.newBuilder()
                          .setExactVectorQuery(
                              ExactVectorQuery.newBuilder()
                                  .setField(field)
                                  .addAllQueryFloatVector(queryVector)
                                  .build())
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Vector field is not searchable: vector_not_search"));
    }
  }

  @Test
  public void testExactSearch_invalidDimensions() {
    List<Float> queryVector = List.of(0.25f, 0.5f);
    String field = "vector_cosine";
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .addRetrieveFields(field)
                  .setStartHit(0)
                  .setTopHits(5)
                  .setQuery(
                      Query.newBuilder()
                          .setExactVectorQuery(
                              ExactVectorQuery.newBuilder()
                                  .setField(field)
                                  .addAllQueryFloatVector(queryVector)
                                  .build())
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(e.getMessage().contains("Invalid query float vector size, expected: 3, found: 2"));
    }
  }

  @Test
  public void testExactSearch_invalidVector() {
    List<Float> queryVector = List.of(0.0f, 0.0f, 0.0f);
    String field = "vector_cosine";
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .addRetrieveFields(field)
                  .setStartHit(0)
                  .setTopHits(5)
                  .setQuery(
                      Query.newBuilder()
                          .setExactVectorQuery(
                              ExactVectorQuery.newBuilder()
                                  .setField(field)
                                  .addAllQueryFloatVector(queryVector)
                                  .build())
                          .build())
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage().contains("Vector magnitude cannot be 0 when using cosine similarity"));
    }
  }

  @Test
  public void testFloatExactSearch_noData() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_no_data";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setExactVectorQuery(
                                ExactVectorQuery.newBuilder()
                                    .setField(field)
                                    .addAllQueryFloatVector(queryVector)
                                    .build())
                            .build())
                    .build());
    assertEquals(0, searchResponse.getHitsCount());
  }

  @Test
  public void testByteExactSearch_noData() {
    String field = "byte_vector_no_data";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setQuery(
                        Query.newBuilder()
                            .setExactVectorQuery(
                                ExactVectorQuery.newBuilder()
                                    .setField(field)
                                    .setQueryByteVector(ByteString.copyFrom(new byte[] {1, 2, 3}))
                                    .build())
                            .build())
                    .build());
    assertEquals(0, searchResponse.getHitsCount());
  }

  record VectorSearchResult(int docId, float score) {}

  private List<VectorSearchResult> getTrueFloatTopHits(
      String field,
      int numTopHits,
      List<Float> queryVector,
      VectorSimilarityFunction similarityFunction,
      String filter)
      throws IOException {
    IndexState indexState = getGlobalState().getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME);
    SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy =
        indexState.getShard(0).acquire();
    PriorityQueue<VectorSearchResult> topHits =
        new PriorityQueue<>(5, Comparator.comparing(VectorSearchResult::score).reversed());
    try {
      List<LeafReaderContext> leaves = searcherAndTaxonomy.searcher().getLeafContexts();
      IndexableFieldDef<String> filterField =
          (IndexableFieldDef<String>) indexState.getField("filter");
      float[] queryVectorArray = floatListToArray(queryVector);
      for (LeafReaderContext leaf : leaves) {
        FloatVectorValues vectorValues = leaf.reader().getFloatVectorValues(field);
        KnnVectorValues.DocIndexIterator docIndexIterator = vectorValues.iterator();
        LoadedDocValues<String> filterValues =
            (LoadedDocValues<String>) filterField.getDocValues(leaf);
        for (int i = 0; i < leaf.reader().maxDoc(); ++i) {
          filterValues.setDocId(i);
          if (docIndexIterator.advance(i) == i) {
            if (filter == null || filter.equals(filterValues.getFirst())) {
              float similarity =
                  similarityFunction.compare(
                      queryVectorArray, vectorValues.vectorValue(docIndexIterator.index()));
              topHits.add(new VectorSearchResult(leaf.docBase + i, similarity));
            }
          }
        }
      }
      List<VectorSearchResult> results = new ArrayList<>();
      for (int i = 0; i < numTopHits; ++i) {
        if (topHits.isEmpty()) {
          break;
        }
        results.add(topHits.poll());
      }
      return results;
    } finally {
      getGlobalState()
          .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
          .getShard(0)
          .release(searcherAndTaxonomy);
    }
  }

  private List<VectorSearchResult> getTrueByteTopHits(
      String field,
      int numTopHits,
      byte[] queryVector,
      VectorSimilarityFunction similarityFunction,
      String filter)
      throws IOException {
    IndexState indexState = getGlobalState().getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME);
    SearcherTaxonomyManager.SearcherAndTaxonomy searcherAndTaxonomy =
        indexState.getShard(0).acquire();
    PriorityQueue<VectorSearchResult> topHits =
        new PriorityQueue<>(5, Comparator.comparing(VectorSearchResult::score).reversed());
    try {
      List<LeafReaderContext> leaves = searcherAndTaxonomy.searcher().getLeafContexts();
      IndexableFieldDef<String> filterField =
          (IndexableFieldDef<String>) indexState.getField("filter");
      for (LeafReaderContext leaf : leaves) {
        ByteVectorValues vectorValues = leaf.reader().getByteVectorValues(field);
        KnnVectorValues.DocIndexIterator docIndexIterator = vectorValues.iterator();
        LoadedDocValues<String> filterValues =
            (LoadedDocValues<String>) filterField.getDocValues(leaf);
        for (int i = 0; i < leaf.reader().maxDoc(); ++i) {
          filterValues.setDocId(i);
          if (docIndexIterator.advance(i) == i) {
            if (filter == null || filter.equals(filterValues.getFirst())) {
              float similarity =
                  similarityFunction.compare(
                      queryVector, vectorValues.vectorValue(docIndexIterator.index()));
              topHits.add(new VectorSearchResult(leaf.docBase + i, similarity));
            }
          }
        }
      }
      List<VectorSearchResult> results = new ArrayList<>();
      for (int i = 0; i < numTopHits; ++i) {
        if (topHits.isEmpty()) {
          break;
        }
        results.add(topHits.poll());
      }
      return results;
    } finally {
      getGlobalState()
          .getIndexOrThrow(VECTOR_SEARCH_INDEX_NAME)
          .getShard(0)
          .release(searcherAndTaxonomy);
    }
  }

  @Test
  public void testCreateUpdatedFieldDef_float() {
    VectorFieldDef<?> fieldDef =
        createFloatFieldDef(
            Field.newBuilder()
                .setName("field")
                .setStoreDocValues(true)
                .setVectorDimensions(3)
                .build());
    FieldDef updatedField =
        fieldDef.createUpdatedFieldDef(
            "field",
            Field.newBuilder().setStoreDocValues(false).setVectorDimensions(3).build(),
            mock(FieldDefCreator.FieldDefCreatorContext.class));
    assertTrue(updatedField instanceof VectorFieldDef.FloatVectorFieldDef);
    VectorFieldDef.FloatVectorFieldDef updatedFieldDef =
        (VectorFieldDef.FloatVectorFieldDef) updatedField;

    assertNotSame(fieldDef, updatedFieldDef);
    assertEquals("field", updatedFieldDef.getName());
    assertTrue(fieldDef.hasDocValues());
    assertFalse(updatedFieldDef.hasDocValues());
  }

  @Test
  public void testCreateUpdatedFieldDef_byte() {
    VectorFieldDef<?> fieldDef =
        createByteFieldDef(
            Field.newBuilder()
                .setName("field")
                .setStoreDocValues(true)
                .setVectorDimensions(3)
                .build());
    FieldDef updatedField =
        fieldDef.createUpdatedFieldDef(
            "field",
            Field.newBuilder().setStoreDocValues(false).setVectorDimensions(3).build(),
            mock(FieldDefCreator.FieldDefCreatorContext.class));
    assertTrue(updatedField instanceof VectorFieldDef.ByteVectorFieldDef);
    VectorFieldDef.ByteVectorFieldDef updatedFieldDef =
        (VectorFieldDef.ByteVectorFieldDef) updatedField;

    assertNotSame(fieldDef, updatedFieldDef);
    assertEquals("field", updatedFieldDef.getName());
    assertTrue(fieldDef.hasDocValues());
    assertFalse(updatedFieldDef.hasDocValues());
  }

  // Tests for similarityThreshold functionality and similarityToScore methods

  @Test
  public void testFloatVectorSimilarityToScore_cosine() {
    // Test COSINE similarity function
    float similarity = 0.8f;
    float expectedScore = (1 + similarity) / 2f; // (1 + 0.8) / 2 = 0.9
    float actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.COSINE);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -0.5f;
    expectedScore = (1 + similarity) / 2f; // (1 + (-0.5)) / 2 = 0.25
    actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.COSINE);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testFloatVectorSimilarityToScore_dotProduct() {
    // Test DOT_PRODUCT similarity function
    float similarity = 0.6f;
    float expectedScore = (1 + similarity) / 2f; // (1 + 0.6) / 2 = 0.8
    float actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.DOT_PRODUCT);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -0.3f;
    expectedScore = (1 + similarity) / 2f; // (1 + (-0.3)) / 2 = 0.35
    actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.DOT_PRODUCT);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testFloatVectorSimilarityToScore_euclidean() {
    // Test EUCLIDEAN similarity function
    float similarity = 2.0f;
    float expectedScore = 1f / (1f + similarity * similarity); // 1 / (1 + 4) = 0.2
    float actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.EUCLIDEAN);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with zero similarity (perfect match)
    similarity = 0.0f;
    expectedScore = 1f / (1f + similarity * similarity); // 1 / (1 + 0) = 1.0
    actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.EUCLIDEAN);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testFloatVectorSimilarityToScore_maximumInnerProduct() {
    // Test MAXIMUM_INNER_PRODUCT similarity function with positive similarity
    float similarity = 0.5f;
    float expectedScore = similarity + 1; // 0.5 + 1 = 1.5
    float actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -0.3f;
    expectedScore = 1 / (1 + -1 * similarity); // 1 / (1 + 0.3) = 1 / 1.3 ≈ 0.769
    actualScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testByteVectorSimilarityToScore_cosine() {
    // Test COSINE similarity function for byte vectors
    float similarity = 0.7f;
    int vectorDimensions = 128;
    float expectedScore = (1 + similarity) / 2f; // (1 + 0.7) / 2 = 0.85
    float actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.COSINE, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -0.4f;
    expectedScore = (1 + similarity) / 2f; // (1 + (-0.4)) / 2 = 0.3
    actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.COSINE, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testByteVectorSimilarityToScore_dotProduct() {
    // Test DOT_PRODUCT similarity function for byte vectors
    float similarity = 1000.0f;
    int vectorDimensions = 128;
    float expectedScore = 0.5f + similarity / (float) (vectorDimensions * (1 << 15));
    // 0.5 + 1000 / (128 * 32768) = 0.5 + 1000 / 4194304 ≈ 0.5002384
    float actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.DOT_PRODUCT, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -500.0f;
    expectedScore = 0.5f + similarity / (float) (vectorDimensions * (1 << 15));
    actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.DOT_PRODUCT, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testByteVectorSimilarityToScore_euclidean() {
    // Test EUCLIDEAN similarity function for byte vectors
    float similarity = 3.0f;
    int vectorDimensions = 64;
    float expectedScore = 1f / (1f + similarity * similarity); // 1 / (1 + 9) = 0.1
    float actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.EUCLIDEAN, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testByteVectorSimilarityToScore_maximumInnerProduct() {
    // Test MAXIMUM_INNER_PRODUCT similarity function for byte vectors
    float similarity = 0.8f;
    int vectorDimensions = 256;
    float expectedScore = similarity + 1; // 0.8 + 1 = 1.8
    float actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);

    // Test with negative similarity
    similarity = -0.6f;
    expectedScore = 1 / (1 + -1 * similarity); // 1 / (1 + 0.6) = 1 / 1.6 = 0.625
    actualScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarity, VectorSimilarityFunction.MAXIMUM_INNER_PRODUCT, vectorDimensions);
    assertEquals(expectedScore, actualScore, 0.0001f);
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_l2norm() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_l2_norm";
    float similarityThreshold = 0.5f; // Only return results with similarity >= 0.5

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.EUCLIDEAN);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    assertTrue(searchResponse.getDiagnostics().getVectorDiagnostics(0).getSearchTimeMs() > 0.0);
    assertTrue(
        searchResponse.getDiagnostics().getVectorDiagnostics(0).getTotalHits().getValue() > 0);
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_cosine() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    float similarityThreshold = 0.3f; // Only return results with similarity >= 0.3

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.COSINE);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_dotProduct() {
    List<Float> queryVector = normalizeVector(List.of(0.25f, 0.5f, 0.75f));
    String field = "vector_dot";
    float similarityThreshold = 0.2f; // Only return results with similarity >= 0.2

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.DOT_PRODUCT);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  @Test
  public void testByteVectorSearch_withSimilarityThreshold_cosine() {
    byte[] queryVector = new byte[] {-50, 5, 100};
    String field = "byte_vector_cosine";
    float similarityThreshold = 0.1f; // Only return results with similarity >= 0.1

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .setQueryByteVector(ByteString.copyFrom(queryVector))
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.COSINE, 3);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  @Test
  public void testByteVectorSearch_withSimilarityThreshold_dotProduct() {
    byte[] queryVector = new byte[] {10, 20, 30};
    String field = "byte_vector_dot";
    float similarityThreshold = 100.0f; // Only return results with similarity >= 100

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .setQueryByteVector(ByteString.copyFrom(queryVector))
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.ByteVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.DOT_PRODUCT, 3);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_negativeInfinity() {
    // Test with Float.NEGATIVE_INFINITY (should return all results, no filtering)
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";

    SearchResponse searchResponseWithThreshold =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(Float.NEGATIVE_INFINITY)
                            .build())
                    .build());

    SearchResponse searchResponseWithoutThreshold =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .build())
                    .build());

    // Results should be identical
    assertEquals(
        "Results should be identical when using NEGATIVE_INFINITY threshold",
        searchResponseWithoutThreshold.getHitsCount(),
        searchResponseWithThreshold.getHitsCount());
    for (int i = 0; i < searchResponseWithThreshold.getHitsCount(); i++) {
      assertEquals(
          "Scores should be identical",
          searchResponseWithoutThreshold.getHits(i).getScore(),
          searchResponseWithThreshold.getHits(i).getScore(),
          0.0001f);
    }
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_highThreshold() {
    // Test with a very high threshold that should return few or no results
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_cosine";
    float similarityThreshold = 0.99f; // Very high threshold

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(100)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Should return fewer results than without threshold
    SearchResponse searchResponseWithoutThreshold =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(100)
                            .setK(10)
                            .build())
                    .build());

    assertTrue(
        "High threshold should return fewer results",
        searchResponse.getHitsCount() <= searchResponseWithoutThreshold.getHitsCount());

    // Verify that all returned hits meet the threshold
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.COSINE);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  @Test
  public void testVectorSearch_withSimilarityThreshold_zeroThreshold() {
    // Test with zero threshold
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_dot";
    float similarityThreshold = 0.0f;

    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(50)
                            .setK(10)
                            .setSimilarityThreshold(similarityThreshold)
                            .build())
                    .build());

    // Verify that all returned hits have scores >= the converted threshold
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.DOT_PRODUCT);
    assertTrue("Should return some results", searchResponse.getHitsCount() > 0);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(
          "Hit score should be >= threshold score", hit.getScore() >= expectedMinScore - 0.0001f);
    }
  }

  // Tests for rescoring vector search hits with full precision vectors

  private SearchResponse quantizedKnnSearch(
      String field, List<Float> queryVector, int k, int numCandidates, float oversample) {
    KnnQuery.Builder knnQueryBuilder =
        KnnQuery.newBuilder()
            .setField(field)
            .addAllQueryVector(queryVector)
            .setNumCandidates(numCandidates)
            .setK(k);
    if (oversample > 0) {
      knnQueryBuilder.setRescoreVector(RescoreVector.newBuilder().setOversample(oversample));
    }
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                .addRetrieveFields(field)
                .setStartHit(0)
                .setTopHits(k)
                .addKnn(knnQueryBuilder.build())
                .build());
  }

  @Test
  public void testQuantizedVectorSearch_noRescore_quantizedScores() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    SearchResponse searchResponse = quantizedKnnSearch("quantized_vector_4", queryVector, 5, 10, 0);
    assertEquals(5, searchResponse.getHitsCount());
    // scores come from the 4 bit quantized vectors, so they should not all match full precision
    float[] queryVectorArray = floatListToArray(queryVector);
    boolean hasQuantizedScore = false;
    for (Hit hit : searchResponse.getHitsList()) {
      float similarity =
          VectorSimilarityFunction.COSINE.compare(
              queryVectorArray,
              floatListToArray(
                  hit.getFieldsOrThrow("quantized_vector_4")
                      .getFieldValue(0)
                      .getVectorValue()
                      .getValueList()));
      if (Math.abs(similarity - hit.getScore()) > 0.00001) {
        hasQuantizedScore = true;
      }
    }
    assertTrue(hasQuantizedScore);
  }

  @Test
  public void testQuantizedVectorSearch_rescore() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse = quantizedKnnSearch(field, queryVector, 5, 10, 4.0f);
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);

    // hits must be sorted by full precision score
    for (int i = 1; i < searchResponse.getHitsCount(); ++i) {
      assertTrue(searchResponse.getHits(i - 1).getScore() >= searchResponse.getHits(i).getScore());
    }

    List<VectorSearchResult> trueTopHits =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.COSINE, null);
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.00001);
    }

    assertEquals(1, searchResponse.getDiagnostics().getVectorDiagnosticsCount());
    VectorDiagnostics vectorDiagnostics = searchResponse.getDiagnostics().getVectorDiagnostics(0);
    assertTrue(vectorDiagnostics.getSearchTimeMs() > 0.0);
    assertTrue(vectorDiagnostics.getTotalHits().getValue() > 0);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreNoOversample() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse = quantizedKnnSearch(field, queryVector, 5, 10, 1.0f);
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreNormCosine() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "quantized_vector_7.normalized";
    SearchResponse searchResponse = quantizedKnnSearch(field, queryVector, 5, 10, 2.0f);
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreBoost() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .setBoost(2.0f)
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(3.0f))
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 2.0f, 0.0001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreWithSimilarityThreshold() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    float similarityThreshold = 0.99f;
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(100)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(100)
                            .setK(100)
                            .setSimilarityThreshold(similarityThreshold)
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(2.0f))
                            .build())
                    .build());
    float expectedMinScore =
        VectorFieldDef.FloatVectorFieldDef.similarityToScore(
            similarityThreshold, VectorSimilarityFunction.COSINE);
    assertTrue(searchResponse.getHitsCount() > 0);
    assertTrue(searchResponse.getHitsCount() < 100);
    for (Hit hit : searchResponse.getHitsList()) {
      assertTrue(hit.getScore() >= expectedMinScore);
    }
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreWithFilter() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .addRetrieveFields("filter")
                    .setStartHit(0)
                    .setTopHits(5)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField(field)
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter")
                                            .setTextValue("term1")))
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(4.0f))
                            .build())
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    for (Hit hit : searchResponse.getHitsList()) {
      assertEquals("term1", hit.getFieldsOrThrow("filter").getFieldValue(0).getTextValue());
    }
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreFilterNoMatch() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(5)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("quantized_vector_4")
                            .addAllQueryVector(queryVector)
                            .setNumCandidates(10)
                            .setK(5)
                            .setFilter(
                                Query.newBuilder()
                                    .setTermQuery(
                                        TermQuery.newBuilder()
                                            .setField("filter")
                                            .setTextValue("not_a_term")))
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(2.0f))
                            .build())
                    .build());
    assertEquals(0, searchResponse.getHitsCount());
    assertEquals(
        0, searchResponse.getDiagnostics().getVectorDiagnostics(0).getTotalHits().getValue());
  }

  @Test
  public void testVectorSearch_rescoreNonQuantized() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f);
    String field = "vector_l2_norm";
    SearchResponse searchResponse = quantizedKnnSearch(field, queryVector, 5, 10, 2.0f);
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.EUCLIDEAN, 1.0f, 0.00001);
  }

  @Test
  public void testNestedFloatVectorSearch_rescore() {
    SearchResponse response =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(NESTED_VECTOR_SEARCH_INDEX_NAME)
                    .setStartHit(0)
                    .setTopHits(10)
                    .addRetrieveFields("id")
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("nested_object.float_vector")
                            .addAllQueryVector(List.of(0.6f, 0.5f, 0.75f))
                            .setNumCandidates(10)
                            .setK(1)
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(2.0f))
                            .build())
                    .build());
    assertEquals(1, response.getHitsCount());
    assertEquals("1", response.getHits(0).getFieldsOrThrow("id").getFieldValue(0).getTextValue());
    assertEquals(
        VectorSimilarityFunction.COSINE.compare(
            new float[] {0.6f, 0.5f, 0.75f}, new float[] {0.7f, 0.8f, 0.9f}),
        response.getHits(0).getScore(),
        0.0001);
  }

  @Test
  public void testVectorSearch_rescoreInvalidOversample() {
    for (float oversample : new float[] {0.5f, -1.0f, Float.NaN}) {
      try {
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setTopHits(5)
                    .addKnn(
                        KnnQuery.newBuilder()
                            .setField("quantized_vector_4")
                            .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f, 0.1f))
                            .setNumCandidates(10)
                            .setK(5)
                            .setRescoreVector(RescoreVector.newBuilder().setOversample(oversample)))
                    .build());
        fail();
      } catch (StatusRuntimeException e) {
        assertTrue(
            e.getMessage(),
            e.getMessage().contains("Vector search rescore oversample must be >= 1.0"));
      }
    }
  }

  @Test
  public void testVectorSearch_rescoreOversampleCapped() {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse = quantizedKnnSearch(field, queryVector, 5000, 10000, 10.0f);
    assertEquals(5000, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);
  }

  @Test
  public void testQuantizedVectorSearch_rescoreProfile() {
    KnnQuery knnQuery =
        KnnQuery.newBuilder()
            .setField("quantized_vector_4")
            .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f, 0.1f))
            .setNumCandidates(10)
            .setK(5)
            .setRescoreVector(RescoreVector.newBuilder().setOversample(2.0f))
            .build();
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setTopHits(5)
                    .setProfile(true)
                    .addKnn(knnQuery)
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    assertTrue(searchResponse.hasProfileResult());

    searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .setTopHits(5)
                    .setProfile(true)
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(
                                Retriever.newBuilder()
                                    .setName("knn")
                                    .setKnnRetriever(
                                        KnnRetriever.newBuilder().setKnnQuery(knnQuery)))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(
                                                WeightedScoreOrderBlender.ScoreMode.MAX))))
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    assertTrue(searchResponse.hasProfileResult());
  }

  @Test
  public void testVectorSearch_rescoreSearchKAndNumCandidates() throws IOException {
    // capped at the num candidates limit
    assertRescoreQuery(5000, 10000, 10.0f, 10000, 10000);
    // num candidates raised to oversampled k
    assertRescoreQuery(10, 20, 3.0f, 30, 30);
    // num candidates already large enough
    assertRescoreQuery(10, 100, 3.0f, 30, 100);
    // oversampled k rounded up
    assertRescoreQuery(10, 100, 1.05f, 11, 100);

    // rescoring disabled
    org.apache.lucene.search.Query query = buildQuantizedKnnQuery(10, 20, 0);
    NrtKnnFloatVectorQuery knnQuery = (NrtKnnFloatVectorQuery) query;
    assertEquals(10, knnQuery.getTopHits());
    assertEquals(20, knnQuery.getK());
  }

  private org.apache.lucene.search.Query buildQuantizedKnnQuery(
      int k, int numCandidates, float oversample) throws IOException {
    VectorFieldDef<?> fieldDef =
        (VectorFieldDef<?>) getFieldDef(VECTOR_SEARCH_INDEX_NAME, "quantized_vector_4");
    KnnQuery.Builder knnQueryBuilder =
        KnnQuery.newBuilder()
            .setField("quantized_vector_4")
            .addAllQueryVector(List.of(0.25f, 0.5f, 0.75f, 0.1f))
            .setNumCandidates(numCandidates)
            .setK(k);
    if (oversample > 0) {
      knnQueryBuilder.setRescoreVector(RescoreVector.newBuilder().setOversample(oversample));
    }
    return fieldDef.getKnnQuery(knnQueryBuilder.build(), null, null);
  }

  private void assertRescoreQuery(
      int k, int numCandidates, float oversample, int expectedSearchK, int expectedNumCandidates)
      throws IOException {
    org.apache.lucene.search.Query query = buildQuantizedKnnQuery(k, numCandidates, oversample);
    VectorRescoreQuery rescoreQuery = (VectorRescoreQuery) query;
    assertEquals(k, rescoreQuery.getN());
    NrtKnnFloatVectorQuery knnQuery = (NrtKnnFloatVectorQuery) rescoreQuery.getKnnQuery();
    assertEquals(expectedSearchK, knnQuery.getTopHits());
    assertEquals(expectedNumCandidates, knnQuery.getK());
  }

  @Test
  public void testQuantizedVectorSearch_rescoreKnnRetriever() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    SearchResponse searchResponse =
        getGrpcServer()
            .getBlockingStub()
            .search(
                SearchRequest.newBuilder()
                    .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                    .addRetrieveFields(field)
                    .setStartHit(0)
                    .setTopHits(5)
                    .setMultiRetriever(
                        MultiRetrieverRequest.newBuilder()
                            .addRetrievers(
                                Retriever.newBuilder()
                                    .setName("knn")
                                    .setKnnRetriever(
                                        KnnRetriever.newBuilder()
                                            .setKnnQuery(
                                                KnnQuery.newBuilder()
                                                    .setField(field)
                                                    .addAllQueryVector(queryVector)
                                                    .setNumCandidates(10)
                                                    .setK(5)
                                                    .setRescoreVector(
                                                        RescoreVector.newBuilder()
                                                            .setOversample(4.0f)))))
                            .setBlender(
                                Blender.newBuilder()
                                    .setWeightedScoreOrder(
                                        WeightedScoreOrderBlender.newBuilder()
                                            .setScoreMode(
                                                WeightedScoreOrderBlender.ScoreMode.MAX))))
                    .build());
    assertEquals(5, searchResponse.getHitsCount());
    verifyHitsSimilarity(
        field, queryVector, searchResponse, VectorSimilarityFunction.COSINE, 1.0f, 0.00001);

    List<VectorSearchResult> trueTopHits =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.COSINE, null);
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, searchResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, searchResponse.getHits(i).getScore(), 0.00001);
    }

    SearchResponse.Diagnostics.RetrieverDiagnostics knnDiagnostics =
        searchResponse
            .getDiagnostics()
            .getMultiRetrieverDiagnostics()
            .getRetrieverDiagnosticsOrThrow("knn");
    assertTrue(knnDiagnostics.hasVectorDiagnostics());
    assertTrue(knnDiagnostics.getVectorDiagnostics().getTotalHits().getValue() > 0);
  }

  @Test
  public void testByteVectorSearch_rescoreNotSupported() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setTopHits(5)
                  .addKnn(
                      KnnQuery.newBuilder()
                          .setField("byte_vector_l2_norm")
                          .setQueryByteVector(ByteString.copyFrom(new byte[] {1, 2, 3}))
                          .setNumCandidates(10)
                          .setK(5)
                          .setRescoreVector(RescoreVector.newBuilder().setOversample(2.0f)))
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage(),
          e.getMessage()
              .contains("Vector search rescore is only supported for float vector fields"));
    }
  }

  @Test
  public void testFloatExactSearch_fullPrecision() throws IOException {
    List<Float> queryVector = List.of(0.25f, 0.5f, 0.75f, 0.1f);
    String field = "quantized_vector_4";
    List<VectorSearchResult> trueTopHits =
        getTrueFloatTopHits(field, 5, queryVector, VectorSimilarityFunction.COSINE, null);

    SearchResponse fullPrecisionResponse = exactVectorSearch(field, queryVector, true);
    assertEquals(5, fullPrecisionResponse.getHitsCount());
    for (int i = 0; i < trueTopHits.size(); ++i) {
      assertEquals(trueTopHits.get(i).docId, fullPrecisionResponse.getHits(i).getLuceneDocId());
      assertEquals(trueTopHits.get(i).score, fullPrecisionResponse.getHits(i).getScore(), 0.00001);
    }

    // default exact search uses the quantized vectors
    SearchResponse quantizedResponse = exactVectorSearch(field, queryVector, false);
    assertEquals(5, quantizedResponse.getHitsCount());
    boolean hasQuantizedScore = false;
    for (int i = 0; i < trueTopHits.size(); ++i) {
      if (Math.abs(trueTopHits.get(i).score - quantizedResponse.getHits(i).getScore()) > 0.00001) {
        hasQuantizedScore = true;
      }
    }
    assertTrue(hasQuantizedScore);
  }

  @Test
  public void testByteExactSearch_fullPrecisionNotSupported() {
    try {
      getGrpcServer()
          .getBlockingStub()
          .search(
              SearchRequest.newBuilder()
                  .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                  .setTopHits(5)
                  .setQuery(
                      Query.newBuilder()
                          .setExactVectorQuery(
                              ExactVectorQuery.newBuilder()
                                  .setField("byte_vector_l2_norm")
                                  .setQueryByteVector(ByteString.copyFrom(new byte[] {1, 2, 3}))
                                  .setFullPrecision(true)))
                  .build());
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage(),
          e.getMessage()
              .contains(
                  "Exact vector query full precision is only supported for float vector fields"));
    }
  }

  private SearchResponse exactVectorSearch(
      String field, List<Float> queryVector, boolean fullPrecision) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(VECTOR_SEARCH_INDEX_NAME)
                .setStartHit(0)
                .setTopHits(5)
                .setQuery(
                    Query.newBuilder()
                        .setExactVectorQuery(
                            ExactVectorQuery.newBuilder()
                                .setField(field)
                                .addAllQueryFloatVector(queryVector)
                                .setFullPrecision(fullPrecision)))
                .build());
  }
}
