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

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.doc.LoadedDocValues;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest.MultiValuedField;
import com.yelp.nrtsearch.server.grpc.Analyzer;
import com.yelp.nrtsearch.server.grpc.FacetType;
import com.yelp.nrtsearch.server.grpc.Field;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.grpc.Query;
import com.yelp.nrtsearch.server.grpc.RangeQuery;
import com.yelp.nrtsearch.server.grpc.SearchRequest;
import com.yelp.nrtsearch.server.grpc.SearchResponse;
import com.yelp.nrtsearch.server.grpc.Selector;
import com.yelp.nrtsearch.server.grpc.SortType;
import com.yelp.nrtsearch.server.grpc.TermInSetQuery;
import com.yelp.nrtsearch.server.grpc.TermQuery;
import io.grpc.StatusRuntimeException;
import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.facet.FacetField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.IndexOrDocValuesQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.junit.Test;

public class DateTimeFieldDefTest extends ServerTestCase {

  private DateTimeFieldDef createFieldDef(Field field) {
    return new DateTimeFieldDef(
        "test_field", field, mock(FieldDefCreator.FieldDefCreatorContext.class));
  }

  protected List<String> getIndices() {
    return Collections.singletonList(DEFAULT_TEST_INDEX);
  }

  protected FieldDefRequest getIndexDef(String name) throws IOException {
    return getFieldsFromResourceFile("/field/registerFieldsDateTime.json");
  }

  protected void initIndex(String indexName) throws Exception {
    List<AddDocumentRequest> docs = new ArrayList<>();
    docs.add(
        buildDocument(
            indexName,
            "0",
            String.valueOf(Long.MIN_VALUE),
            "1900-01-27T10:06:40",
            "1900-01-27 10:06:40"));
    docs.add(
        buildDocument(
            indexName, "1", "1611742000", "2021-01-27T10:06:40.000", "2021-01-27 10:06:40"));
    docs.add(buildDocument(indexName, "2", "1610742000", "2021-01-15", "2021-01-15 20:20:00"));
    docs.add(buildDocument(indexName, "3", "1612742000", "2021-02-15", "2021-02-15 20:20:00"));
    docs.add(buildDocument(indexName, "4", "1613742000", "2021-03-15", "2021-03-15 20:20:00"));
    docs.add(
        buildDocument(
            indexName,
            "5",
            String.valueOf(Long.MAX_VALUE),
            "2099-01-15T20:20:00",
            "2099-01-15 20:20:00"));
    docs.add(
        buildDocument(indexName, "6", "1683771201", "2023-05-11T02:13:21", "2023-05-11 02:13:21"));
    addDocuments(docs.stream());
  }

  private AddDocumentRequest buildDocument(
      String indexName,
      String docId,
      String timestampMillis,
      String strictDateOptionalTime,
      String timestampFormatted) {
    return AddDocumentRequest.newBuilder()
        .setIndexName(indexName)
        .putFields("doc_id", MultiValuedField.newBuilder().addValue(docId).build())
        .putFields(
            "timestamp_epoch_millis",
            MultiValuedField.newBuilder().addValue(timestampMillis).build())
        .putFields(
            "timestamp_strict_date_optional_time",
            MultiValuedField.newBuilder().addValue(strictDateOptionalTime).build())
        .putFields(
            "timestamp_string_format",
            MultiValuedField.newBuilder().addValue(timestampFormatted).build())
        .putFields("single_stored", MultiValuedField.newBuilder().addValue(timestampMillis).build())
        .putFields(
            "dv_only_single", MultiValuedField.newBuilder().addValue(timestampMillis).build())
        .putFields("stored_only", MultiValuedField.newBuilder().addValue(timestampMillis).build())
        .putFields(
            "multi_stored",
            MultiValuedField.newBuilder()
                .addValue(timestampMillis)
                .addValue(String.valueOf(Long.parseLong(timestampMillis) + 2))
                .build())
        .putFields(
            "dv_only_multi",
            MultiValuedField.newBuilder()
                .addValue(timestampMillis)
                .addValue(String.valueOf(Long.parseLong(timestampMillis) + 2))
                .build())
        .build();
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
                    .addRetrieveFields("multi_stored")
                    .addRetrieveFields("single_none_stored")
                    .addRetrieveFields("multi_none_stored")
                    .setQuery(Query.newBuilder().build())
                    .build());
    assertEquals(3, response.getHitsCount());
    SearchResponse.Hit hit = response.getHits(0);
    assertEquals(1, hit.getFieldsOrThrow("single_stored").getFieldValueCount());
    assertEquals(
        Long.MIN_VALUE, hit.getFieldsOrThrow("single_stored").getFieldValue(0).getLongValue());
    assertEquals(2, hit.getFieldsOrThrow("multi_stored").getFieldValueCount());
    assertEquals(
        Long.MIN_VALUE, hit.getFieldsOrThrow("multi_stored").getFieldValue(0).getLongValue());
    assertEquals(
        Long.MIN_VALUE + 2, hit.getFieldsOrThrow("multi_stored").getFieldValue(1).getLongValue());
    assertEquals(0, hit.getFieldsOrThrow("single_none_stored").getFieldValueCount());
    assertEquals(0, hit.getFieldsOrThrow("multi_none_stored").getFieldValueCount());

    hit = response.getHits(1);
    assertEquals(1, hit.getFieldsOrThrow("single_stored").getFieldValueCount());
    assertEquals(1611742000, hit.getFieldsOrThrow("single_stored").getFieldValue(0).getLongValue());
    assertEquals(2, hit.getFieldsOrThrow("multi_stored").getFieldValueCount());
    assertEquals(1611742000, hit.getFieldsOrThrow("multi_stored").getFieldValue(0).getLongValue());
    assertEquals(1611742002, hit.getFieldsOrThrow("multi_stored").getFieldValue(1).getLongValue());
    assertEquals(0, hit.getFieldsOrThrow("single_none_stored").getFieldValueCount());
    assertEquals(0, hit.getFieldsOrThrow("multi_none_stored").getFieldValueCount());

    hit = response.getHits(2);
    assertEquals(1, hit.getFieldsOrThrow("single_stored").getFieldValueCount());
    assertEquals(1610742000, hit.getFieldsOrThrow("single_stored").getFieldValue(0).getLongValue());
    assertEquals(2, hit.getFieldsOrThrow("multi_stored").getFieldValueCount());
    assertEquals(1610742000, hit.getFieldsOrThrow("multi_stored").getFieldValue(0).getLongValue());
    assertEquals(1610742002, hit.getFieldsOrThrow("multi_stored").getFieldValue(1).getLongValue());
    assertEquals(0, hit.getFieldsOrThrow("single_none_stored").getFieldValueCount());
    assertEquals(0, hit.getFieldsOrThrow("multi_none_stored").getFieldValueCount());
  }

  @Test
  public void testDateTimeRangeQueryEpochMillis() {
    SearchResponse response =
        doQuery(
            Query.newBuilder()
                .setRangeQuery(
                    RangeQuery.newBuilder()
                        .setField("timestamp_epoch_millis")
                        .setLower("1610741000")
                        .setUpper("1610743000")
                        .build())
                .build(),
            List.of("doc_id"));
    assertFields(response, "2");
  }

  @Test
  public void testDateTimeRangeQueryDateOptionalTime() {
    SearchResponse response =
        doQuery(
            Query.newBuilder()
                .setRangeQuery(
                    RangeQuery.newBuilder()
                        .setField("timestamp_strict_date_optional_time")
                        .setLower("2023-05-11")
                        .setUpper("2023-05-11T03:00:01.001")
                        .build())
                .build(),
            List.of("doc_id"));
    assertFields(response, "6");
  }

  @Test
  public void testDateTimeRangeQueryStringDateFormat() {
    SearchResponse response =
        doQuery(
            Query.newBuilder()
                .setRangeQuery(
                    RangeQuery.newBuilder()
                        .setField("timestamp_string_format")
                        .setLower("2021-01-27 10:05:40")
                        .setUpper("2021-01-27 10:07:40")
                        .build())
                .build(),
            List.of("doc_id"));
    assertFields(response, "1");
  }

  @Test
  public void testIndexInvalidEpochMillisDateTime() throws Exception {

    String dateTimeField = "timestamp_epoch_millis";
    String dateTimeValue = "definitely not a long";
    String dateTimeFormat = "epoch_millis";

    List<AddDocumentRequest> docs = new ArrayList<>();
    AddDocumentRequest docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (Exception e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }
  }

  @Test
  public void testIndexInvalidStrictDateOptionalTime() {

    String dateTimeField = "timestamp_strict_date_optional_time";
    String dateTimeFormat = "strict_date_optional_time";

    String dateTimeValue = "2023-05-11T03:00:01.001+02:00Z"; // the UTC offset is not supported
    List<AddDocumentRequest> docs = new ArrayList<>();
    AddDocumentRequest docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (Exception e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }

    dateTimeValue = "2023-05-11T03:00:01.001+02:00"; // other offset is not supported
    docs = new ArrayList<>();
    docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (Exception e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }

    dateTimeValue = "2023-05-1T03:00:01.001"; // date components without 0 padding are not supported
    docs = new ArrayList<>();
    docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (Exception e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }

    dateTimeValue = "2023-05-99T03:00:01.001"; // invalid date value
    docs = new ArrayList<>();
    docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (Exception e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }
  }

  @Test
  public void testIndexInvalidStringDateTime() throws Exception {

    String dateTimeField = "timestamp_string_format";
    String dateTimeValue = "1610742000";
    String dateTimeFormat = "yyyy-MM-dd HH:mm:ss";

    List<AddDocumentRequest> docs = new ArrayList<>();
    AddDocumentRequest docWithTimestamp =
        AddDocumentRequest.newBuilder()
            .setIndexName(DEFAULT_TEST_INDEX)
            .putFields("doc_id", MultiValuedField.newBuilder().addValue("1").build())
            .putFields(dateTimeField, MultiValuedField.newBuilder().addValue(dateTimeValue).build())
            .build();

    docs.add(docWithTimestamp);
    try {
      addDocuments(docs.stream());
      fail();
    } catch (RuntimeException e) {
      assertEquals(
          formatAddDocumentsExceptionMessage(dateTimeField, dateTimeValue, dateTimeFormat),
          e.getMessage());
    }
  }

  @Test
  public void testRangeQueryEpochMillisInvalidFormat() {

    String dateTimeValueLower = "2023-01-01";
    String dateTimeValueUpper = "2023-05-11T03:00:01.001+02:00"; // offset is not supported

    try {
      doQuery(
          Query.newBuilder()
              .setRangeQuery(
                  RangeQuery.newBuilder()
                      .setField("timestamp_strict_date_optional_time")
                      .setLower(dateTimeValueLower)
                      .setUpper(dateTimeValueUpper)
                      .build())
              .build(),
          List.of("doc_id"));
    } catch (RuntimeException e) {
      assertEquals(
          String.format(
              "INTERNAL: Error while trying to execute search for index test_index. check logs for full searchRequest.\n"
                  + "Text \'%s\' could not be parsed, unparsed text found at index 23",
              dateTimeValueUpper),
          e.getMessage());
    }
  }

  @Test
  public void testRangeQueryDateOptionalTime() {

    String dateTimeValueLower = "I'm not a long";
    String dateTimeValueUpper = "34234234.4234234";

    try {
      doQuery(
          Query.newBuilder()
              .setRangeQuery(
                  RangeQuery.newBuilder()
                      .setField("timestamp_epoch_millis")
                      .setLower(dateTimeValueLower)
                      .setUpper(dateTimeValueUpper)
                      .build())
              .build(),
          List.of("doc_id"));
    } catch (RuntimeException e) {
      assertEquals(
          String.format(
              "INTERNAL: Error while trying to execute search for index test_index. check logs for full searchRequest.\n"
                  + "For input string: \"%s\"",
              dateTimeValueLower),
          e.getMessage());
    }
  }

  @Test
  public void testRangeQueryStringDateTimeInvalidFormat() {

    String dateTimeValueLower = "34234234.4234234";
    String dateTimeValueUpper = "I'm not a correct date string";

    try {
      doQuery(
          Query.newBuilder()
              .setRangeQuery(
                  RangeQuery.newBuilder()
                      .setField("timestamp_string_format")
                      .setLower(dateTimeValueLower)
                      .setUpper(dateTimeValueUpper)
                      .build())
              .build(),
          List.of("doc_id"));
    } catch (RuntimeException e) {
      assertEquals(
          String.format(
              "INTERNAL: Error while trying to execute search for index test_index. check logs for full searchRequest.\n"
                  + "Text '%s' could not be parsed at index 0",
              dateTimeValueLower),
          e.getMessage());
    }
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive() {
    rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis");
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive_docValues() {
    rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis.dv");
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive_searchable() {
    rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis.search");
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive_multiDocValues() {
    rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis.mv_dv");
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive_multiSearchable() {
    rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis.mv_search");
  }

  @Test
  public void testRangeQueryWithCombinationOfSpecifiedBoundsAndExclusive_unsupported() {
    try {
      rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive("timestamp_epoch_millis.none");
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage()
              .contains(
                  "Range query requires field to be searchable or have doc values: timestamp_epoch_millis.none"));
    }
  }

  private void rangeQueryWithCombinationOfSpecifiedBoundsAndExclusive(String dateFieldName) {

    // Both bounds defined

    // Both inclusive
    RangeQuery rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1610742000")
            .setUpper("1613742000")
            .build();
    assertRangeQuery(rangeQuery, "2", "1", "3", "4");

    // Lower exclusive, upper inclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1610742000")
            .setUpper("1613742000")
            .setLowerExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "1", "3", "4");

    // Lower inclusive, upper exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1610742000")
            .setUpper("1613742000")
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "2", "1", "3");

    // Both exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1610742000")
            .setUpper("1613742000")
            .setLowerExclusive(true)
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "1", "3");

    // Only upper bound defined

    // Both inclusive
    rangeQuery = RangeQuery.newBuilder().setField(dateFieldName).setUpper("1612742000").build();
    assertRangeQuery(rangeQuery, "0", "2", "1", "3");

    // Lower exclusive, upper inclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setUpper("1612742000")
            .setLowerExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "2", "1", "3");

    // Lower inclusive, upper exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setUpper("1612742000")
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "0", "2", "1");

    // Both exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setUpper("1612742000")
            .setLowerExclusive(true)
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "2", "1");

    // Only lower bound defined

    // Both inclusive
    rangeQuery = RangeQuery.newBuilder().setField(dateFieldName).setLower("1611742000").build();
    assertRangeQuery(rangeQuery, "1", "3", "4", "5", "6");

    // Lower exclusive, upper inclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1611742000")
            .setLowerExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "3", "4", "5", "6");

    // Lower inclusive, upper exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1611742000")
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "1", "3", "4", "6");

    // Both exclusive
    rangeQuery =
        RangeQuery.newBuilder()
            .setField(dateFieldName)
            .setLower("1611742000")
            .setLowerExclusive(true)
            .setUpperExclusive(true)
            .build();
    assertRangeQuery(rangeQuery, "3", "4", "6");
  }

  @Test
  public void testTermQuery_searchAndDV() {
    TermQuery termQuery =
        TermQuery.newBuilder()
            .setField("timestamp_epoch_millis")
            .setTextValue("1611742000")
            .build();
    assertTermQuery(termQuery, "1");

    termQuery =
        TermQuery.newBuilder().setField("timestamp_epoch_millis").setLongValue(1611742000).build();
    assertTermQuery(termQuery, "1");
  }

  @Test
  public void testTermQuery_stringFormat() {
    TermQuery termQuery =
        TermQuery.newBuilder()
            .setField("timestamp_string_format")
            .setTextValue("2021-02-15 20:20:00")
            .build();
    assertTermQuery(termQuery, "3");

    termQuery =
        TermQuery.newBuilder()
            .setField("timestamp_string_format")
            .setLongValue(1613420400000L)
            .build();
    assertTermQuery(termQuery, "3");
  }

  @Test
  public void testTermQuery_searchOnlySingle() {
    TermQuery termQuery =
        TermQuery.newBuilder().setField("single_stored").setTextValue("1611742000").build();
    assertTermQuery(termQuery, "1");

    termQuery = TermQuery.newBuilder().setField("single_stored").setLongValue(1611742000).build();
    assertTermQuery(termQuery, "1");
  }

  @Test
  public void testTermQuery_searchOnlyMulti() {
    TermQuery termQuery =
        TermQuery.newBuilder().setField("multi_stored").setTextValue("1613742002").build();
    assertTermQuery(termQuery, "4");

    termQuery = TermQuery.newBuilder().setField("multi_stored").setLongValue(1613742002).build();
    assertTermQuery(termQuery, "4");
  }

  @Test
  public void testTermQuery_dvOnlySingle() {
    TermQuery termQuery =
        TermQuery.newBuilder().setField("dv_only_single").setTextValue("1611742000").build();
    assertTermQuery(termQuery, "1");

    termQuery = TermQuery.newBuilder().setField("dv_only_single").setLongValue(1611742000).build();
    assertTermQuery(termQuery, "1");
  }

  @Test
  public void testTermQuery_dvOnlyMulti() {
    TermQuery termQuery =
        TermQuery.newBuilder().setField("dv_only_multi").setTextValue("1613742002").build();
    assertTermQuery(termQuery, "4");

    termQuery = TermQuery.newBuilder().setField("dv_only_multi").setLongValue(1613742002).build();
    assertTermQuery(termQuery, "4");
  }

  @Test
  public void testTermQuery_noSearchOrDV() {
    try {
      TermQuery termQuery =
          TermQuery.newBuilder().setField("stored_only").setTextValue("1611742000").build();
      assertTermQuery(termQuery);
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage()
              .contains(
                  "Term query requires field to be searchable or have doc values: stored_only"));
    }
  }

  @Test
  public void testTermInSetQuery_searchAndDV() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("timestamp_epoch_millis")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("1611742000")
                    .addTerms("1612742000")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("timestamp_epoch_millis")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1611742000)
                    .addTerms(1612742000)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");
  }

  @Test
  public void testTermInSetQuery_stringFormat() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("timestamp_string_format")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("2021-02-15 20:20:00")
                    .addTerms("2021-03-15 20:20:00")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("timestamp_string_format")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1613420400000L)
                    .addTerms(1615839600000L)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");
  }

  @Test
  public void testTermInSetQuery_searchOnlySingle() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("single_stored")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("1611742000")
                    .addTerms("1612742000")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("single_stored")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1611742000)
                    .addTerms(1612742000)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");
  }

  @Test
  public void testTermInSetQuery_searchOnlyMulti() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("multi_stored")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("1612742002")
                    .addTerms("1613742002")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("multi_stored")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1612742002)
                    .addTerms(1613742002)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");
  }

  @Test
  public void testTermInSetQuery_dvOnlySingle() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("dv_only_single")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("1611742000")
                    .addTerms("1612742000")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("dv_only_single")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1611742000)
                    .addTerms(1612742000)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "1", "3");
  }

  @Test
  public void testTermInSetQuery_dvOnlyMulti() {
    TermInSetQuery termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("dv_only_multi")
            .setTextTerms(
                TermInSetQuery.TextTerms.newBuilder()
                    .addTerms("1612742002")
                    .addTerms("1613742002")
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");

    termInSetQuery =
        TermInSetQuery.newBuilder()
            .setField("dv_only_multi")
            .setLongTerms(
                TermInSetQuery.LongTerms.newBuilder()
                    .addTerms(1612742002)
                    .addTerms(1613742002)
                    .build())
            .build();
    assertTermInSetQuery(termInSetQuery, "3", "4");
  }

  @Test
  public void testTermInSetQuery_noSearchOrDV() {
    try {
      TermInSetQuery termInSetQuery =
          TermInSetQuery.newBuilder()
              .setField("stored_only")
              .setTextTerms(
                  TermInSetQuery.TextTerms.newBuilder()
                      .addTerms("1611742000")
                      .addTerms("1612742000")
                      .build())
              .build();
      assertTermInSetQuery(termInSetQuery);
      fail();
    } catch (StatusRuntimeException e) {
      assertTrue(
          e.getMessage()
              .contains(
                  "Term in set query requires field to be searchable or have doc values: stored_only"));
    }
  }

  private void assertRangeQuery(RangeQuery rangeQuery, String... expectedIds) {
    String idFieldName = "doc_id";
    Query query = Query.newBuilder().setRangeQuery(rangeQuery).build();
    SearchResponse searchResponse = doQuery(query, List.of(idFieldName));
    assertEquals(expectedIds.length, searchResponse.getHitsCount());
    List<String> actualValues =
        searchResponse.getHitsList().stream()
            .map(
                hit ->
                    hit.getFieldsMap().get(idFieldName).getFieldValueList().get(0).getTextValue())
            .sorted()
            .collect(Collectors.toList());
    List<String> expected = Arrays.asList(expectedIds);
    expected.sort(Comparator.comparing(Function.identity()));
    assertEquals(expected, actualValues);
  }

  private void assertTermQuery(TermQuery termQuery, String... expectedIds) {
    String idFieldName = "doc_id";
    Query query = Query.newBuilder().setTermQuery(termQuery).build();
    SearchResponse searchResponse = doQuery(query, List.of(idFieldName));
    assertEquals(expectedIds.length, searchResponse.getHitsCount());
    List<String> actualValues =
        searchResponse.getHitsList().stream()
            .map(
                hit ->
                    hit.getFieldsMap().get(idFieldName).getFieldValueList().get(0).getTextValue())
            .sorted()
            .collect(Collectors.toList());
    List<String> expected = Arrays.asList(expectedIds);
    expected.sort(Comparator.comparing(Function.identity()));
    assertEquals(expected, actualValues);
  }

  private void assertTermInSetQuery(TermInSetQuery termInSetQuery, String... expectedIds) {
    String idFieldName = "doc_id";
    Query query = Query.newBuilder().setTermInSetQuery(termInSetQuery).build();
    SearchResponse searchResponse = doQuery(query, List.of(idFieldName));
    assertEquals(expectedIds.length, searchResponse.getHitsCount());
    List<String> actualValues =
        searchResponse.getHitsList().stream()
            .map(
                hit ->
                    hit.getFieldsMap().get(idFieldName).getFieldValueList().get(0).getTextValue())
            .sorted()
            .collect(Collectors.toList());
    List<String> expected = Arrays.asList(expectedIds);
    expected.sort(Comparator.comparing(Function.identity()));
    assertEquals(expected, actualValues);
  }

  private SearchResponse doQuery(Query query, List<String> fields) {
    return getGrpcServer()
        .getBlockingStub()
        .search(
            SearchRequest.newBuilder()
                .setIndexName(DEFAULT_TEST_INDEX)
                .setStartHit(0)
                .setTopHits(10)
                .addAllRetrieveFields(fields)
                .setQuery(query)
                .build());
  }

  private void assertFields(SearchResponse response, String... expectedIds) {
    assertDataFields(response, "doc_id", expectedIds);
  }

  private void assertDataFields(
      SearchResponse response, String fieldName, String... expectedValues) {
    Set<String> seenSet = new HashSet<>();
    for (SearchResponse.Hit hit : response.getHitsList()) {
      String id = hit.getFieldsOrThrow(fieldName).getFieldValue(0).getTextValue();
      seenSet.add(id);
    }
    Set<String> expectedSet = new HashSet<>(Arrays.asList(expectedValues));
    assertEquals(seenSet, expectedSet);
  }

  private String formatAddDocumentsExceptionMessage(
      String dateTimeField, String dateTimeValue, String dateTimeFormat) {
    return String.format(
        "io.grpc.StatusRuntimeException: INTERNAL: error while trying to addDocuments \n"
            + "%s could not parse %s as date_time with format %s",
        dateTimeField, dateTimeValue, dateTimeFormat);
  }

  @Test
  public void testCreateUpdatedFieldDef() {
    DateTimeFieldDef fieldDef =
        createFieldDef(Field.newBuilder().setName("field").setStoreDocValues(true).build());
    FieldDef updatedField =
        fieldDef.createUpdatedFieldDef(
            "field",
            Field.newBuilder().setStoreDocValues(false).build(),
            mock(FieldDefCreator.FieldDefCreatorContext.class));
    assertTrue(updatedField instanceof DateTimeFieldDef);
    DateTimeFieldDef updatedFieldDef = (DateTimeFieldDef) updatedField;

    assertNotSame(fieldDef, updatedFieldDef);
    assertEquals("field", updatedFieldDef.getName());
    assertTrue(fieldDef.hasDocValues());
    assertFalse(updatedFieldDef.hasDocValues());
  }

  private static final String EPOCH_MILLIS = "epoch_millis";
  private static final String STRICT_DATE_OPTIONAL_TIME = "strict_date_optional_time";

  private Field.Builder fieldBuilder(String format) {
    return Field.newBuilder().setName("test_field").setDateTimeFormat(format);
  }

  @Test
  public void testGetType() {
    assertEquals("DATE_TIME", createFieldDef(fieldBuilder(EPOCH_MILLIS).build()).getType());
  }

  @Test
  public void testAnalyzerNotAllowed() {
    Analyzer analyzer = Analyzer.newBuilder().setPredefined("standard").build();
    for (Field field :
        List.of(
            fieldBuilder(EPOCH_MILLIS).setAnalyzer(analyzer).build(),
            fieldBuilder(EPOCH_MILLIS).setIndexAnalyzer(analyzer).build(),
            fieldBuilder(EPOCH_MILLIS).setSearchAnalyzer(analyzer).build())) {
      IllegalArgumentException e =
          assertThrows(IllegalArgumentException.class, () -> createFieldDef(field));
      assertEquals("no analyzer allowed on datetime field", e.getMessage());
    }
  }

  @Test
  public void testInvalidDateTimeFormatPattern() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> createFieldDef(fieldBuilder("yyyy-MM-dd'T").build()));
    assertEquals("dateTimeFormat could not parse pattern", e.getMessage());
    assertTrue(e.getCause() instanceof IllegalArgumentException);
  }

  @Test
  public void testFacetType_noFacets() {
    DateTimeFieldDef fieldDef = createFieldDef(fieldBuilder(EPOCH_MILLIS).build());
    assertEquals(IndexableFieldDef.FacetValueType.NO_FACETS, fieldDef.getFacetValueType());
  }

  @Test
  public void testFacetType_flat() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setFacet(FacetType.FLAT).build());
    assertEquals(IndexableFieldDef.FacetValueType.FLAT, fieldDef.getFacetValueType());

    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of("1000"), List.of());
    assertFacetField(document, "1000");
  }

  @Test
  public void testFacetType_hierarchy() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setFacet(FacetType.HIERARCHY).build());
    assertEquals(IndexableFieldDef.FacetValueType.HIERARCHY, fieldDef.getFacetValueType());

    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of("2000"), List.of());
    assertFacetField(document, "2000");
  }

  @Test
  public void testFacetType_hierarchyStored() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createFieldDef(
                    fieldBuilder(EPOCH_MILLIS)
                        .setFacet(FacetType.HIERARCHY)
                        .setStore(true)
                        .build()));
    assertEquals("facet=hierarchy fields cannot have store=true", e.getMessage());
  }

  @Test
  public void testFacetType_numericRange() {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(EPOCH_MILLIS).setFacet(FacetType.NUMERIC_RANGE).setSearch(true).build());
    assertEquals(IndexableFieldDef.FacetValueType.NUMERIC_RANGE, fieldDef.getFacetValueType());

    // numeric range facets are computed from the indexed values, no facet field is added
    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of("3000"), List.of());
    for (IndexableField field : document.getFields()) {
      assertFalse(field instanceof FacetField);
    }
  }

  @Test
  public void testFacetType_numericRangeNotSearchable() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createFieldDef(
                    fieldBuilder(EPOCH_MILLIS)
                        .setFacet(FacetType.NUMERIC_RANGE)
                        .setSearch(false)
                        .build()));
    assertEquals("facet=numericRange fields must have search=true", e.getMessage());
  }

  @Test
  public void testFacetType_sortedSetDocValues() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                createFieldDef(
                    fieldBuilder(EPOCH_MILLIS).setFacet(FacetType.SORTED_SET_DOC_VALUES).build()));
    assertEquals("facet=SORTED_SET_DOC_VALUES can work only for TEXT fields", e.getMessage());
  }

  private void assertFacetField(Document document, String expectedValue) {
    List<FacetField> facetFields =
        document.getFields().stream()
            .filter(f -> f instanceof FacetField)
            .map(f -> (FacetField) f)
            .collect(Collectors.toList());
    assertEquals(1, facetFields.size());
    assertEquals("test_field", facetFields.get(0).dim);
    assertEquals(List.of(expectedValue), Arrays.asList(facetFields.get(0).path));
  }

  @Test
  public void testParseDocumentField_singleValued() {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(STRICT_DATE_OPTIONAL_TIME)
                .setSearch(true)
                .setStore(true)
                .setStoreDocValues(true)
                .build());
    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of("2021-01-27T10:06:40"), List.of());
    long expected = 1611742000000L;

    IndexableField[] fields = document.getFields("test_field");
    assertEquals(3, fields.length);
    assertTrue(fields[0] instanceof NumericDocValuesField);
    assertEquals(expected, fields[0].numericValue().longValue());
    assertTrue(fields[1] instanceof LongPoint);
    assertEquals(expected, fields[1].numericValue().longValue());
    assertTrue(fields[2] instanceof FieldWithData);
    assertEquals(expected, fields[2].storedValue().getLongValue());
  }

  @Test
  public void testParseDocumentField_multiValued() {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(EPOCH_MILLIS).setMultiValued(true).setStoreDocValues(true).build());
    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of("1000", "2000"), List.of());

    IndexableField[] fields = document.getFields("test_field");
    assertEquals(2, fields.length);
    assertTrue(fields[0] instanceof SortedNumericDocValuesField);
    assertEquals(1000L, fields[0].numericValue().longValue());
    assertTrue(fields[1] instanceof SortedNumericDocValuesField);
    assertEquals(2000L, fields[1].numericValue().longValue());
  }

  @Test
  public void testParseDocumentField_multipleValuesInSingleValuedField() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setStoreDocValues(true).build());
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> fieldDef.parseDocumentField(new Document(), List.of("1000", "2000"), List.of()));
    assertEquals(
        "Cannot index multiple values into single value field: test_field", e.getMessage());
  }

  @Test
  public void testGetSortField_singleValued() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setStoreDocValues(true).build());
    SortField sortField =
        fieldDef.getSortField(SortType.newBuilder().setFieldName("test_field").build());
    assertEquals(SortField.class, sortField.getClass());
    assertEquals("test_field", sortField.getField());
    assertEquals(SortField.Type.LONG, sortField.getType());
    assertFalse(sortField.getReverse());
    assertEquals(Long.MIN_VALUE, sortField.getMissingValue());
  }

  @Test
  public void testGetSortField_missingLast() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setStoreDocValues(true).build());
    SortField sortField =
        fieldDef.getSortField(
            SortType.newBuilder().setFieldName("test_field").setMissingLast(true).build());
    assertEquals(Long.MAX_VALUE, sortField.getMissingValue());
  }

  @Test
  public void testGetSortField_multiValued() {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(EPOCH_MILLIS).setMultiValued(true).setStoreDocValues(true).build());
    SortField sortField =
        fieldDef.getSortField(
            SortType.newBuilder()
                .setFieldName("test_field")
                .setSelector(Selector.MAX)
                .setReverse(true)
                .setMissingLast(true)
                .build());
    assertTrue(sortField instanceof SortedNumericSortField);
    SortedNumericSortField sortedNumericSortField = (SortedNumericSortField) sortField;
    assertEquals("test_field", sortedNumericSortField.getField());
    assertEquals(SortField.Type.LONG, sortedNumericSortField.getNumericType());
    assertEquals(SortedNumericSelector.Type.MAX, sortedNumericSortField.getSelector());
    assertTrue(sortedNumericSortField.getReverse());
    assertEquals(Long.MAX_VALUE, sortedNumericSortField.getMissingValue());
  }

  @Test
  public void testGetSortField_multiValuedInvalidSelector() {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(EPOCH_MILLIS).setMultiValued(true).setStoreDocValues(true).build());
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                fieldDef.getSortField(
                    SortType.newBuilder()
                        .setFieldName("test_field")
                        .setSelector(Selector.MIDDLE_MIN)
                        .build()));
    assertEquals(
        "selector must be min or max for multi-valued numeric sort fields", e.getMessage());
  }

  @Test
  public void testGetSortField_noDocValues() {
    DateTimeFieldDef fieldDef = createFieldDef(fieldBuilder(EPOCH_MILLIS).setSearch(true).build());
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> fieldDef.getSortField(SortType.newBuilder().setFieldName("test_field").build()));
    assertEquals("Sort field requires field to have doc values: test_field", e.getMessage());
  }

  @Test
  public void testParseLastValue() {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setStoreDocValues(true).build());
    assertEquals(1611742000000L, fieldDef.parseLastValue("1611742000000"));
  }

  @Test
  public void testGetDocValues_noDocValues() {
    DateTimeFieldDef fieldDef = createFieldDef(fieldBuilder(EPOCH_MILLIS).setSearch(true).build());
    IllegalStateException e =
        assertThrows(
            IllegalStateException.class,
            () -> fieldDef.getDocValues(mock(LeafReaderContext.class)));
    assertEquals("Unsupported doc value type NONE for field test_field", e.getMessage());
  }

  private DateTimeFieldDef searchAndDocValuesField(String format) {
    return createFieldDef(fieldBuilder(format).setSearch(true).setStoreDocValues(true).build());
  }

  private static org.apache.lucene.search.Query expectedRangeQuery(long lower, long upper) {
    return new IndexOrDocValuesQuery(
        LongPoint.newRangeQuery("test_field", lower, upper),
        SortedNumericDocValuesField.newSlowRangeQuery("test_field", lower, upper));
  }

  @Test
  public void testRangeQuery_epochMillis() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(EPOCH_MILLIS);
    assertEquals(
        expectedRangeQuery(1000L, 2000L),
        fieldDef.getRangeQuery(
            RangeQuery.newBuilder()
                .setField("test_field")
                .setLower("1000")
                .setUpper("2000")
                .build()));
  }

  @Test
  public void testRangeQuery_exclusiveBounds() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(STRICT_DATE_OPTIONAL_TIME);
    long lower = 1609459200000L; // 2021-01-01T00:00:00Z
    long upper = 1609545600000L; // 2021-01-02T00:00:00Z
    assertEquals(
        expectedRangeQuery(lower + 1, upper - 1),
        fieldDef.getRangeQuery(
            RangeQuery.newBuilder()
                .setField("test_field")
                .setLower("2021-01-01")
                .setUpper("2021-01-02T00:00:00")
                .setLowerExclusive(true)
                .setUpperExclusive(true)
                .build()));
  }

  @Test
  public void testRangeQuery_customFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField("yyyy-MM-dd HH:mm:ss");
    assertEquals(
        expectedRangeQuery(1609459200000L, 1609459201000L),
        fieldDef.getRangeQuery(
            RangeQuery.newBuilder()
                .setField("test_field")
                .setLower("2021-01-01 00:00:00")
                .setUpper("2021-01-01 00:00:01")
                .build()));
  }

  @Test
  public void testRangeQuery_lowerGreaterThanUpper() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(EPOCH_MILLIS);
    RangeQuery rangeQuery =
        RangeQuery.newBuilder().setField("test_field").setLower("2000").setUpper("1000").build();
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> fieldDef.getRangeQuery(rangeQuery));
    assertTrue(
        e.getMessage().startsWith("Lower value is higher than upper value for RangeQuery: "));
  }

  @Test
  public void testRangeQuery_equalBoundsBothExclusive() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(EPOCH_MILLIS);
    RangeQuery rangeQuery =
        RangeQuery.newBuilder()
            .setField("test_field")
            .setLower("1000")
            .setUpper("1000")
            .setLowerExclusive(true)
            .setUpperExclusive(true)
            .build();
    assertThrows(IllegalArgumentException.class, () -> fieldDef.getRangeQuery(rangeQuery));
  }

  private void assertDocValues(
      DateTimeFieldDef fieldDef,
      List<String> values,
      Class<?> expectedClass,
      List<Instant> expectedValues)
      throws IOException {
    try (ByteBuffersDirectory directory = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
      Document document = new Document();
      fieldDef.parseDocumentField(document, values, List.of());
      writer.addDocument(document);
      writer.commit();
      try (DirectoryReader reader = DirectoryReader.open(directory)) {
        LoadedDocValues<Instant> docValues = fieldDef.getDocValues(reader.leaves().get(0));
        assertEquals(expectedClass, docValues.getClass());
        docValues.setDocId(0);
        assertEquals(expectedValues, new ArrayList<>(docValues));
      }
    }
  }

  @Test
  public void testGetDocValues_singleValued() throws IOException {
    DateTimeFieldDef fieldDef =
        createFieldDef(fieldBuilder(EPOCH_MILLIS).setStoreDocValues(true).build());
    assertDocValues(
        fieldDef,
        List.of("1611742000000"),
        LoadedDocValues.SingleDateTime.class,
        List.of(Instant.ofEpochMilli(1611742000000L)));
  }

  @Test
  public void testGetDocValues_multiValued() throws IOException {
    DateTimeFieldDef fieldDef =
        createFieldDef(
            fieldBuilder(EPOCH_MILLIS).setMultiValued(true).setStoreDocValues(true).build());
    assertDocValues(
        fieldDef,
        List.of("2000", "1000"),
        LoadedDocValues.SortedDateTimes.class,
        List.of(Instant.ofEpochMilli(1000), Instant.ofEpochMilli(2000)));
  }

  private static final String OFFSET_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX";
  // 2020-01-01T00:00:00+05:00
  private static final long OFFSET_EXPECTED_MILLIS =
      Instant.parse("2019-12-31T19:00:00Z").toEpochMilli();

  private static long indexedValue(DateTimeFieldDef fieldDef, String value) {
    Document document = new Document();
    fieldDef.parseDocumentField(document, List.of(value), List.of());
    return document.getFields("test_field")[0].numericValue().longValue();
  }

  @Test
  public void testParseDocumentField_offsetFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(OFFSET_FORMAT);
    assertEquals(OFFSET_EXPECTED_MILLIS, indexedValue(fieldDef, "2020-01-01T00:00:00+05:00"));
    assertEquals(
        Instant.parse("2020-01-01T03:30:00Z").toEpochMilli(),
        indexedValue(fieldDef, "2020-01-01T00:00:00-03:30"));
    assertEquals(
        Instant.parse("2020-01-01T00:00:00Z").toEpochMilli(),
        indexedValue(fieldDef, "2020-01-01T00:00:00Z"));
  }

  @Test
  public void testParseDocumentField_rfc822OffsetFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField("yyyy-MM-dd HH:mm:ss Z");
    assertEquals(OFFSET_EXPECTED_MILLIS, indexedValue(fieldDef, "2020-01-01 00:00:00 +0500"));
  }

  @Test
  public void testParseDocumentField_zoneIdFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField("yyyy-MM-dd HH:mm:ss VV");
    // America/New_York is UTC-5 in January
    assertEquals(
        Instant.parse("2020-01-01T05:00:00Z").toEpochMilli(),
        indexedValue(fieldDef, "2020-01-01 00:00:00 America/New_York"));
    // and UTC-4 in July
    assertEquals(
        Instant.parse("2020-07-01T04:00:00Z").toEpochMilli(),
        indexedValue(fieldDef, "2020-07-01 00:00:00 America/New_York"));
  }

  @Test
  public void testParseDocumentField_noOffsetDefaultsToUtc() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField("yyyy-MM-dd HH:mm:ss");
    assertEquals(
        Instant.parse("2020-01-01T00:00:00Z").toEpochMilli(),
        indexedValue(fieldDef, "2020-01-01 00:00:00"));
    DateTimeFieldDef strictFieldDef = searchAndDocValuesField(STRICT_DATE_OPTIONAL_TIME);
    assertEquals(
        Instant.parse("2020-01-01T00:00:00Z").toEpochMilli(),
        indexedValue(strictFieldDef, "2020-01-01T00:00:00"));
    assertEquals(
        Instant.parse("2020-01-01T00:00:00Z").toEpochMilli(),
        indexedValue(strictFieldDef, "2020-01-01"));
  }

  @Test
  public void testParseDocumentField_strictDateOptionalTimeRejectsOffset() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(STRICT_DATE_OPTIONAL_TIME);
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> indexedValue(fieldDef, "2020-01-01T00:00:00+05:00"));
    assertEquals(
        "test_field could not parse 2020-01-01T00:00:00+05:00 as date_time with format "
            + STRICT_DATE_OPTIONAL_TIME,
        e.getMessage());
  }

  @Test
  public void testTermQuery_offsetFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(OFFSET_FORMAT);
    assertEquals(
        fieldDef.getTermQueryFromLongValue(OFFSET_EXPECTED_MILLIS),
        fieldDef.getTermQueryFromTextValue("2020-01-01T00:00:00+05:00"));
    assertEquals(
        fieldDef.getTermInSetQueryFromLongValues(List.of(OFFSET_EXPECTED_MILLIS)),
        fieldDef.getTermInSetQueryFromTextValues(List.of("2020-01-01T00:00:00+05:00")));
  }

  @Test
  public void testRangeQuery_offsetFormat() {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(OFFSET_FORMAT);
    assertEquals(
        expectedRangeQuery(OFFSET_EXPECTED_MILLIS, OFFSET_EXPECTED_MILLIS + 3600000L),
        fieldDef.getRangeQuery(
            RangeQuery.newBuilder()
                .setField("test_field")
                .setLower("2020-01-01T00:00:00+05:00")
                .setUpper("2019-12-31T20:00:00Z")
                .build()));
  }

  @Test
  public void testRangeQuery_offsetDocMatchesUtcRange() throws IOException {
    DateTimeFieldDef fieldDef = searchAndDocValuesField(OFFSET_FORMAT);
    try (ByteBuffersDirectory directory = new ByteBuffersDirectory();
        IndexWriter writer = new IndexWriter(directory, new IndexWriterConfig())) {
      Document document = new Document();
      fieldDef.parseDocumentField(document, List.of("2020-01-01T00:00:00+05:00"), List.of());
      writer.addDocument(document);
      writer.commit();
      try (DirectoryReader reader = DirectoryReader.open(directory)) {
        IndexSearcher searcher = new IndexSearcher(reader);
        org.apache.lucene.search.Query covering =
            fieldDef.getRangeQuery(
                RangeQuery.newBuilder()
                    .setField("test_field")
                    .setLower("2019-12-31T18:30:00Z")
                    .setUpper("2019-12-31T19:30:00Z")
                    .build());
        assertEquals(1, searcher.count(covering));
        org.apache.lucene.search.Query utcMidnight =
            fieldDef.getRangeQuery(
                RangeQuery.newBuilder()
                    .setField("test_field")
                    .setLower("2019-12-31T23:30:00Z")
                    .setUpper("2020-01-01T00:30:00Z")
                    .build());
        assertEquals(0, searcher.count(utcMidnight));
      }
    }
  }
}
