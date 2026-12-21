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
package com.yelp.nrtsearch.server.search.sort;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.field.AtomFieldDef;
import com.yelp.nrtsearch.server.field.DateTimeFieldDef;
import com.yelp.nrtsearch.server.field.DoubleFieldDef;
import com.yelp.nrtsearch.server.field.FieldDef;
import com.yelp.nrtsearch.server.field.FieldDefCreator;
import com.yelp.nrtsearch.server.field.TextFieldDef;
import com.yelp.nrtsearch.server.grpc.Field;
import com.yelp.nrtsearch.server.grpc.LastHitInfo;
import com.yelp.nrtsearch.server.grpc.QuerySortField;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.CompositeFieldValue;
import com.yelp.nrtsearch.server.grpc.SearchResponse.Hit.FieldValue;
import com.yelp.nrtsearch.server.grpc.SortFields;
import com.yelp.nrtsearch.server.grpc.SortType;
import com.yelp.nrtsearch.server.handler.SearchHandler;
import com.yelp.nrtsearch.server.similarity.SimilarityCreator;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.BytesRef;
import org.junit.BeforeClass;
import org.junit.Test;

public class SortParserTest {
  private static Map<String, FieldDef> queryFields;

  @BeforeClass
  public static void init() {
    SimilarityCreator.initialize(
        new NrtsearchConfig(new ByteArrayInputStream("node: node1".getBytes())),
        Collections.emptyList());
    FieldDefCreator.FieldDefCreatorContext context =
        mock(FieldDefCreator.FieldDefCreatorContext.class);
    queryFields =
        Map.of(
            "date",
            new DateTimeFieldDef(
                "date",
                Field.newBuilder()
                    .setDateTimeFormat("epoch_millis")
                    .setStoreDocValues(true)
                    .build(),
                context),
            "double",
            new DoubleFieldDef(
                "double", Field.newBuilder().setStoreDocValues(true).build(), context),
            "atom",
            new AtomFieldDef("atom", Field.newBuilder().setStoreDocValues(true).build(), context),
            "text",
            new TextFieldDef("text", Field.newBuilder().setSearch(true).build(), context));
  }

  private static SortType sortType(String name) {
    return SortType.newBuilder().setFieldName(name).build();
  }

  private static SortType reverseSortType(String name) {
    return SortType.newBuilder().setFieldName(name).setReverse(true).build();
  }

  private static QuerySortField querySortField(String... names) {
    SortFields.Builder builder = SortFields.newBuilder();
    for (String name : names) {
      builder.addSortedFields(sortType(name));
    }
    return QuerySortField.newBuilder().setFields(builder).build();
  }

  private static CompositeFieldValue extract(SortField sortField, Object value) {
    return SortParser.DEFAULT_SORT_VALUE_EXTRACTOR.apply(sortField, value);
  }

  private static FieldValue single(CompositeFieldValue value) {
    assertEquals(1, value.getFieldValueCount());
    return value.getFieldValue(0);
  }

  @Test
  public void testParseSort_docIdAndScore() throws Exception {
    Sort sort =
        SortParser.parseSort(
            List.of(
                sortType("docid"),
                reverseSortType("docid"),
                sortType("score"),
                reverseSortType("score")),
            queryFields);
    SortField[] sortFields = sort.getSort();
    assertEquals(4, sortFields.length);
    assertSame(SortField.FIELD_DOC, sortFields[0]);
    assertEquals(new SortField(null, SortField.Type.DOC, true), sortFields[1]);
    assertSame(SortField.FIELD_SCORE, sortFields[2]);
    assertEquals(new SortField(null, SortField.Type.SCORE, true), sortFields[3]);
  }

  @Test
  public void testParseSort_field() throws Exception {
    Sort sort = SortParser.parseSort(List.of(reverseSortType("date")), queryFields);
    assertEquals(1, sort.getSort().length);
    assertEquals("date", sort.getSort()[0].getField());
    assertEquals(SortField.Type.LONG, sort.getSort()[0].getType());
    assertTrue(sort.getSort()[0].getReverse());
  }

  @Test
  public void testParseSort_unknownField() {
    SearchHandler.SearchHandlerException e =
        assertThrows(
            SearchHandler.SearchHandlerException.class,
            () -> SortParser.parseSort(List.of(sortType("unknown")), queryFields));
    assertEquals(
        "field: unknown was not registered and was not specified as a virtualField",
        e.getMessage());
  }

  @Test
  public void testParseSort_notSortable() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SortParser.parseSort(List.of(sortType("text")), queryFields));
    assertEquals("field: text does not support sorting", e.getMessage());
  }

  @Test
  public void testParseLastHitInfo_docIdAndScore() {
    LastHitInfo lastHitInfo =
        LastHitInfo.newBuilder()
            .setLastDocId(7)
            .setLastScore(2.5f)
            .addLastFieldValues("7")
            .addLastFieldValues("2.5")
            .build();
    FieldDoc fieldDoc =
        SortParser.parseLastHitInfo(lastHitInfo, querySortField("docid", "score"), queryFields);
    assertEquals(7, fieldDoc.doc);
    assertEquals(2.5f, fieldDoc.score, 0);
    assertArrayEquals(new Object[] {7, 2.5f}, fieldDoc.fields);
  }

  @Test
  public void testParseLastHitInfo_fieldValues() {
    LastHitInfo lastHitInfo =
        LastHitInfo.newBuilder()
            .addLastFieldValues("1611742000000")
            .addLastFieldValues(SortParser.NULL_SORT_VALUE)
            .build();
    FieldDoc fieldDoc =
        SortParser.parseLastHitInfo(lastHitInfo, querySortField("date", "double"), queryFields);
    assertArrayEquals(new Object[] {1611742000000L, null}, fieldDoc.fields);
  }

  @Test
  public void testParseLastHitInfo_unknownField() {
    LastHitInfo lastHitInfo = LastHitInfo.newBuilder().addLastFieldValues("1").build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SortParser.parseLastHitInfo(lastHitInfo, querySortField("unknown"), queryFields));
    assertTrue(e.getCause() instanceof SearchHandler.SearchHandlerException);
    assertEquals(
        "field: unknown was not registered and was not specified as a virtualField",
        e.getCause().getMessage());
  }

  @Test
  public void testParseLastHitInfo_notSortable() {
    LastHitInfo lastHitInfo = LastHitInfo.newBuilder().addLastFieldValues("a").build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SortParser.parseLastHitInfo(lastHitInfo, querySortField("text"), queryFields));
    assertEquals("field: text does not support sorting", e.getMessage());
  }

  @Test
  public void testParseLastHitInfo_tooManyValues() {
    LastHitInfo lastHitInfo =
        LastHitInfo.newBuilder().addLastFieldValues("1").addLastFieldValues("2.5").build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SortParser.parseLastHitInfo(lastHitInfo, querySortField("docid"), queryFields));
    assertEquals(
        "searchAfter lastFieldValues count (2) must match the number of sort fields (1)",
        e.getMessage());
  }

  @Test
  public void testParseLastHitInfo_tooFewValues() {
    LastHitInfo lastHitInfo = LastHitInfo.newBuilder().addLastFieldValues("7").build();
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                SortParser.parseLastHitInfo(
                    lastHitInfo, querySortField("docid", "score"), queryFields));
    assertEquals(
        "searchAfter lastFieldValues count (1) must match the number of sort fields (2)",
        e.getMessage());
  }

  @Test
  public void testGetAllSortedValues() {
    SortContext sortContext =
        new SortContext(querySortField("date", "double", "atom", "docid", "score"), queryFields);
    FieldDoc fieldDoc =
        new FieldDoc(3, 1.5f, new Object[] {1611742000000L, 2.75, new BytesRef("abc"), 3, 1.5f});
    Map<String, CompositeFieldValue> values = SortParser.getAllSortedValues(fieldDoc, sortContext);
    assertEquals(5, values.size());
    assertEquals(1611742000000L, single(values.get("date")).getLongValue());
    assertEquals(2.75, single(values.get("double")).getDoubleValue(), 0);
    assertEquals("abc", single(values.get("atom")).getTextValue());
    assertEquals(3, single(values.get("docid")).getIntValue());
    assertEquals(1.5f, single(values.get("score")).getFloatValue(), 0);
  }

  @Test
  public void testGetAllSortedValues_missingValue() {
    SortContext sortContext = new SortContext(querySortField("double"), queryFields);
    FieldDoc fieldDoc = new FieldDoc(0, 0, new Object[] {null});
    Map<String, CompositeFieldValue> values = SortParser.getAllSortedValues(fieldDoc, sortContext);
    assertEquals(0, values.get("double").getFieldValueCount());
  }

  @Test
  public void testGetAllSortedValues_sizeMismatch() {
    SortContext sortContext = new SortContext(querySortField("date", "double"), queryFields);
    FieldDoc fieldDoc = new FieldDoc(0, 0, new Object[] {1L});
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> SortParser.getAllSortedValues(fieldDoc, sortContext));
    assertEquals("Size mismatch between Sort and ScoreDoc: 2 != 1", e.getMessage());
  }

  @Test
  public void testSortValue_int() {
    assertEquals(5, single(extract(new SortField("f", SortField.Type.INT), 5)).getIntValue());
  }

  @Test
  public void testSortValue_long() {
    assertEquals(6L, single(extract(new SortField("f", SortField.Type.LONG), 6L)).getLongValue());
  }

  @Test
  public void testSortValue_double() {
    assertEquals(
        2.25, single(extract(new SortField("f", SortField.Type.DOUBLE), 2.25)).getDoubleValue(), 0);
  }

  @Test
  public void testSortValue_float() {
    assertEquals(
        1.5f, single(extract(new SortField("f", SortField.Type.FLOAT), 1.5f)).getFloatValue(), 0);
  }

  @Test
  public void testSortValue_string() {
    assertEquals(
        "abc",
        single(extract(new SortField("f", SortField.Type.STRING), new BytesRef("abc")))
            .getTextValue());
    assertEquals(
        "def",
        single(extract(new SortField("f", SortField.Type.STRING_VAL), "def")).getTextValue());
  }

  @Test
  public void testSortValue_custom() {
    SortField custom = new SortField("f", SortField.Type.CUSTOM);
    assertEquals(1.25, single(extract(custom, 1.25)).getDoubleValue(), 0);
    assertEquals(2.5f, single(extract(custom, 2.5f)).getFloatValue(), 0);
    assertEquals(3, single(extract(custom, 3)).getIntValue());
    assertEquals(4L, single(extract(custom, 4L)).getLongValue());
    assertEquals(5.5, single(extract(custom, new BigDecimal("5.5"))).getDoubleValue(), 0);

    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> extract(custom, "not a number"));
    assertEquals("Unable to fill sort value: not a number", e.getMessage());
  }

  @Test
  public void testSortValue_unsupportedType() {
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> extract(new SortField("f", SortField.Type.REWRITEABLE), "value"));
    assertEquals("Unable to get value for sort type: REWRITEABLE", e.getMessage());
  }
}
