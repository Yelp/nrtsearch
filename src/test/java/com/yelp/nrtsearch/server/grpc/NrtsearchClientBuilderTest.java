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
package com.yelp.nrtsearch.server.grpc;

import static org.junit.Assert.assertEquals;

import com.google.gson.Gson;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.assertj.core.api.Assertions;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class NrtsearchClientBuilderTest {

  @Test
  public void buildRequest() throws IOException {
    Path filePath = Paths.get("src", "test", "resources", "addDocs.txt");
    int maxBufferLen = 10;
    NrtsearchClientBuilder.AddJsonDocumentsClientBuilder addJsonDocumentsClientBuilder =
        new NrtsearchClientBuilder.AddJsonDocumentsClientBuilder(
            "test_index", new Gson(), filePath, maxBufferLen);
    Stream<AddDocumentRequest> addDocumentRequestStream =
        addJsonDocumentsClientBuilder.buildRequest(filePath);
    List<AddDocumentRequest> addDocumentRequestList =
        addDocumentRequestStream.collect(Collectors.toList());
    AddDocumentRequest firstDoc = addDocumentRequestList.get(0);
    Assertions.assertThat(firstDoc.getIndexNamesList()).containsExactly("test_index");
    assertEquals("first vendor", firstDoc.getFieldsMap().get("vendor_name").getValue(0));
    assertEquals("first again", firstDoc.getFieldsMap().get("vendor_name").getValue(1));
    assertEquals("3", firstDoc.getFieldsMap().get("count").getValue(0));
    AddDocumentRequest secondDoc = addDocumentRequestList.get(1);
    Assertions.assertThat(secondDoc.getIndexNamesList()).containsExactly("test_index");
    assertEquals("second vendor", secondDoc.getFieldsMap().get("vendor_name").getValue(0));
    assertEquals("second again", secondDoc.getFieldsMap().get("vendor_name").getValue(1));
    assertEquals("7", secondDoc.getFieldsMap().get("count").getValue(0));
  }

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private AddDocumentRequest buildSingle(String jsonLine) throws IOException {
    Path filePath = folder.newFile().toPath();
    Files.writeString(filePath, jsonLine + "\n");
    NrtsearchClientBuilder.AddJsonDocumentsClientBuilder builder =
        new NrtsearchClientBuilder.AddJsonDocumentsClientBuilder(
            "test_index", new Gson(), filePath, 10);
    return builder.buildAddDocumentRequest(jsonLine);
  }

  private List<String> values(AddDocumentRequest request, String field) {
    return request.getFieldsMap().get(field).getValueList();
  }

  @Test
  public void testIntegerAbove2Pow53() throws IOException {
    AddDocumentRequest request = buildSingle("{\"id\": 9007199254740993}");
    Assertions.assertThat(values(request, "id")).containsExactly("9007199254740993");
  }

  @Test
  public void testNegativeLargeInteger() throws IOException {
    AddDocumentRequest request = buildSingle("{\"id\": -9007199254740993}");
    Assertions.assertThat(values(request, "id")).containsExactly("-9007199254740993");
  }

  @Test
  public void testLongMaxAndMin() throws IOException {
    AddDocumentRequest request =
        buildSingle("{\"max\": 9223372036854775807, \"min\": -9223372036854775808}");
    Assertions.assertThat(values(request, "max")).containsExactly("9223372036854775807");
    Assertions.assertThat(values(request, "min")).containsExactly("-9223372036854775808");
  }

  @Test
  public void testIntegerBeyondLongRangeNotClamped() throws IOException {
    AddDocumentRequest request = buildSingle("{\"big\": 100000000000000000000}");
    Assertions.assertThat(values(request, "big")).containsExactly("100000000000000000000");
  }

  @Test
  public void testIntegralValue() throws IOException {
    AddDocumentRequest request = buildSingle("{\"count\": 14, \"zero\": 0, \"neg\": -3}");
    Assertions.assertThat(values(request, "count")).containsExactly("14");
    Assertions.assertThat(values(request, "zero")).containsExactly("0");
    Assertions.assertThat(values(request, "neg")).containsExactly("-3");
  }

  @Test
  public void testDecimalsPreserved() throws IOException {
    AddDocumentRequest request =
        buildSingle(
            "{\"a\": 0.1, \"b\": 0.0000001, \"c\": 123456789.123456789, \"d\": -2.5,"
                + " \"e\": 14.0}");
    Assertions.assertThat(values(request, "a")).containsExactly("0.1");
    Assertions.assertThat(values(request, "b")).containsExactly("0.0000001");
    Assertions.assertThat(values(request, "c")).containsExactly("123456789.123456789");
    Assertions.assertThat(values(request, "d")).containsExactly("-2.5");
    // integral values are sent as integers, so integer fields can parse them
    Assertions.assertThat(values(request, "e")).containsExactly("14");
  }

  @Test
  public void testExponentNotationPreserved() throws IOException {
    AddDocumentRequest request =
        buildSingle("{\"a\": 1e20, \"b\": 1.5E-7, \"c\": -2e+3, \"d\": 1e3, \"huge\": 1e100000}");
    // integral values are expanded exactly, without clamping to the long range
    Assertions.assertThat(values(request, "a")).containsExactly("100000000000000000000");
    Assertions.assertThat(values(request, "b")).containsExactly("1.5E-7");
    Assertions.assertThat(values(request, "c")).containsExactly("-2000");
    Assertions.assertThat(values(request, "d")).containsExactly("1000");
    Assertions.assertThat(values(request, "huge")).containsExactly("1e100000");
  }

  @Test
  public void testNestedObjectSentAsJson() throws IOException {
    AddDocumentRequest request =
        buildSingle("{\"obj\": {\"id\": 9007199254740993, \"name\": \"x\"}}");
    Assertions.assertThat(values(request, "obj"))
        .containsExactly("{\"id\":9007199254740993,\"name\":\"x\"}");
  }

  @Test
  public void testListOfMixedNumbers() throws IOException {
    AddDocumentRequest request =
        buildSingle("{\"nums\": [1, 9007199254740993, 0.1, 1e-7, -5, [2, 3.25]]}");
    Assertions.assertThat(values(request, "nums"))
        .containsExactly("1", "9007199254740993", "0.1", "1e-7", "-5", "2", "3.25");
  }

  @Test
  public void testStringsBooleansAndNull() throws IOException {
    AddDocumentRequest request =
        buildSingle(
            "{\"s\": \"hello\", \"num_str\": \"9007199254740993\", \"t\": true,"
                + " \"f\": false, \"n\": null, \"list\": [\"x\", true, \"y\"]}");
    Assertions.assertThat(values(request, "s")).containsExactly("hello");
    Assertions.assertThat(values(request, "num_str")).containsExactly("9007199254740993");
    Assertions.assertThat(values(request, "t")).containsExactly("true");
    Assertions.assertThat(values(request, "f")).containsExactly("false");
    Assertions.assertThat(values(request, "list")).containsExactly("x", "true", "y");
    Assertions.assertThat(request.getFieldsMap()).doesNotContainKey("n");
    Assertions.assertThat(request.getIndexNamesList()).containsExactly("test_index");
  }
}
