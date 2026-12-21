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
package com.yelp.nrtsearch.server.handler;

import static org.junit.Assert.assertEquals;

import com.yelp.nrtsearch.server.ServerTestCase;
import com.yelp.nrtsearch.server.grpc.AddDocumentRequest;
import com.yelp.nrtsearch.server.grpc.FieldDefRequest;
import com.yelp.nrtsearch.server.monitoring.IndexingMetrics;
import io.prometheus.metrics.model.snapshots.SummarySnapshot;
import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

public class AddDocumentLatencyMetricTest extends ServerTestCase {
  private static final String NO_ID_INDEX = "add_doc_latency_no_id_index";
  private static final String ID_INDEX = "add_doc_latency_id_index";

  @Override
  protected List<String> getIndices() {
    return List.of(NO_ID_INDEX, ID_INDEX);
  }

  @Override
  protected String getExtraConfig() {
    return "requireIdField: false";
  }

  @Override
  protected FieldDefRequest getIndexDef(String name) {
    String idField =
        ID_INDEX.equals(name)
            ? "{\"name\": \"doc_id\", \"type\": \"_ID\", \"search\": true, \"storeDocValues\": true},"
            : "{\"name\": \"doc_id\", \"type\": \"ATOM\", \"search\": true, \"storeDocValues\": true},";
    return getFieldsFromJson(
        "{\"indexName\": \""
            + name
            + "\", \"field\": ["
            + idField
            + "{\"name\": \"int_field\", \"type\": \"INT\", \"search\": true, \"storeDocValues\": true}"
            + "]}");
  }

  private static long getLatencyCount(String indexName) {
    SummarySnapshot snapshot = IndexingMetrics.addDocumentLatency.collect();
    return snapshot.getDataPoints().stream()
        .filter(dp -> indexName.equals(dp.getLabels().get("index")))
        .mapToLong(SummarySnapshot.SummaryDataPointSnapshot::getCount)
        .sum();
  }

  private static void addDocs(String indexName, int count) throws Exception {
    List<AddDocumentRequest> requests = new ArrayList<>();
    for (int i = 0; i < count; ++i) {
      requests.add(
          AddDocumentRequest.newBuilder()
              .setIndexName(indexName)
              .putFields(
                  "doc_id",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(Integer.toString(i))
                      .build())
              .putFields(
                  "int_field",
                  AddDocumentRequest.MultiValuedField.newBuilder()
                      .addValue(Integer.toString(i))
                      .build())
              .build());
    }
    addDocuments(requests.stream());
  }

  @Test
  public void testLatencyRecordedWithoutIdField() throws Exception {
    long before = getLatencyCount(NO_ID_INDEX);
    addDocs(NO_ID_INDEX, 5);
    assertEquals(5, getLatencyCount(NO_ID_INDEX) - before);
  }

  @Test
  public void testLatencyRecordedWithIdField() throws Exception {
    long before = getLatencyCount(ID_INDEX);
    addDocs(ID_INDEX, 5);
    assertEquals(5, getLatencyCount(ID_INDEX) - before);
  }
}
