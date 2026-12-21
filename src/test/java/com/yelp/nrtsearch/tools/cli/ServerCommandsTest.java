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
package com.yelp.nrtsearch.tools.cli;

import static com.yelp.nrtsearch.tools.cli.IndexCommandsTest.parseLogged;
import static com.yelp.nrtsearch.tools.cli.IndexCommandsTest.run;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.Version;
import com.yelp.nrtsearch.server.config.IndexStartConfig.IndexDataLocationType;
import com.yelp.nrtsearch.server.custom.request.CustomRequestTestPlugin;
import com.yelp.nrtsearch.server.grpc.CustomResponse;
import com.yelp.nrtsearch.server.grpc.Field;
import com.yelp.nrtsearch.server.grpc.FieldType;
import com.yelp.nrtsearch.server.grpc.GlobalStateResponse;
import com.yelp.nrtsearch.server.grpc.IndexGlobalState;
import com.yelp.nrtsearch.server.grpc.IndexStateResponse;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.NodeInfoResponse;
import com.yelp.nrtsearch.server.grpc.StartIndexV2Request;
import com.yelp.nrtsearch.server.grpc.TestServer;
import java.io.IOException;
import java.util.List;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Tests for the CLI commands that read server level information. */
public class ServerCommandsTest {
  private static final String INDEX = "test_index";

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  @After
  public void cleanup() {
    TestServer.cleanupServers();
  }

  @AfterClass
  public static void cleanupClass() {
    TestServer.cleanupAll();
  }

  private TestServer getTestServer() throws IOException {
    return TestServer.builder(folder)
        .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.LOCAL)
        .withLocalStateBackend()
        .build();
  }

  @Test
  public void testGlobalState() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);
    server.startIndexV2(StartIndexV2Request.newBuilder().setIndexName(INDEX).build());
    server.createSimpleIndex("other_index");

    try (LogCapture logs = new LogCapture(GlobalStateCommand.class)) {
      assertEquals(0, run(server, "globalState"));
      GlobalStateResponse response =
          parseLogged(logs, "Server returned global state: ", GlobalStateResponse.newBuilder());
      assertEquals(
          server.getGlobalState().getIndexStateManagerOrThrow(INDEX).getIndexId(),
          response.getGlobalState().getIndicesOrThrow(INDEX).getId());
      assertEquals(2, response.getGlobalState().getIndicesCount());
      assertTrue(response.getGlobalState().getIndicesOrThrow(INDEX).getStarted());
      IndexGlobalState other = response.getGlobalState().getIndicesOrThrow("other_index");
      assertFalse(other.getStarted());
    }
  }

  @Test
  public void testIndexState() throws IOException {
    TestServer server = getTestServer();
    server.createSimpleIndex(INDEX);

    try (LogCapture logs = new LogCapture(IndexStateCommand.class)) {
      assertEquals(0, run(server, "indexState", "--indexName=" + INDEX));
      IndexStateResponse response =
          parseLogged(logs, "Server returned index state: ", IndexStateResponse.newBuilder());
      assertEquals(INDEX, response.getIndexState().getIndexName());
      assertEquals(
          server
              .getGlobalState()
              .getIndexStateManagerOrThrow(INDEX)
              .getCurrent()
              .getIndexStateInfo(),
          response.getIndexState());
    }
  }

  @Test
  public void testIndexStateUnknownIndex() throws IOException {
    TestServer server = getTestServer();
    assertEquals(1, run(server, "indexState", "--indexName=missing"));
  }

  @Test
  public void testNodeInfo() throws IOException {
    TestServer server = getTestServer();

    try (LogCapture logs = new LogCapture(NodeInfoCommand.class)) {
      assertEquals(0, run(server, "nodeInfo"));
      NodeInfoResponse response =
          parseLogged(logs, "Server returned node info: ", NodeInfoResponse.newBuilder());
      assertEquals(server.getGlobalState().getNodeName(), response.getNodeName());
      assertEquals(server.getServiceName(), response.getServiceName());
      assertEquals(server.getGlobalState().getHostName(), response.getHostName());
      assertEquals(Version.CURRENT.toString(), response.getVersion());
    }
  }

  @Test
  public void testMetrics() throws IOException {
    TestServer server = getTestServer();

    try (LogCapture logs = new LogCapture(MetricsCommand.class)) {
      assertEquals(0, run(server, "metrics"));
      String metrics = logs.getMessageStartingWith("Server returned metrics:\n");
      // the metrics command itself is a grpc call, so the grpc metrics are present
      assertTrue(metrics, metrics.contains("# TYPE grpc_server_started_total counter"));
    }
  }

  @Test
  public void testCustom() throws IOException {
    TestServer server =
        TestServer.builder(folder).withPlugins(List.of(new CustomRequestTestPlugin())).build();

    try (LogCapture logs = new LogCapture(CustomCommand.class)) {
      assertEquals(
          0,
          run(
              server,
              "custom",
              "--request={\"id\": \"test_custom_request_plugin\", \"path\": \"test_path\","
                  + " \"params\": {\"test_key\": \"hello\"}}"));
      CustomResponse response =
          parseLogged(logs, "Server returned : ", CustomResponse.newBuilder());
      assertEquals("test_path: hello world!", response.getResponseOrThrow("result"));
    }
  }

  @Test
  public void testCustomUnknownRoute() throws IOException {
    TestServer server =
        TestServer.builder(folder).withPlugins(List.of(new CustomRequestTestPlugin())).build();
    assertEquals(
        1,
        run(
            server,
            "custom",
            "--request={\"id\": \"test_custom_request_plugin\", \"path\": \"missing\"}"));
  }

  @Test
  public void testReloadStateReplica() throws IOException {
    TestServer primaryServer =
        TestServer.builder(folder)
            .withAutoStartConfig(true, Mode.PRIMARY, 0, IndexDataLocationType.REMOTE)
            .build();
    primaryServer.createSimpleIndex(INDEX);
    primaryServer.startPrimaryIndex(INDEX, -1, null);

    TestServer replicaServer =
        TestServer.builder(folder)
            .withAutoStartConfig(
                true,
                Mode.REPLICA,
                primaryServer.getReplicationPort(),
                IndexDataLocationType.REMOTE)
            .withSyncInitialNrtPoint(false)
            .build();
    assertTrue(replicaServer.isStarted(INDEX));

    primaryServer.registerFields(
        INDEX,
        List.of(
            Field.newBuilder()
                .setName("new_field")
                .setStoreDocValues(true)
                .setType(FieldType.ATOM)
                .build()));
    assertFalse(
        replicaServer
            .getGlobalState()
            .getIndexOrThrow(INDEX)
            .getAllFields()
            .containsKey("new_field"));

    assertEquals(0, run(replicaServer, "reloadState"));
    replicaServer.verifyFieldName(INDEX, "new_field");
  }
}
