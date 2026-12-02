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
package com.yelp.nrtsearch.server.state;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import com.google.protobuf.Int32Value;
import com.yelp.nrtsearch.server.concurrent.ExecutorFactory;
import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.field.FieldDefCreator;
import com.yelp.nrtsearch.server.field.IdFieldDef;
import com.yelp.nrtsearch.server.grpc.GlobalStateInfo;
import com.yelp.nrtsearch.server.grpc.IndexGlobalState;
import com.yelp.nrtsearch.server.grpc.IndexLiveSettings;
import com.yelp.nrtsearch.server.grpc.Mode;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient;
import com.yelp.nrtsearch.server.grpc.StartIndexRequest;
import com.yelp.nrtsearch.server.grpc.StopIndexRequest;
import com.yelp.nrtsearch.server.index.IndexState;
import com.yelp.nrtsearch.server.index.IndexStateManager;
import com.yelp.nrtsearch.server.index.ShardState;
import com.yelp.nrtsearch.server.nrt.NrtDataManager;
import com.yelp.nrtsearch.server.plugins.Plugin;
import com.yelp.nrtsearch.server.remote.RemoteBackend;
import com.yelp.nrtsearch.server.similarity.SimilarityCreator;
import com.yelp.nrtsearch.server.state.backend.LocalStateBackend;
import com.yelp.nrtsearch.server.state.backend.RemoteStateBackend;
import com.yelp.nrtsearch.server.state.backend.StateBackend;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.lucene.facet.taxonomy.SearcherTaxonomyManager.SearcherAndTaxonomy;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.StandardDirectoryReader;
import org.apache.lucene.search.IndexSearcher;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

public class BackendGlobalStateTest {

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  static ExecutorFactory executorFactory;

  private static final IndexLiveSettings LIVE_SETTINGS_OVERRIDES =
      IndexLiveSettings.newBuilder()
          .setSliceMaxDocs(Int32Value.newBuilder().setValue(1).build())
          .setVirtualShards(Int32Value.newBuilder().setValue(100).build())
          .build();

  @BeforeClass
  public static void setup() {
    String configFile = "nodeName: \"server_foo\"";
    NrtsearchConfig dummyConfig =
        new NrtsearchConfig(new ByteArrayInputStream(configFile.getBytes()));
    List<Plugin> dummyPlugins = Collections.emptyList();
    // these must be initialized to create an IndexState
    FieldDefCreator.initialize(dummyConfig, dummyPlugins);
    SimilarityCreator.initialize(dummyConfig, dummyPlugins);
    executorFactory = new ExecutorFactory(dummyConfig.getThreadPoolConfiguration());
  }

  @AfterClass
  public static void tearDown() throws IOException {
    executorFactory.close();
  }

  @Before
  public void setupTest() {
    MockBackendGlobalState.idCounter = 0;
    MockBackendGlobalState.expectedLiveSettingsOverrides = IndexLiveSettings.newBuilder().build();
  }

  static class MockBackendGlobalState extends BackendGlobalState {
    public static StateBackend stateBackend;
    public static Map<String, IndexStateManager> stateManagers;
    public static int idCounter = 0;
    public static IndexLiveSettings expectedLiveSettingsOverrides;

    /**
     * Constructor.
     *
     * @param configuration server config
     * @throws IOException on filesystem error
     */
    public MockBackendGlobalState(NrtsearchConfig configuration) throws IOException {
      super(configuration, null, executorFactory);
    }

    @Override
    public StateBackend createStateBackend() {
      return stateBackend;
    }

    @Override
    public IndexStateManager createIndexStateManager(
        String indexName,
        String indexId,
        IndexLiveSettings liveSettingsOverrides,
        StateBackend stateBackend) {
      assertEquals(expectedLiveSettingsOverrides, liveSettingsOverrides);
      return stateManagers.get(BackendGlobalState.getUniqueIndexName(indexName, indexId));
    }

    public String getIndexId() {
      String id = String.valueOf(idCounter);
      idCounter++;
      return id;
    }
  }

  private NrtsearchConfig getConfig() throws IOException {
    String configFile =
        String.join(
            "\n",
            "stateConfig:",
            "  backendType: LOCAL",
            "stateDir: " + folder.newFolder("state").getAbsolutePath(),
            "indexDir: " + folder.newFolder("index").getAbsolutePath());
    return new NrtsearchConfig(new ByteArrayInputStream(configFile.getBytes()));
  }

  private NrtsearchConfig getConfigWithLiveSettingsOverrides() throws IOException {
    String configFile =
        String.join(
            "\n",
            "stateConfig:",
            "  backendType: LOCAL",
            "stateDir: " + folder.newFolder("state").getAbsolutePath(),
            "indexDir: " + folder.newFolder("index").getAbsolutePath(),
            "indexLiveSettingsOverrides:",
            "  test_index:",
            "    sliceMaxDocs: 1",
            "    virtualShards: 100");
    return new NrtsearchConfig(new ByteArrayInputStream(configFile.getBytes()));
  }

  @Test
  public void testCreateNewIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testCreateNewIndex_liveSettingsOverride() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    MockBackendGlobalState.expectedLiveSettingsOverrides = LIVE_SETTINGS_OVERRIDES;
    BackendGlobalState backendGlobalState =
        new MockBackendGlobalState(getConfigWithLiveSettingsOverrides());
    backendGlobalState.createIndex("test_index");

    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetIndexStateManager() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertSame(mockManager, backendGlobalState.getIndexStateManager("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetIndexStateManagerNotPresent() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    assertNull(backendGlobalState.getIndexStateManager("invalid"));
  }

  @Test
  public void testGetIndexStateManagerOrThrow() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertSame(mockManager, backendGlobalState.getIndexStateManagerOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetIndexStateManagerOrThrowNotPresent() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    try {
      backendGlobalState.getIndexStateManagerOrThrow("invalid");
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"invalid\" not found", e.getMessage());
    }
  }

  @Test
  public void testCreateIndexMultiple() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    IndexStateManager mockManager2 = mock(IndexStateManager.class);
    IndexState mockState2 = mock(IndexState.class);
    when(mockManager2.getCurrent()).thenReturn(mockState2);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index_2", "1"), mockManager2);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");
    backendGlobalState.createIndex("test_index_2");

    assertEquals(2, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertTrue(backendGlobalState.getIndexNames().contains("test_index_2"));
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));
    assertSame(mockState2, backendGlobalState.getIndexOrThrow("test_index_2"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(2)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getAllValues().get(0);
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));
    committedState = stateArgumentCaptor.getAllValues().get(1);
    assertEquals(2, committedState.getGen());
    assertEquals(2, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));
    assertEquals(
        IndexGlobalState.newBuilder().setId("1").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index_2"));

    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).create();
    verify(mockManager2, times(2)).getCurrent();
    verify(mockManager2, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockManager2, mockState, mockState2);
  }

  @Test
  public void testCreateIndexFails() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");
    try {
      backendGlobalState.createIndex("test_index");
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"test_index\" already exists", e.getMessage());
    }
  }

  @Test
  public void testCreateIndexFailsFromLoadedState() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(10)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    try {
      backendGlobalState.createIndex("test_index");
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"test_index\" already exists", e.getMessage());
    }
  }

  @Test
  public void testGetCreatedIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    IndexState createdState = backendGlobalState.getIndexOrThrow("test_index");
    assertSame(mockState, createdState);

    IndexState getIndexState = backendGlobalState.getIndexOrThrow("test_index");
    assertSame(createdState, getIndexState);

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(3)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetRestoredStateIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(11)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).getCurrent();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetRestoredStateIndex_liveSettingsOverride() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(11)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    MockBackendGlobalState.expectedLiveSettingsOverrides = LIVE_SETTINGS_OVERRIDES;
    BackendGlobalState backendGlobalState =
        new MockBackendGlobalState(getConfigWithLiveSettingsOverrides());
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).getCurrent();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetIndexNotExists() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    assertNull(backendGlobalState.getIndex("test_index"));
  }

  @Test
  public void testGetIndexOrThrowNotExists() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    try {
      backendGlobalState.getIndexOrThrow("test_index");
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"test_index\" not found", e.getMessage());
    }
  }

  @Test
  public void testDeleteCreatedIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    IndexStateManager mockManager2 = mock(IndexStateManager.class);
    IndexState mockState2 = mock(IndexState.class);
    when(mockManager2.getCurrent()).thenReturn(mockState2);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index_2", "1"), mockManager2);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");
    backendGlobalState.createIndex("test_index_2");

    assertEquals(2, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertTrue(backendGlobalState.getIndexNames().contains("test_index_2"));
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));
    assertSame(mockState2, backendGlobalState.getIndexOrThrow("test_index_2"));

    backendGlobalState.deleteIndex("test_index");
    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertSame(mockState2, backendGlobalState.getIndexOrThrow("test_index_2"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(3)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getAllValues().get(0);
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));
    committedState = stateArgumentCaptor.getAllValues().get(1);
    assertEquals(2, committedState.getGen());
    assertEquals(2, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index"));
    assertEquals(
        IndexGlobalState.newBuilder().setId("1").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index_2"));
    committedState = stateArgumentCaptor.getAllValues().get(2);
    assertEquals(3, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("1").setStarted(false).build(),
        committedState.getIndicesMap().get("test_index_2"));

    verify(mockManager, times(1)).create();
    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).close();

    verify(mockManager2, times(1)).create();
    verify(mockManager2, times(3)).getCurrent();

    verifyNoMoreInteractions(mockBackend, mockManager, mockManager2, mockState, mockState2);
  }

  @Test
  public void testDeleteRestoredStateIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(14)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .putIndices(
                "test_index_2",
                IndexGlobalState.newBuilder().setId("test_id_2").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    IndexStateManager mockManager2 = mock(IndexStateManager.class);
    IndexState mockState2 = mock(IndexState.class);
    when(mockManager2.getCurrent()).thenReturn(mockState2);
    mockManagers.put(
        BackendGlobalState.getUniqueIndexName("test_index_2", "test_id_2"), mockManager2);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());

    backendGlobalState.deleteIndex("test_index_2");
    assertEquals(Set.of("test_index"), backendGlobalState.getIndexNames());

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(15, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        committedState.getIndicesMap().get("test_index"),
        IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build());

    verify(mockManager, times(1)).load();

    verify(mockManager2, times(1)).load();
    verify(mockManager2, times(1)).close();

    verifyNoMoreInteractions(mockBackend, mockManager, mockManager2, mockState, mockState2);
  }

  @Test
  public void testRecreateIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    IndexStateManager mockManager2 = mock(IndexStateManager.class);
    IndexState mockState2 = mock(IndexState.class);
    when(mockManager2.getCurrent()).thenReturn(mockState2);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "1"), mockManager2);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertSame(mockState, backendGlobalState.getIndexOrThrow("test_index"));

    backendGlobalState.deleteIndex("test_index");
    assertEquals(0, backendGlobalState.getIndexNames().size());

    backendGlobalState.createIndex("test_index");

    assertEquals(1, backendGlobalState.getIndexNames().size());
    assertTrue(backendGlobalState.getIndexNames().contains("test_index"));
    assertSame(mockState2, backendGlobalState.getIndexOrThrow("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(3)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getAllValues().get(0);
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").build(),
        committedState.getIndicesMap().get("test_index"));
    committedState = stateArgumentCaptor.getAllValues().get(1);
    assertEquals(2, committedState.getGen());
    assertEquals(0, committedState.getIndicesMap().size());
    committedState = stateArgumentCaptor.getAllValues().get(2);
    assertEquals(3, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("1").build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(1)).create();
    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).close();

    verify(mockManager2, times(1)).create();
    verify(mockManager2, times(2)).getCurrent();

    verifyNoMoreInteractions(mockBackend, mockManager, mockManager2, mockState, mockState2);
  }

  @Test
  public void testUseLocalBackend() throws IOException {
    String configFile =
        String.join(
            "\n",
            "stateConfig:",
            "  backendType: LOCAL",
            "stateDir: " + folder.newFolder("state").getAbsolutePath(),
            "indexDir: " + folder.newFolder("index").getAbsolutePath());
    NrtsearchConfig config = new NrtsearchConfig(new ByteArrayInputStream(configFile.getBytes()));
    BackendGlobalState backendGlobalState = new BackendGlobalState(config, null, executorFactory);
    assertTrue(backendGlobalState.getStateBackend() instanceof LocalStateBackend);
  }

  @Test
  public void testUseRemoteBackend() throws IOException {
    String configFile =
        String.join(
            "\n",
            "stateConfig:",
            "  backendType: REMOTE",
            "  remote:",
            "    readOnly: false",
            "stateDir: " + folder.newFolder("state").getAbsolutePath(),
            "indexDir: " + folder.newFolder("index").getAbsolutePath());
    NrtsearchConfig config = new NrtsearchConfig(new ByteArrayInputStream(configFile.getBytes()));

    Path tmpStateFolder =
        Paths.get(folder.getRoot().getAbsolutePath(), StateUtils.GLOBAL_STATE_FOLDER);
    StateUtils.ensureDirectory(tmpStateFolder);
    StateUtils.writeStateToFile(
        GlobalStateInfo.newBuilder().build(), tmpStateFolder, StateUtils.GLOBAL_STATE_FILE);

    RemoteBackend mockRemoteBackend = mock(RemoteBackend.class);
    when(mockRemoteBackend.exists(
            any(String.class), eq(RemoteBackend.GlobalResourceType.GLOBAL_STATE)))
        .thenReturn(false);

    BackendGlobalState backendGlobalState =
        new BackendGlobalState(config, mockRemoteBackend, executorFactory);
    assertTrue(backendGlobalState.getStateBackend() instanceof RemoteStateBackend);
  }

  @Test
  public void testGetUniqueIndexName() {
    String uniqueName = BackendGlobalState.getUniqueIndexName("test_index", "test_id");
    assertEquals("test_index-test_id", uniqueName);
  }

  @Test(expected = NullPointerException.class)
  public void testGetUniqueIndexNameNullIndexName() {
    BackendGlobalState.getUniqueIndexName(null, "test_id");
  }

  @Test(expected = NullPointerException.class)
  public void testGetUniqueIndexNameNullId() {
    BackendGlobalState.getUniqueIndexName("test_index", null);
  }

  @Test
  public void testGetDataResourceForIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertEquals(
        BackendGlobalState.getUniqueIndexName("test_index", "0"),
        backendGlobalState.getDataResourceForIndex("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).create();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testGetDataResourceForIndexNotPresent() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    try {
      backendGlobalState.getDataResourceForIndex("invalid");
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"invalid\" was not saved or committed", e.getMessage());
    }
  }

  @Test
  public void testGetIndexDir() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    Path indexPath = Paths.get("test_path");
    when(mockState.getRootDir()).thenReturn(indexPath);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    backendGlobalState.createIndex("test_index");

    assertSame(indexPath, backendGlobalState.getIndexDir("test_index"));

    verify(mockBackend, times(1)).loadOrCreateGlobalState();

    ArgumentCaptor<GlobalStateInfo> stateArgumentCaptor =
        ArgumentCaptor.forClass(GlobalStateInfo.class);
    verify(mockBackend, times(1)).commitGlobalState(stateArgumentCaptor.capture());
    GlobalStateInfo committedState = stateArgumentCaptor.getValue();
    assertEquals(1, committedState.getGen());
    assertEquals(1, committedState.getIndicesMap().size());
    assertEquals(
        IndexGlobalState.newBuilder().setId("0").build(),
        committedState.getIndicesMap().get("test_index"));

    verify(mockManager, times(2)).getCurrent();
    verify(mockManager, times(1)).create();

    verify(mockState, times(1)).getRootDir();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState);
  }

  @Test
  public void testStartIndexNotExists() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StartIndexRequest request = StartIndexRequest.newBuilder().setIndexName("test_index").build();
    try {
      backendGlobalState.startIndex(request);
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"test_index\" not found", e.getMessage());
    }
  }

  @Test
  public void testStartIndexAlreadyStarted() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(14)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(true);
    when(mockState.getName()).thenReturn("test_index");
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StartIndexRequest request = StartIndexRequest.newBuilder().setIndexName("test_index").build();
    try {
      backendGlobalState.startIndex(request);
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Index test_index is already started", e.getMessage());
    }
  }

  @Test
  public void testStartIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(15)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockManager.getIndexId()).thenReturn("test_id_1");
    when(mockState.isStarted()).thenReturn(false);
    when(mockState.getName()).thenReturn("test_index");
    when(mockState.getIdFieldDef()).thenReturn(Optional.of(mock(IdFieldDef.class)));
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    ShardState mockShardState = mock(ShardState.class);
    IndexReader mockReader = mock(StandardDirectoryReader.class);
    IndexSearcher mockSearcher = mock(IndexSearcher.class);
    when(mockState.getShard(0)).thenReturn(mockShardState);
    when(mockSearcher.getIndexReader()).thenReturn(mockReader);
    when(mockShardState.acquire()).thenReturn(new SearcherAndTaxonomy(mockSearcher, null));

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StartIndexRequest request = StartIndexRequest.newBuilder().setIndexName("test_index").build();
    backendGlobalState.startIndex(request);

    GlobalStateInfo updatedGlobalState =
        GlobalStateInfo.newBuilder()
            .setGen(16)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();

    verify(mockBackend, times(1)).loadOrCreateGlobalState();
    verify(mockBackend, times(1)).commitGlobalState(updatedGlobalState);
    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).getIndexId();
    verify(mockManager, times(1))
        .start(eq(Mode.STANDALONE), any(NrtDataManager.class), eq(-1L), eq(null));
    verify(mockState, times(1)).isStarted();
    verify(mockState, times(1)).getIdFieldDef();
    verify(mockState, times(1)).getShard(0);
    verify(mockState, times(2)).getName();
    verify(mockShardState, times(1)).acquire();
    verify(mockShardState, times(1)).release(any(SearcherAndTaxonomy.class));
    verify(mockSearcher, times(1)).getIndexReader();
    verify(mockReader, times(1)).numDocs();
    verify(mockReader, times(1)).maxDoc();

    verifyNoMoreInteractions(
        mockBackend, mockManager, mockState, mockShardState, mockSearcher, mockReader);
  }

  @Test
  public void testStartIndexPrimary() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(15)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockManager.getIndexId()).thenReturn("test_id_1");
    when(mockState.isStarted()).thenReturn(false);
    when(mockState.getName()).thenReturn("test_index");
    when(mockState.getIdFieldDef()).thenReturn(Optional.of(mock(IdFieldDef.class)));
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    ShardState mockShardState = mock(ShardState.class);
    IndexReader mockReader = mock(StandardDirectoryReader.class);
    IndexSearcher mockSearcher = mock(IndexSearcher.class);
    when(mockState.getShard(0)).thenReturn(mockShardState);
    when(mockSearcher.getIndexReader()).thenReturn(mockReader);
    when(mockShardState.acquire()).thenReturn(new SearcherAndTaxonomy(mockSearcher, null));

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StartIndexRequest request =
        StartIndexRequest.newBuilder()
            .setIndexName("test_index")
            .setMode(Mode.PRIMARY)
            .setPrimaryGen(1)
            .build();
    backendGlobalState.startIndex(request);

    GlobalStateInfo updatedGlobalState =
        GlobalStateInfo.newBuilder()
            .setGen(16)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();

    verify(mockBackend, times(1)).loadOrCreateGlobalState();
    verify(mockBackend, times(1)).commitGlobalState(updatedGlobalState);
    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).getIndexId();
    verify(mockManager, times(1))
        .start(eq(Mode.PRIMARY), any(NrtDataManager.class), eq(1L), eq(null));
    verify(mockState, times(1)).isStarted();
    verify(mockState, times(1)).getIdFieldDef();
    verify(mockState, times(1)).getShard(0);
    verify(mockState, times(2)).getName();
    verify(mockShardState, times(1)).acquire();
    verify(mockShardState, times(1)).release(any(SearcherAndTaxonomy.class));
    verify(mockSearcher, times(1)).getIndexReader();
    verify(mockReader, times(1)).numDocs();
    verify(mockReader, times(1)).maxDoc();

    verifyNoMoreInteractions(
        mockBackend, mockManager, mockState, mockShardState, mockSearcher, mockReader);
  }

  @Test
  public void testStartIndexReplica() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(15)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockManager.getIndexId()).thenReturn("test_id_1");
    when(mockState.isStarted()).thenReturn(false);
    when(mockState.getName()).thenReturn("test_index");
    when(mockState.getIdFieldDef()).thenReturn(Optional.of(mock(IdFieldDef.class)));
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    ShardState mockShardState = mock(ShardState.class);
    IndexReader mockReader = mock(StandardDirectoryReader.class);
    IndexSearcher mockSearcher = mock(IndexSearcher.class);
    when(mockState.getShard(0)).thenReturn(mockShardState);
    when(mockSearcher.getIndexReader()).thenReturn(mockReader);
    when(mockShardState.acquire()).thenReturn(new SearcherAndTaxonomy(mockSearcher, null));

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StartIndexRequest request =
        StartIndexRequest.newBuilder()
            .setIndexName("test_index")
            .setMode(Mode.REPLICA)
            .setPrimaryGen(1)
            .setPrimaryAddress("localhost")
            .build();
    backendGlobalState.startIndex(request);

    verify(mockBackend, times(1)).loadOrCreateGlobalState();
    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).getCurrent();
    verify(mockManager, times(1)).getIndexId();
    verify(mockManager, times(1))
        .start(
            eq(Mode.REPLICA),
            any(NrtDataManager.class),
            eq(1L),
            any(ReplicationServerClient.class));
    verify(mockState, times(1)).isStarted();
    verify(mockState, times(1)).getIdFieldDef();
    verify(mockState, times(1)).getShard(0);
    verify(mockState, times(1)).initWarmer(any());
    verify(mockState, times(2)).getName();
    verify(mockShardState, times(1)).acquire();
    verify(mockShardState, times(1)).release(any(SearcherAndTaxonomy.class));
    verify(mockSearcher, times(1)).getIndexReader();
    verify(mockReader, times(1)).numDocs();
    verify(mockReader, times(1)).maxDoc();

    verifyNoMoreInteractions(
        mockBackend, mockManager, mockState, mockShardState, mockSearcher, mockReader);
  }

  @Test
  public void testStopIndexNotExists() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StopIndexRequest request = StopIndexRequest.newBuilder().setIndexName("test_index").build();
    try {
      backendGlobalState.stopIndex(request);
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("index \"test_index\" not found", e.getMessage());
    }
  }

  @Test
  public void testStopIndexNotStarted() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(14)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(false);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StopIndexRequest request = StopIndexRequest.newBuilder().setIndexName("test_index").build();
    try {
      backendGlobalState.stopIndex(request);
      fail();
    } catch (IllegalArgumentException e) {
      assertEquals("Index \"test_index\" is not started", e.getMessage());
    }
  }

  @Test
  public void testStopIndex() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(21)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(true);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    ShardState mockShardState = mock(ShardState.class);
    when(mockState.getShard(0)).thenReturn(mockShardState);
    when(mockShardState.isReplica()).thenReturn(false);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StopIndexRequest request = StopIndexRequest.newBuilder().setIndexName("test_index").build();

    backendGlobalState.stopIndex(request);

    GlobalStateInfo updatedGlobalState =
        GlobalStateInfo.newBuilder()
            .setGen(22)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .build();

    verify(mockBackend, times(1)).loadOrCreateGlobalState();
    verify(mockBackend, times(1)).commitGlobalState(updatedGlobalState);
    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).close();
    verify(mockManager, times(2)).getCurrent();
    verify(mockState, times(1)).isStarted();
    verify(mockState, times(1)).getShard(0);
    verify(mockShardState, times(1)).isReplica();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState, mockShardState);
  }

  @Test
  public void testStopIndexReplica() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(21)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(true);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    ShardState mockShardState = mock(ShardState.class);
    when(mockState.getShard(0)).thenReturn(mockShardState);
    when(mockShardState.isReplica()).thenReturn(true);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    StopIndexRequest request = StopIndexRequest.newBuilder().setIndexName("test_index").build();

    backendGlobalState.stopIndex(request);

    verify(mockBackend, times(1)).loadOrCreateGlobalState();
    verify(mockManager, times(1)).load();
    verify(mockManager, times(1)).close();
    verify(mockManager, times(2)).getCurrent();
    verify(mockState, times(1)).isStarted();
    verify(mockState, times(1)).getShard(0);
    verify(mockShardState, times(1)).isReplica();

    verifyNoMoreInteractions(mockBackend, mockManager, mockState, mockShardState);
  }

  @Test
  public void testGetIndicesToStartEmpty() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    MockBackendGlobalState.stateBackend = mockBackend;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());

    assertEquals(Collections.emptySet(), backendGlobalState.getIndexNames());
    assertEquals(Collections.emptySet(), backendGlobalState.getIndicesToStart());
  }

  @Test
  public void testGetIndicesToStart() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(21)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(true).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(true);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());

    assertEquals(Collections.singleton("test_index"), backendGlobalState.getIndexNames());
    assertEquals(Collections.singleton("test_index"), backendGlobalState.getIndicesToStart());
  }

  @Test
  public void testGetIndicesToStartOnlyStarted() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState =
        GlobalStateInfo.newBuilder()
            .setGen(21)
            .putIndices(
                "test_index",
                IndexGlobalState.newBuilder().setId("test_id_1").setStarted(false).build())
            .putIndices(
                "test_index_2",
                IndexGlobalState.newBuilder().setId("test_id_2").setStarted(true).build())
            .build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    when(mockState.isStarted()).thenReturn(false);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "test_id_1"), mockManager);
    IndexStateManager mockManager2 = mock(IndexStateManager.class);
    IndexState mockState2 = mock(IndexState.class);
    when(mockManager2.getCurrent()).thenReturn(mockState2);
    when(mockState2.isStarted()).thenReturn(true);
    mockManagers.put(
        BackendGlobalState.getUniqueIndexName("test_index_2", "test_id_2"), mockManager2);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());

    assertEquals(Set.of("test_index", "test_index_2"), backendGlobalState.getIndexNames());
    assertEquals(Collections.singleton("test_index_2"), backendGlobalState.getIndicesToStart());
  }

  @Test
  public void testGetResolvedReplicationPort() throws IOException {
    StateBackend mockBackend = mock(StateBackend.class);
    GlobalStateInfo initialState = GlobalStateInfo.newBuilder().build();
    when(mockBackend.loadOrCreateGlobalState()).thenReturn(initialState);

    Map<String, IndexStateManager> mockManagers = new HashMap<>();
    IndexStateManager mockManager = mock(IndexStateManager.class);
    IndexState mockState = mock(IndexState.class);
    when(mockManager.getCurrent()).thenReturn(mockState);
    mockManagers.put(BackendGlobalState.getUniqueIndexName("test_index", "0"), mockManager);

    MockBackendGlobalState.stateBackend = mockBackend;
    MockBackendGlobalState.stateManagers = mockManagers;
    BackendGlobalState backendGlobalState = new MockBackendGlobalState(getConfig());
    assertEquals(0, backendGlobalState.getReplicationPort());
    backendGlobalState.replicationStarted(100);
    assertEquals(100, backendGlobalState.getReplicationPort());
  }

  @Test
  public void testGetIndexId() {
    BackendGlobalState mockBackendGlobalState = mock(BackendGlobalState.class);
    when(mockBackendGlobalState.getIndexId()).thenCallRealMethod();
    LocalDateTime mockTime = LocalDateTime.of(2024, 8, 20, 12, 34, 56, 789000000);
    try (MockedStatic<LocalDateTime> mockLocalDateTime = mockStatic(LocalDateTime.class)) {
      mockLocalDateTime.when(() -> LocalDateTime.now(ZoneId.of("UTC"))).thenReturn(mockTime);
      String indexId = mockBackendGlobalState.getIndexId();
      assertEquals("20240820123456789", indexId);
    }
  }
}
