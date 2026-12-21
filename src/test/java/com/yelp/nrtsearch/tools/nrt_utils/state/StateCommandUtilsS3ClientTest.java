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
package com.yelp.nrtsearch.tools.nrt_utils.state;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.remote.RemoteBackend;
import com.yelp.nrtsearch.server.remote.s3.S3Backend;
import com.yelp.nrtsearch.server.remote.s3.S3Util;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.GetBucketLocationRequest;
import software.amazon.awssdk.services.s3.model.GetBucketLocationResponse;

/** Unit tests for the S3 client creation helpers in {@link StateCommandUtils}. */
public class StateCommandUtilsS3ClientTest {
  private static final String BUCKET = "state-bucket";

  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private String writeCredsFile() throws IOException {
    File credsFile = folder.newFile("credentials");
    Files.writeString(
        credsFile.toPath(),
        "[default]\n"
            + "aws_access_key_id = default_key\n"
            + "aws_secret_access_key = default_secret\n"
            + "[custom]\n"
            + "aws_access_key_id = custom_key\n"
            + "aws_secret_access_key = custom_secret\n");
    return credsFile.getAbsolutePath();
  }

  private static AwsCredentialsIdentity resolveCredentials(S3Client s3Client) {
    return s3Client.serviceClientConfiguration().credentialsProvider().resolveIdentity().join();
  }

  private static int numRetries(S3Client s3Client) {
    return s3Client
        .serviceClientConfiguration()
        .overrideConfiguration()
        .retryPolicy()
        .get()
        .numRetries();
  }

  private static void closeBundle(S3Util.S3ClientBundle bundle) {
    bundle.s3Client().close();
    bundle.s3AsyncClient().close();
  }

  @Test
  public void testCreateS3Client_explicitRegionAndCredsFile() throws IOException {
    String credsFile = writeCredsFile();
    try (S3Client s3Client =
        StateCommandUtils.createS3Client(BUCKET, "us-west-2", credsFile, "custom", 5)) {
      assertEquals(Region.US_WEST_2, s3Client.serviceClientConfiguration().region());
      AwsCredentialsIdentity creds = resolveCredentials(s3Client);
      assertEquals("custom_key", creds.accessKeyId());
      assertEquals("custom_secret", creds.secretAccessKey());
      assertEquals(5, numRetries(s3Client));
    }
  }

  @Test
  public void testCreateS3Client_credsFileDefaultProfile() throws IOException {
    String credsFile = writeCredsFile();
    try (S3Client s3Client =
        StateCommandUtils.createS3Client(BUCKET, "eu-west-1", credsFile, "default", 0)) {
      assertEquals(Region.EU_WEST_1, s3Client.serviceClientConfiguration().region());
      AwsCredentialsIdentity creds = resolveCredentials(s3Client);
      assertEquals("default_key", creds.accessKeyId());
      assertEquals(0, numRetries(s3Client));
    }
  }

  @Test
  public void testCreateS3Client_defaultCredentials() {
    try (S3Client s3Client = StateCommandUtils.createS3Client(BUCKET, "us-east-2", null, null, 3)) {
      assertEquals(Region.US_EAST_2, s3Client.serviceClientConfiguration().region());
      assertNotNull(s3Client.serviceClientConfiguration().credentialsProvider());
      assertEquals(3, numRetries(s3Client));
    }
  }

  /**
   * Create a client with region detection, where the bucket location lookup on the (mocked) interim
   * client returns the given location constraint.
   */
  private S3Client createWithDetectedRegion(String locationConstraint, S3Client interimClient) {
    when(interimClient.getBucketLocation(any(GetBucketLocationRequest.class)))
        .thenReturn(
            GetBucketLocationResponse.builder().locationConstraint(locationConstraint).build());
    S3ClientBuilder interimBuilder = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(interimBuilder.build()).thenReturn(interimClient);
    // created before static mocking, so this is a real builder
    S3ClientBuilder realBuilder = S3Client.builder();
    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(interimBuilder).thenReturn(realBuilder);
      return StateCommandUtils.createS3Client(BUCKET, null, null, null, 2);
    }
  }

  private void assertDetectedRegion(String locationConstraint, Region expected) {
    S3Client interimClient = mock(S3Client.class);
    try (S3Client s3Client = createWithDetectedRegion(locationConstraint, interimClient)) {
      assertEquals(expected, s3Client.serviceClientConfiguration().region());
    }
    ArgumentCaptor<GetBucketLocationRequest> captor =
        ArgumentCaptor.forClass(GetBucketLocationRequest.class);
    verify(interimClient).getBucketLocation(captor.capture());
    assertEquals(BUCKET, captor.getValue().bucket());
    verify(interimClient).close();
  }

  @Test
  public void testCreateS3Client_detectRegion() {
    assertDetectedRegion("ap-southeast-2", Region.AP_SOUTHEAST_2);
  }

  @Test
  public void testCreateS3Client_detectRegionNullIsUsEast1() {
    assertDetectedRegion(null, Region.US_EAST_1);
  }

  @Test
  public void testCreateS3Client_detectRegionEmptyIsUsEast1() {
    assertDetectedRegion("", Region.US_EAST_1);
  }

  @Test
  public void testCreateS3Client_detectRegionLegacyUsIsUsEast1() {
    assertDetectedRegion("US", Region.US_EAST_1);
  }

  @Test
  public void testCreateS3Client_detectRegionFailureClosesInterimClient() {
    S3Client interimClient = mock(S3Client.class);
    SdkClientException exception = SdkClientException.create("simulated failure");
    when(interimClient.getBucketLocation(any(GetBucketLocationRequest.class))).thenThrow(exception);
    S3ClientBuilder interimBuilder = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(interimBuilder.build()).thenReturn(interimClient);
    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(interimBuilder);
      SdkClientException thrown =
          assertThrows(
              SdkClientException.class,
              () -> StateCommandUtils.createS3Client(BUCKET, null, null, null, 2));
      assertSame(exception, thrown);
    }
    verify(interimClient).close();
  }

  @Test
  public void testCreateS3ClientBundle_noNettyOptions() throws IOException {
    String credsFile = writeCredsFile();
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = StateCommandUtils.createS3ClientBundle(BUCKET, "us-west-2", credsFile, "custom", 4);
    }
    try {
      assertEquals(Region.US_WEST_2, bundle.s3Client().serviceClientConfiguration().region());
      assertEquals(Region.US_WEST_2, bundle.s3AsyncClient().serviceClientConfiguration().region());
      assertEquals(4, numRetries(bundle.s3Client()));
      AwsCredentialsIdentity asyncCreds =
          bundle
              .s3AsyncClient()
              .serviceClientConfiguration()
              .credentialsProvider()
              .resolveIdentity()
              .join();
      assertEquals("custom_key", asyncCreds.accessKeyId());
      verify(nettyBuilder, never()).maxConcurrency(any());
      verify(nettyBuilder, never()).connectionAcquisitionTimeout(any());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testCreateS3ClientBundle_maxConcurrency() {
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = StateCommandUtils.createS3ClientBundle(BUCKET, "us-west-2", null, null, 1, 32);
    }
    try {
      verify(nettyBuilder).maxConcurrency(32);
      verify(nettyBuilder, never()).connectionAcquisitionTimeout(any());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testCreateS3ClientBundle_connectionAcquisitionTimeout() {
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle =
          StateCommandUtils.createS3ClientBundle(BUCKET, "us-west-2", null, null, 1, 0, 45_000L);
    }
    try {
      verify(nettyBuilder, never()).maxConcurrency(anyInt());
      verify(nettyBuilder).connectionAcquisitionTimeout(Duration.ofMillis(45_000));
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testCreateS3ClientBundle_allNettyOptions() {
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = StateCommandUtils.createS3ClientBundle(BUCKET, "us-west-2", null, null, 1, 8, 500L);
    }
    try {
      verify(nettyBuilder).maxConcurrency(8);
      verify(nettyBuilder).connectionAcquisitionTimeout(Duration.ofMillis(500));
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testGetResourceName_emptyIndexId() throws IOException {
    S3Backend s3Backend = mock(S3Backend.class);
    when(s3Backend.exists("service", RemoteBackend.GlobalResourceType.GLOBAL_STATE))
        .thenReturn(true);
    String globalState = "{\"indices\":{\"test_index\":{\"id\":\"\",\"started\":true}}}";
    when(s3Backend.downloadGlobalState("service"))
        .thenReturn(new ByteArrayInputStream(globalState.getBytes(StandardCharsets.UTF_8)));
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class,
            () -> StateCommandUtils.getResourceName(s3Backend, "service", "test_index", false));
    assertEquals("Index id is empty for index: \"test_index\"", e.getMessage());
  }

  @Test
  public void testGetResourceName_ignoresUnknownGlobalStateFields() throws IOException {
    S3Backend s3Backend = mock(S3Backend.class);
    when(s3Backend.exists("service", RemoteBackend.GlobalResourceType.GLOBAL_STATE))
        .thenReturn(true);
    String globalState =
        "{\"unknownField\":1,\"indices\":{\"test_index\":{\"id\":\"abc-123\",\"started\":true}}}";
    when(s3Backend.downloadGlobalState("service"))
        .thenReturn(new ByteArrayInputStream(globalState.getBytes(StandardCharsets.UTF_8)));
    assertEquals(
        "test_index-abc-123",
        StateCommandUtils.getResourceName(s3Backend, "service", "test_index", false));
  }
}
