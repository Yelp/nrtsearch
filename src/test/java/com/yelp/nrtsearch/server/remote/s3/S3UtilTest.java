/*
 * Copyright 2023 Yelp Inc.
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
package com.yelp.nrtsearch.server.remote.s3;

import static com.yelp.nrtsearch.server.remote.s3.S3Util.getS3FileName;
import static com.yelp.nrtsearch.server.remote.s3.S3Util.isValidS3FilePath;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;
import com.yelp.nrtsearch.server.remote.s3.S3Util.S3CrtConfig;
import com.yelp.nrtsearch.server.remote.s3.S3Util.S3JavaAsyncConfig;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.exception.SdkServiceException;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.http.nio.netty.SdkEventLoopGroup;
import software.amazon.awssdk.identity.spi.AwsCredentialsIdentity;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3CrtAsyncClientBuilder;
import software.amazon.awssdk.services.s3.crt.S3CrtRetryConfiguration;
import software.amazon.awssdk.services.s3.internal.crt.S3CrtAsyncClient;
import software.amazon.awssdk.services.s3.model.GetBucketLocationRequest;
import software.amazon.awssdk.services.s3.model.GetBucketLocationResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchBucketException;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.S3Exception;

public class S3UtilTest {

  @Test
  public void testIsValidS3FilePath() {
    assertTrue(isValidS3FilePath("s3://random-bucket/path1"));
    assertTrue(isValidS3FilePath("s3://random-bucket/path1/path2"));
    assertTrue(isValidS3FilePath("s3://random-bucket/path1/path2/path3.txt"));
    assertFalse(isValidS3FilePath("s3://random-bucket/path1/path2/"));
    assertFalse(isValidS3FilePath("s3://random-bucket"));
    assertFalse(isValidS3FilePath("/random-bucket/path1"));
    assertFalse(isValidS3FilePath("/random-bucket/path1/path2"));
    assertFalse(isValidS3FilePath("/random-bucket/path1/path2/path3.txt"));
    assertFalse(isValidS3FilePath("C://random-bucket/path1/path2/path3.txt"));
    assertFalse(isValidS3FilePath("~/random-bucket/path1/path2/path3.txt"));
    assertFalse(isValidS3FilePath("http://random-bucket/path1/path2/path3.txt"));
  }

  @Test
  public void testGetS3FileName() {
    assertEquals("path1", getS3FileName("s3://random-bucket/path1"));
    assertEquals("path2", getS3FileName("s3://random-bucket/path1/path2"));
    assertEquals("path3.txt", getS3FileName("s3://random-bucket/path1/path2/path3.txt"));
    assertThrows(IllegalArgumentException.class, () -> getS3FileName("s3://random-bucket"));
    assertThrows(
        IllegalArgumentException.class, () -> getS3FileName("s3://random-bucket/path1/path2/"));
  }

  /**
   * Verifies that buildS3ClientBundle returns a dummy bundle (null async client) when
   * getBucketLocation() throws the given SdkException subtype.
   *
   * <p>Call flow on the error path in buildS3ClientBundle:
   *
   * <ol>
   *   <li>Builder A — line 78: creates clientBuilder (never .build()-ed on error path)
   *   <li>Builder B — line 87: interim client; its .build() returns a mock whose
   *       getBucketLocation() throws the supplied exception
   *   <li>Builder C — line 113: dummy client builder inside the catch block; its .build() returns
   *       the dummy S3Client
   * </ol>
   */
  private void verifyDummyBundleReturnedWhenGetBucketLocationThrows(SdkException exception) {
    NrtsearchConfig config = mock(NrtsearchConfig.class);
    when(config.getBotoCfgPath()).thenReturn(null);
    when(config.getBucketName()).thenReturn("nonexistent-bucket");
    when(config.getEnableGlobalBucketAccess()).thenReturn(false);

    // Builder A: returned for the first S3Client.builder() call (line 78, clientBuilder)
    S3ClientBuilder builderA = mock(S3ClientBuilder.class, RETURNS_SELF);

    // Builder B: returned for the second S3Client.builder() call (line 87, interim client)
    S3Client interimClient = mock(S3Client.class);
    when(interimClient.getBucketLocation(
            any(software.amazon.awssdk.services.s3.model.GetBucketLocationRequest.class)))
        .thenThrow(exception);
    S3ClientBuilder builderB = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(builderB.build()).thenReturn(interimClient);

    // Builder C: returned for the third S3Client.builder() call (line 113, dummy client)
    S3Client dummyClient = mock(S3Client.class);
    S3ClientBuilder builderC = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(builderC.build()).thenReturn(dummyClient);

    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client
          .when(S3Client::builder)
          .thenReturn(builderA)
          .thenReturn(builderB)
          .thenReturn(builderC);

      S3Util.S3ClientBundle bundle = S3Util.buildS3ClientBundle(config);

      assertSame(dummyClient, bundle.s3Client());
      assertNull(bundle.s3AsyncClient());
    }
  }

  @Test
  public void testBuildS3ClientBundle_SdkClientException_returnsDummyBundle() {
    verifyDummyBundleReturnedWhenGetBucketLocationThrows(
        SdkClientException.create("simulated client exception"));
  }

  @Test
  public void testBuildS3ClientBundle_NoSuchBucketException_returnsDummyBundle() {
    verifyDummyBundleReturnedWhenGetBucketLocationThrows(
        NoSuchBucketException.builder().message("nonexistent-bucket").build());
  }

  @Test
  public void testBuildS3ClientBundle_S3Exception_returnsDummyBundle() {
    verifyDummyBundleReturnedWhenGetBucketLocationThrows(
        S3Exception.builder().message("Access Denied").statusCode(403).build());
  }

  @Test
  public void testBuildS3ClientBundle_SdkServiceException_returnsDummyBundle() {
    verifyDummyBundleReturnedWhenGetBucketLocationThrows(
        SdkServiceException.builder().message("service error").statusCode(500).build());
  }

  @Test
  public void testS3JavaAsyncConfig_defaults() {
    String configStr = "bucketName: test-bucket";
    NrtsearchConfig config = new NrtsearchConfig(new ByteArrayInputStream(configStr.getBytes()));
    S3JavaAsyncConfig javaConfig = S3JavaAsyncConfig.fromConfig(config);

    assertEquals(8 * 1024 * 1024L, javaConfig.getMinimumPartSizeInBytes());
    assertEquals(8 * 1024 * 1024L, javaConfig.getThresholdSizeInBytes());
    assertEquals(0L, javaConfig.getApiCallBufferSizeInBytes());
    assertEquals(0, javaConfig.getMaxInFlightParts());
    assertEquals(0, javaConfig.getIoThreads());
    assertEquals(100, javaConfig.getMaxConnections());
    assertEquals(0, javaConfig.getConnectionTimeoutMs());
    assertEquals(60_000, javaConfig.getConnectionAcquisitionTimeoutMs());
    assertEquals(0, javaConfig.getMaxPendingConnectionAcquires());
  }

  @Test
  public void testS3JavaAsyncConfig_customValues() {
    String configStr =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    java:\n"
            + "      minimumPartSize: 16mb\n"
            + "      thresholdSize: 32mb\n"
            + "      apiCallBufferSize: 64mb\n"
            + "      maxInFlightParts: 8\n"
            + "      ioThreads: 16\n"
            + "      maxConnections: 100\n"
            + "      connectionTimeoutMs: 5000\n"
            + "      connectionAcquisitionTimeoutMs: 30000\n"
            + "      maxPendingConnectionAcquires: 20000\n";
    NrtsearchConfig config = new NrtsearchConfig(new ByteArrayInputStream(configStr.getBytes()));
    S3JavaAsyncConfig javaConfig = S3JavaAsyncConfig.fromConfig(config);

    assertEquals(16 * 1024 * 1024L, javaConfig.getMinimumPartSizeInBytes());
    assertEquals(32 * 1024 * 1024L, javaConfig.getThresholdSizeInBytes());
    assertEquals(64 * 1024 * 1024L, javaConfig.getApiCallBufferSizeInBytes());
    assertEquals(8, javaConfig.getMaxInFlightParts());
    assertEquals(16, javaConfig.getIoThreads());
    assertEquals(100, javaConfig.getMaxConnections());
    assertEquals(5000, javaConfig.getConnectionTimeoutMs());
    assertEquals(30000, javaConfig.getConnectionAcquisitionTimeoutMs());
    assertEquals(20000, javaConfig.getMaxPendingConnectionAcquires());
  }

  @Test
  public void testS3JavaAsyncConfig_invalidMinimumPartSize() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(0L, 8 * 1024 * 1024L, 0L, 0, 0, 0, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(-1L, 8 * 1024 * 1024L, 0L, 0, 0, 0, 0, 0, 0));
  }

  @Test
  public void testS3JavaAsyncConfig_invalidThresholdSize() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(8 * 1024 * 1024L, 0L, 0L, 0, 0, 0, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(8 * 1024 * 1024L, -1L, 0L, 0, 0, 0, 0, 0, 0));
  }

  @Test
  public void testS3JavaAsyncConfig_invalidNettySettings() {
    long minPart = 8 * 1024 * 1024L;
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(minPart, minPart, 0L, 0, 0, -1, 0, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(minPart, minPart, 0L, 0, 0, 0, -1, 0, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(minPart, minPart, 0L, 0, 0, 0, 0, -1, 0));
    assertThrows(
        IllegalArgumentException.class,
        () -> new S3JavaAsyncConfig(minPart, minPart, 0L, 0, 0, 0, 0, 0, -1));
  }

  @Test
  public void testSizeStrToBytes() {
    assertEquals(1024L, S3CrtConfig.sizeStrToBytes("1kb"));
    assertEquals(1024L, S3CrtConfig.sizeStrToBytes("1KB"));
    assertEquals(8 * 1024 * 1024L, S3CrtConfig.sizeStrToBytes("8mb"));
    assertEquals(2L * 1024 * 1024 * 1024, S3CrtConfig.sizeStrToBytes("2gb"));
    assertEquals(1048576L, S3CrtConfig.sizeStrToBytes("1048576"));
    assertThrows(IllegalArgumentException.class, () -> S3CrtConfig.sizeStrToBytes("mb"));
    assertThrows(NumberFormatException.class, () -> S3CrtConfig.sizeStrToBytes("abc"));
  }

  @Test
  public void testInvalidAsyncClientType() {
    NrtsearchConfig config = mock(NrtsearchConfig.class);
    when(config.getBotoCfgPath()).thenReturn(null);
    when(config.getBucketName()).thenReturn("test-bucket");
    when(config.getEnableGlobalBucketAccess()).thenReturn(false);
    when(config.getMaxS3ClientRetries()).thenReturn(0);

    com.yelp.nrtsearch.server.config.YamlConfigReader configReader =
        mock(com.yelp.nrtsearch.server.config.YamlConfigReader.class);
    when(config.getConfigReader()).thenReturn(configReader);
    when(configReader.getString("remoteConfig.s3.asyncClientType", "java"))
        .thenReturn("unknown_type");

    // The final sync S3Client built from builderA.build()
    software.amazon.awssdk.services.s3.S3ServiceClientConfiguration serviceClientConfig =
        mock(software.amazon.awssdk.services.s3.S3ServiceClientConfiguration.class);
    when(serviceClientConfig.region()).thenReturn(software.amazon.awssdk.regions.Region.US_EAST_1);
    S3Client finalS3Client = mock(S3Client.class);
    when(finalS3Client.serviceClientConfiguration()).thenReturn(serviceClientConfig);

    // Builder A: clientBuilder — its .build() returns the final sync client
    S3ClientBuilder builderA = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(builderA.build()).thenReturn(finalS3Client);

    // Builder B: interim client — getBucketLocation succeeds
    S3Client interimClient = mock(S3Client.class);
    GetBucketLocationResponse locationResponse =
        GetBucketLocationResponse.builder().locationConstraint("us-east-1").build();
    when(interimClient.getBucketLocation(
            any(software.amazon.awssdk.services.s3.model.GetBucketLocationRequest.class)))
        .thenReturn(locationResponse);
    S3ClientBuilder builderB = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(builderB.build()).thenReturn(interimClient);

    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(builderA).thenReturn(builderB);

      assertThrows(IllegalArgumentException.class, () -> S3Util.buildS3ClientBundle(config));
    }
  }

  // ---- S3CrtConfig ----

  private static NrtsearchConfig yamlConfig(String yaml) {
    return new NrtsearchConfig(new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }

  @Test
  public void testS3CrtConfig_defaults() {
    S3CrtConfig crtConfig = S3CrtConfig.fromConfig(yamlConfig("bucketName: test-bucket"));
    assertEquals(0.0, crtConfig.getTargetThroughputInGbps(), 0.0);
    assertEquals(0, crtConfig.getMaxConcurrency());
    assertEquals(8 * 1024 * 1024L, crtConfig.getMinimumPartSizeInBytes());
    assertEquals(0L, crtConfig.getMaxNativeMemoryLimitInBytes());
  }

  @Test
  public void testS3CrtConfig_targetThroughput() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    crt:\n"
            + "      targetThroughputInGbps: 2.5\n"
            + "      minimumPartSize: 16mb\n"
            + "      maxNativeMemoryLimit: 1gb\n";
    S3CrtConfig crtConfig = S3CrtConfig.fromConfig(yamlConfig(yaml));
    assertEquals(2.5, crtConfig.getTargetThroughputInGbps(), 0.0);
    assertEquals(0, crtConfig.getMaxConcurrency());
    assertEquals(16 * 1024 * 1024L, crtConfig.getMinimumPartSizeInBytes());
    assertEquals(1024L * 1024 * 1024, crtConfig.getMaxNativeMemoryLimitInBytes());
  }

  @Test
  public void testS3CrtConfig_maxConcurrency() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    crt:\n"
            + "      maxConcurrency: 64\n"
            + "      minimumPartSize: 512kb\n";
    S3CrtConfig crtConfig = S3CrtConfig.fromConfig(yamlConfig(yaml));
    assertEquals(0.0, crtConfig.getTargetThroughputInGbps(), 0.0);
    assertEquals(64, crtConfig.getMaxConcurrency());
    assertEquals(512 * 1024L, crtConfig.getMinimumPartSizeInBytes());
    assertEquals(0L, crtConfig.getMaxNativeMemoryLimitInBytes());
  }

  @Test
  public void testS3CrtConfig_bothThroughputAndConcurrencyFromConfig() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    crt:\n"
            + "      targetThroughputInGbps: 10\n"
            + "      maxConcurrency: 64\n";
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> S3CrtConfig.fromConfig(yamlConfig(yaml)));
    assertEquals("Only one of targetThroughputInGbps or maxConcurrency may be set", e.getMessage());
  }

  @Test
  public void testS3CrtConfig_invalidMinimumPartSizeFromConfig() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    crt:\n"
            + "      minimumPartSize: 0\n";
    IllegalArgumentException e =
        assertThrows(
            IllegalArgumentException.class, () -> S3CrtConfig.fromConfig(yamlConfig(yaml)));
    assertEquals("minimumPartSizeInBytes must be > 0", e.getMessage());
  }

  @Test
  public void testS3CrtConfig_constructorValidation() {
    long partSize = 8 * 1024 * 1024L;
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> new S3CrtConfig(1.0, 1, partSize, 0));
    assertEquals("Only one of targetThroughputInGbps or maxConcurrency may be set", e.getMessage());
    e = assertThrows(IllegalArgumentException.class, () -> new S3CrtConfig(0, 0, 0, 0));
    assertEquals("minimumPartSizeInBytes must be > 0", e.getMessage());
    e = assertThrows(IllegalArgumentException.class, () -> new S3CrtConfig(0, 0, -1, 0));
    assertEquals("minimumPartSizeInBytes must be > 0", e.getMessage());
    e = assertThrows(IllegalArgumentException.class, () -> new S3CrtConfig(0, 0, partSize, -1));
    assertEquals("maxNativeMemoryLimitInBytes must be >= 0", e.getMessage());
  }

  @Test
  public void testS3CrtConfig_constructorValid() {
    S3CrtConfig neither = new S3CrtConfig(0, 0, 1, 0);
    assertEquals(0.0, neither.getTargetThroughputInGbps(), 0.0);
    assertEquals(0, neither.getMaxConcurrency());
    assertEquals(1L, neither.getMinimumPartSizeInBytes());
    assertEquals(0L, neither.getMaxNativeMemoryLimitInBytes());

    S3CrtConfig throughput = new S3CrtConfig(5.0, 0, 100, 200);
    assertEquals(5.0, throughput.getTargetThroughputInGbps(), 0.0);
    assertEquals(100L, throughput.getMinimumPartSizeInBytes());
    assertEquals(200L, throughput.getMaxNativeMemoryLimitInBytes());

    S3CrtConfig concurrency = new S3CrtConfig(0, 10, 100, 0);
    assertEquals(10, concurrency.getMaxConcurrency());
  }

  @Test
  public void testSizeStrToBytes_mixedCaseAndDecimals() {
    assertEquals(1024L * 1024, S3CrtConfig.sizeStrToBytes("1Mb"));
    assertEquals(3L * 1024 * 1024 * 1024, S3CrtConfig.sizeStrToBytes("3GB"));
    assertEquals(1536L, S3CrtConfig.sizeStrToBytes("1.5kb"));
    assertEquals(512L * 1024, S3CrtConfig.sizeStrToBytes("0.5mb"));
    assertEquals(1024L * 1024 * 1024 / 4, S3CrtConfig.sizeStrToBytes("0.25gb"));
    assertEquals(0L, S3CrtConfig.sizeStrToBytes("0"));
    assertEquals(12L, S3CrtConfig.sizeStrToBytes("12"));
  }

  @Test
  public void testSizeStrToBytes_invalid() {
    assertThrows(IllegalArgumentException.class, () -> S3CrtConfig.sizeStrToBytes(""));
    assertThrows(IllegalArgumentException.class, () -> S3CrtConfig.sizeStrToBytes("kb"));
    assertThrows(IllegalArgumentException.class, () -> S3CrtConfig.sizeStrToBytes("GB"));
    assertThrows(NumberFormatException.class, () -> S3CrtConfig.sizeStrToBytes("10tb"));
    assertThrows(NumberFormatException.class, () -> S3CrtConfig.sizeStrToBytes("xmb"));
    assertThrows(NumberFormatException.class, () -> S3CrtConfig.sizeStrToBytes("1.2.3kb"));
  }

  // ---- doesKeyExist ----

  @Test
  public void testDoesKeyExist_exists() {
    S3Client s3Client = mock(S3Client.class);
    when(s3Client.headObject(any(HeadObjectRequest.class)))
        .thenReturn(HeadObjectResponse.builder().build());
    assertTrue(S3Util.doesKeyExist(s3Client, "bucket", "path/key"));

    ArgumentCaptor<HeadObjectRequest> captor = ArgumentCaptor.forClass(HeadObjectRequest.class);
    verify(s3Client).headObject(captor.capture());
    assertEquals("bucket", captor.getValue().bucket());
    assertEquals("path/key", captor.getValue().key());
  }

  @Test
  public void testDoesKeyExist_noSuchKey() {
    S3Client s3Client = mock(S3Client.class);
    when(s3Client.headObject(any(HeadObjectRequest.class)))
        .thenThrow(NoSuchKeyException.builder().message("missing").build());
    assertFalse(S3Util.doesKeyExist(s3Client, "bucket", "key"));
  }

  @Test
  public void testDoesKeyExist_s3Exception404() {
    S3Client s3Client = mock(S3Client.class);
    when(s3Client.headObject(any(HeadObjectRequest.class)))
        .thenThrow(S3Exception.builder().message("Not Found").statusCode(404).build());
    assertFalse(S3Util.doesKeyExist(s3Client, "bucket", "key"));
  }

  @Test
  public void testDoesKeyExist_s3ExceptionOtherStatus() {
    for (int status : new int[] {400, 403, 500, 503}) {
      S3Client s3Client = mock(S3Client.class);
      S3Exception exception =
          (S3Exception) S3Exception.builder().message("error").statusCode(status).build();
      when(s3Client.headObject(any(HeadObjectRequest.class))).thenThrow(exception);
      S3Exception thrown =
          assertThrows(S3Exception.class, () -> S3Util.doesKeyExist(s3Client, "bucket", "key"));
      assertSame(exception, thrown);
    }
  }

  @Test
  public void testDoesKeyExist_otherExceptionPropagates() {
    S3Client s3Client = mock(S3Client.class);
    SdkClientException exception = SdkClientException.create("network");
    when(s3Client.headObject(any(HeadObjectRequest.class))).thenThrow(exception);
    SdkClientException thrown =
        assertThrows(
            SdkClientException.class, () -> S3Util.doesKeyExist(s3Client, "bucket", "key"));
    assertSame(exception, thrown);
  }

  // ---- parseS3Uri ----

  @Test
  public void testParseS3Uri() {
    assertEquals(
        new S3Util.S3UriComponents("bucket", "a/b/c.txt"),
        S3Util.parseS3Uri("s3://bucket/a/b/c.txt"));
    assertEquals(new S3Util.S3UriComponents("bucket", ""), S3Util.parseS3Uri("s3://bucket"));
    assertEquals(
        new S3Util.S3UriComponents("bucket", "dir/"), S3Util.parseS3Uri("s3://bucket/dir/"));
    assertThrows(IllegalArgumentException.class, () -> S3Util.parseS3Uri(null));
    assertThrows(IllegalArgumentException.class, () -> S3Util.parseS3Uri("http://bucket/key"));
  }

  // ---- buildS3ClientBundle ----

  /**
   * Build a client bundle from the given yaml, with the bucket location lookup returning the given
   * location constraint. The interim client used for the lookup is a mock; the final sync and async
   * clients are real SDK clients that do not perform network calls when built.
   */
  private S3Util.S3ClientBundle buildBundle(
      String yaml, String locationConstraint, S3Client interimClient) {
    NrtsearchConfig config = yamlConfig(yaml);
    when(interimClient.getBucketLocation(any(GetBucketLocationRequest.class)))
        .thenReturn(
            GetBucketLocationResponse.builder().locationConstraint(locationConstraint).build());
    S3ClientBuilder interimBuilder = mock(S3ClientBuilder.class, RETURNS_SELF);
    when(interimBuilder.build()).thenReturn(interimClient);
    // created before static mocking, so this is a real builder
    S3ClientBuilder realBuilder = S3Client.builder();
    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(realBuilder).thenReturn(interimBuilder);
      return S3Util.buildS3ClientBundle(config);
    }
  }

  private S3Util.S3ClientBundle buildBundle(String yaml, String locationConstraint) {
    return buildBundle(yaml, locationConstraint, mock(S3Client.class));
  }

  private static void closeBundle(S3Util.S3ClientBundle bundle) {
    bundle.s3Client().close();
    if (bundle.s3AsyncClient() != null) {
      bundle.s3AsyncClient().close();
    }
  }

  private void assertDetectedRegion(String locationConstraint, Region expected) {
    S3Client interimClient = mock(S3Client.class);
    S3Util.S3ClientBundle bundle =
        buildBundle("bucketName: test-bucket", locationConstraint, interimClient);
    try {
      assertEquals(expected, bundle.s3Client().serviceClientConfiguration().region());
      assertEquals(expected, bundle.s3AsyncClient().serviceClientConfiguration().region());
      ArgumentCaptor<GetBucketLocationRequest> captor =
          ArgumentCaptor.forClass(GetBucketLocationRequest.class);
      verify(interimClient).getBucketLocation(captor.capture());
      assertEquals("test-bucket", captor.getValue().bucket());
      verify(interimClient).close();
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_regionFromLocation() {
    assertDetectedRegion("us-west-2", Region.US_WEST_2);
  }

  @Test
  public void testBuildS3ClientBundle_nullLocationIsUsEast1() {
    assertDetectedRegion(null, Region.US_EAST_1);
  }

  @Test
  public void testBuildS3ClientBundle_emptyLocationIsUsEast1() {
    assertDetectedRegion("", Region.US_EAST_1);
  }

  @Test
  public void testBuildS3ClientBundle_legacyUsLocationIsUsEast1() {
    assertDetectedRegion("US", Region.US_EAST_1);
  }

  @Test
  public void testBuildS3ClientBundle_defaultJavaAsyncClient() {
    S3Util.S3ClientBundle bundle = buildBundle("bucketName: test-bucket", "us-west-2");
    try {
      assertNotNull(bundle.s3Client());
      assertNotNull(bundle.s3AsyncClient());
      assertFalse(bundle.s3AsyncClient() instanceof S3CrtAsyncClient);
      // config default
      assertEquals(
          20,
          bundle
              .s3Client()
              .serviceClientConfiguration()
              .overrideConfiguration()
              .retryPolicy()
              .get()
              .numRetries()
              .intValue());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_javaAsyncClientCaseInsensitive() {
    String yaml =
        "bucketName: test-bucket\n" + "remoteConfig:\n" + "  s3:\n" + "    asyncClientType: JAVA\n";
    S3Util.S3ClientBundle bundle = buildBundle(yaml, "us-west-2");
    try {
      assertNotNull(bundle.s3AsyncClient());
      assertFalse(bundle.s3AsyncClient() instanceof S3CrtAsyncClient);
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_retries() {
    String yaml = "bucketName: test-bucket\nmaxS3ClientRetries: 7\n";
    S3Util.S3ClientBundle bundle = buildBundle(yaml, "us-west-2");
    try {
      assertEquals(
          7,
          bundle
              .s3Client()
              .serviceClientConfiguration()
              .overrideConfiguration()
              .retryPolicy()
              .get()
              .numRetries()
              .intValue());
      assertEquals(
          7,
          bundle
              .s3AsyncClient()
              .serviceClientConfiguration()
              .overrideConfiguration()
              .retryPolicy()
              .get()
              .numRetries()
              .intValue());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_crtRetries() {
    String yaml =
        "bucketName: test-bucket\n"
            + "maxS3ClientRetries: 7\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    asyncClientType: crt\n";
    S3CrtAsyncClientBuilder crtBuilder = spy(S3CrtAsyncClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<S3CrtAsyncClient> mockedCrt =
        mockStatic(S3CrtAsyncClient.class, CALLS_REAL_METHODS)) {
      mockedCrt.when(S3CrtAsyncClient::builder).thenReturn(crtBuilder);
      bundle = buildBundle(yaml, "us-west-2");
    }
    try {
      assertTrue(bundle.s3AsyncClient() instanceof S3CrtAsyncClient);
      verify(crtBuilder)
          .retryConfiguration(S3CrtRetryConfiguration.builder().numRetries(7).build());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_crtAsyncClient() {
    String yaml =
        "bucketName: test-bucket\n" + "remoteConfig:\n" + "  s3:\n" + "    asyncClientType: crt\n";
    S3Util.S3ClientBundle bundle = buildBundle(yaml, "us-west-2");
    try {
      assertTrue(bundle.s3AsyncClient() instanceof S3CrtAsyncClient);
      assertEquals(Region.US_WEST_2, bundle.s3Client().serviceClientConfiguration().region());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_crtAsyncClientOptions() {
    String throughputYaml =
        "bucketName: test-bucket\n"
            + "enableGlobalBucketAccess: true\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    asyncClientType: CRT\n"
            + "    crt:\n"
            + "      targetThroughputInGbps: 5\n"
            + "      maxNativeMemoryLimit: 2gb\n";
    String concurrencyYaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    asyncClientType: crt\n"
            + "    crt:\n"
            + "      maxConcurrency: 16\n";
    for (String yaml : new String[] {throughputYaml, concurrencyYaml}) {
      S3CrtAsyncClientBuilder crtBuilder = spy(S3CrtAsyncClient.builder());
      S3Util.S3ClientBundle bundle;
      try (MockedStatic<S3CrtAsyncClient> mockedCrt =
          mockStatic(S3CrtAsyncClient.class, CALLS_REAL_METHODS)) {
        mockedCrt.when(S3CrtAsyncClient::builder).thenReturn(crtBuilder);
        bundle = buildBundle(yaml, "us-west-2");
      }
      try {
        assertTrue(bundle.s3AsyncClient() instanceof S3CrtAsyncClient);
        verify(crtBuilder).region(Region.US_WEST_2);
        verify(crtBuilder).minimumPartSizeInBytes(8 * 1024 * 1024L);
        if (yaml == throughputYaml) {
          verify(crtBuilder).targetThroughputInGbps(5.0);
          verify(crtBuilder, never()).maxConcurrency(anyInt());
          verify(crtBuilder).maxNativeMemoryLimitInBytes(2L * 1024 * 1024 * 1024);
          verify(crtBuilder).crossRegionAccessEnabled(true);
        } else {
          verify(crtBuilder).maxConcurrency(16);
          verify(crtBuilder, never()).targetThroughputInGbps(anyDouble());
          verify(crtBuilder, never()).maxNativeMemoryLimitInBytes(anyLong());
          verify(crtBuilder, never()).crossRegionAccessEnabled(anyBoolean());
        }
      } finally {
        closeBundle(bundle);
      }
    }
  }

  @Test
  public void testBuildS3ClientBundle_javaAsyncNettyOptions() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    java:\n"
            + "      apiCallBufferSize: 16mb\n"
            + "      maxInFlightParts: 4\n"
            + "      ioThreads: 2\n"
            + "      maxConnections: 25\n"
            + "      connectionTimeoutMs: 1500\n"
            + "      connectionAcquisitionTimeoutMs: 2500\n"
            + "      maxPendingConnectionAcquires: 300\n";
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = buildBundle(yaml, "us-west-2");
    }
    try {
      assertNotNull(bundle.s3AsyncClient());
      verify(nettyBuilder).eventLoopGroupBuilder(any(SdkEventLoopGroup.Builder.class));
      verify(nettyBuilder).maxConcurrency(25);
      verify(nettyBuilder).connectionTimeout(Duration.ofMillis(1500));
      verify(nettyBuilder).connectionAcquisitionTimeout(Duration.ofMillis(2500));
      verify(nettyBuilder).maxPendingConnectionAcquires(300);
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_javaAsyncDefaultNettyOptions() {
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = buildBundle("bucketName: test-bucket", "us-west-2");
    }
    try {
      // only the non-zero config defaults are applied
      verify(nettyBuilder, never()).eventLoopGroupBuilder(any());
      verify(nettyBuilder).maxConcurrency(100);
      verify(nettyBuilder, never()).connectionTimeout(any());
      verify(nettyBuilder).connectionAcquisitionTimeout(Duration.ofMillis(60_000));
      verify(nettyBuilder, never()).maxPendingConnectionAcquires(anyInt());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_javaAsyncNoNettyOptions() {
    String yaml =
        "bucketName: test-bucket\n"
            + "remoteConfig:\n"
            + "  s3:\n"
            + "    java:\n"
            + "      maxConnections: 0\n"
            + "      connectionAcquisitionTimeoutMs: 0\n";
    NettyNioAsyncHttpClient.Builder nettyBuilder = spy(NettyNioAsyncHttpClient.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<NettyNioAsyncHttpClient> mockedNetty =
        mockStatic(NettyNioAsyncHttpClient.class, CALLS_REAL_METHODS)) {
      mockedNetty.when(NettyNioAsyncHttpClient::builder).thenReturn(nettyBuilder);
      bundle = buildBundle(yaml, "us-west-2");
    }
    try {
      assertNotNull(bundle.s3AsyncClient());
      // the SDK may still create a default netty client, but none of the options are applied
      verify(nettyBuilder, never()).eventLoopGroupBuilder(any());
      verify(nettyBuilder, never()).maxConcurrency(any());
      verify(nettyBuilder, never()).connectionTimeout(any());
      verify(nettyBuilder, never()).connectionAcquisitionTimeout(any());
      verify(nettyBuilder, never()).maxPendingConnectionAcquires(any());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_globalBucketAccess() {
    String yaml = "bucketName: test-bucket\nenableGlobalBucketAccess: true\n";
    S3ClientBuilder interimBuilder = mock(S3ClientBuilder.class, RETURNS_SELF);
    S3Client interimClient = mock(S3Client.class);
    when(interimClient.getBucketLocation(any(GetBucketLocationRequest.class)))
        .thenReturn(GetBucketLocationResponse.builder().locationConstraint("eu-west-1").build());
    when(interimBuilder.build()).thenReturn(interimClient);
    S3ClientBuilder finalBuilder = spy(S3Client.builder());
    S3Util.S3ClientBundle bundle;
    try (MockedStatic<S3Client> mockedS3Client = mockStatic(S3Client.class)) {
      mockedS3Client.when(S3Client::builder).thenReturn(finalBuilder).thenReturn(interimBuilder);
      bundle = S3Util.buildS3ClientBundle(yamlConfig(yaml));
    }
    try {
      verify(finalBuilder).crossRegionAccessEnabled(true);
      verify(interimBuilder).crossRegionAccessEnabled(true);
      assertEquals(Region.EU_WEST_1, bundle.s3Client().serviceClientConfiguration().region());
    } finally {
      closeBundle(bundle);
    }
  }

  @Test
  public void testBuildS3ClientBundle_botoCfgPath() throws IOException {
    Path credsFile = Files.createTempFile("s3util-creds", ".cfg");
    try {
      Files.writeString(
          credsFile,
          "[default]\naws_access_key_id = test_access_key\naws_secret_access_key = test_secret\n");
      String yaml = "bucketName: test-bucket\nbotoCfgPath: " + credsFile + "\n";
      S3Util.S3ClientBundle bundle = buildBundle(yaml, "us-west-2");
      try {
        AwsCredentialsIdentity creds =
            bundle
                .s3Client()
                .serviceClientConfiguration()
                .credentialsProvider()
                .resolveIdentity()
                .join();
        assertEquals("test_access_key", creds.accessKeyId());
        assertEquals("test_secret", creds.secretAccessKey());
      } finally {
        closeBundle(bundle);
      }
    } finally {
      Files.deleteIfExists(credsFile);
    }
  }
}
