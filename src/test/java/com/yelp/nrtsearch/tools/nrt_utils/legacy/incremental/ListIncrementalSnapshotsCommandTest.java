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
package com.yelp.nrtsearch.tools.nrt_utils.legacy.incremental;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.yelp.nrtsearch.test_utils.AmazonS3Provider;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import picocli.CommandLine;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Object;

public class ListIncrementalSnapshotsCommandTest {
  private static final String TEST_BUCKET = "test-bucket";
  private static final String SERVICE_NAME = "test_service";
  private static final Instant BASE_TIME = Instant.parse("2024-01-02T03:04:05.678Z");

  @Rule public final AmazonS3Provider s3Provider = new AmazonS3Provider(TEST_BUCKET);

  private final ByteArrayOutputStream outBytes = new ByteArrayOutputStream();
  private PrintStream originalOut;

  @Before
  public void captureOut() {
    originalOut = System.out;
    System.setOut(new PrintStream(outBytes, true, StandardCharsets.UTF_8));
  }

  @After
  public void restoreOut() {
    System.setOut(originalOut);
  }

  private List<String> outputLines() {
    return Arrays.asList(outBytes.toString(StandardCharsets.UTF_8).split("\\R"));
  }

  private int runCommand(String... args) {
    ListIncrementalSnapshotsCommand command = new ListIncrementalSnapshotsCommand();
    command.setS3Client(s3Provider.getAmazonS3());
    return new CommandLine(command).execute(args);
  }

  private void putObject(String key) {
    s3Provider
        .getAmazonS3()
        .putObject(
            PutObjectRequest.builder().bucket(TEST_BUCKET).key(key).build(),
            RequestBody.fromString("{}"));
  }

  private static String timeString(int offsetSeconds) {
    return String.valueOf(BASE_TIME.plusSeconds(offsetSeconds).toEpochMilli());
  }

  private static String expectedLine(String indexResource, int offsetSeconds) {
    return indexResource
        + "/"
        + timeString(offsetSeconds)
        + " ("
        + BASE_TIME.plusSeconds(offsetSeconds)
        + ")";
  }

  private void putSnapshot(String snapshotRoot, String indexResource, int offsetSeconds) {
    putObject(
        IncrementalCommandUtils.getSnapshotIndexMetadataKey(
            snapshotRoot, indexResource, BASE_TIME.plusSeconds(offsetSeconds).toEpochMilli()));
  }

  @Test
  public void testListsSnapshotsForService() {
    String root = SERVICE_NAME + "/snapshots/";
    putSnapshot(root, "index_a-1", 0);
    putSnapshot(root, "index_a-1", 10);
    putSnapshot(root, "index_b-2", 20);
    // data outside the metadata prefix is not listed
    putObject(root + "index_data/index_a-1/" + timeString(0) + "/file");

    assertEquals(0, runCommand("--serviceName", SERVICE_NAME, "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of(
            "Listing snapshots for prefix: " + root + "metadata/",
            expectedLine("index_a-1", 0),
            expectedLine("index_a-1", 10),
            expectedLine("index_b-2", 20)),
        outputLines());
  }

  @Test
  public void testIndexPrefixFilter() {
    String root = SERVICE_NAME + "/snapshots/";
    putSnapshot(root, "index_a-1", 0);
    putSnapshot(root, "index_ab-3", 5);
    putSnapshot(root, "index_b-2", 20);

    assertEquals(
        0,
        runCommand(
            "--serviceName",
            SERVICE_NAME,
            "--bucketName",
            TEST_BUCKET,
            "--indexPrefix",
            "index_a"));
    assertEquals(
        List.of(
            "Listing snapshots for prefix: " + root + "metadata/index_a",
            expectedLine("index_a-1", 0),
            expectedLine("index_ab-3", 5)),
        outputLines());
  }

  @Test
  public void testSnapshotRootWithoutTrailingSlash() {
    putSnapshot("custom/root/", "index_a-1", 0);
    putSnapshot(SERVICE_NAME + "/snapshots/", "index_b-2", 0);

    assertEquals(0, runCommand("--snapshotRoot", "custom/root", "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of(
            "Listing snapshots for prefix: custom/root/metadata/", expectedLine("index_a-1", 0)),
        outputLines());
  }

  @Test
  public void testNoSnapshots() {
    assertEquals(0, runCommand("--serviceName", SERVICE_NAME, "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of("Listing snapshots for prefix: " + SERVICE_NAME + "/snapshots/metadata/"),
        outputLines());
  }

  @Test
  public void testNonTimestampSuffixPrintedWithoutTime() {
    String root = SERVICE_NAME + "/snapshots/";
    putObject(root + "metadata/index_a-1/not_a_time");
    putObject(root + "metadata/index_a-1/extra/" + timeString(0));

    assertEquals(0, runCommand("--serviceName", SERVICE_NAME, "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of(
            "Listing snapshots for prefix: " + root + "metadata/",
            "index_a-1/extra/" + timeString(0),
            "index_a-1/not_a_time"),
        outputLines());
  }

  @Test
  public void testPagination() {
    // S3Mock does not truncate listings, so use a mock client to return two pages
    String root = SERVICE_NAME + "/snapshots/";
    String prefix = root + "metadata/";
    S3Client mockS3 = mock(S3Client.class);
    when(mockS3.listObjectsV2(any(ListObjectsV2Request.class)))
        .thenReturn(
            ListObjectsV2Response.builder()
                .contents(
                    S3Object.builder().key(prefix + "index_a-1/" + timeString(0)).build(),
                    S3Object.builder().key(prefix + "index_a-1/" + timeString(1)).build())
                .isTruncated(true)
                .nextContinuationToken("token1")
                .build())
        .thenReturn(
            ListObjectsV2Response.builder()
                .contents(S3Object.builder().key(prefix + "index_b-2/" + timeString(2)).build())
                .isTruncated(false)
                .build());

    ListIncrementalSnapshotsCommand.listSnapshots(mockS3, TEST_BUCKET, root, prefix);

    assertEquals(
        List.of(
            "Listing snapshots for prefix: " + prefix,
            expectedLine("index_a-1", 0),
            expectedLine("index_a-1", 1),
            expectedLine("index_b-2", 2)),
        outputLines());
    ArgumentCaptor<ListObjectsV2Request> captor =
        ArgumentCaptor.forClass(ListObjectsV2Request.class);
    verify(mockS3, times(2)).listObjectsV2(captor.capture());
    List<ListObjectsV2Request> requests = captor.getAllValues();
    for (ListObjectsV2Request request : requests) {
      assertEquals(TEST_BUCKET, request.bucket());
      assertEquals(prefix, request.prefix());
    }
    assertNull(requests.get(0).continuationToken());
    assertEquals("token1", requests.get(1).continuationToken());
  }

  @Test
  public void testGetTimestampStr() {
    String ts = timeString(0);
    assertEquals(
        BASE_TIME.toString(), ListIncrementalSnapshotsCommand.getTimestampStr("index-1/" + ts));
    assertEquals(
        Instant.EPOCH.toString(), ListIncrementalSnapshotsCommand.getTimestampStr("index-1/0"));
    assertNull(ListIncrementalSnapshotsCommand.getTimestampStr("index-1/not_a_time"));
    assertNull(ListIncrementalSnapshotsCommand.getTimestampStr("index-1/99999999999999999999"));
    assertNull(ListIncrementalSnapshotsCommand.getTimestampStr(ts));
    assertNull(ListIncrementalSnapshotsCommand.getTimestampStr("index-1/extra/" + ts));
  }

  @Test
  public void testMetadataKeyPrefix() {
    assertEquals("root/metadata/", ListIncrementalSnapshotsCommand.getMetadataKeyPrefix("root/"));
  }

  @Test
  public void testServiceNameWithRegexCharacters() {
    String serviceName = "a+b";
    String root = serviceName + "/snapshots/";
    putSnapshot(root, "index_a-1", 0);

    assertEquals(0, runCommand("--serviceName", serviceName, "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of(
            "Listing snapshots for prefix: " + root + "metadata/", expectedLine("index_a-1", 0)),
        outputLines());
  }

  @Test
  public void testMetadataPrefixRepeatedInKey() {
    putObject("m/metadata/idx-m/metadata/x");

    assertEquals(0, runCommand("--snapshotRoot", "m/", "--bucketName", TEST_BUCKET));
    assertEquals(
        List.of("Listing snapshots for prefix: m/metadata/", "idx-m/metadata/x"), outputLines());
  }

  @Test
  public void testFolderMarkerKeySkipped() {
    String root = SERVICE_NAME + "/snapshots/";
    String prefix = root + "metadata/";
    S3Client mockS3 = mock(S3Client.class);
    when(mockS3.listObjectsV2(any(ListObjectsV2Request.class)))
        .thenReturn(
            ListObjectsV2Response.builder()
                .contents(
                    S3Object.builder().key(prefix).build(),
                    S3Object.builder().key(prefix + "index_a-1/" + timeString(0)).build())
                .isTruncated(false)
                .build());

    ListIncrementalSnapshotsCommand.listSnapshots(mockS3, TEST_BUCKET, root, prefix);

    assertEquals(
        List.of("Listing snapshots for prefix: " + prefix, expectedLine("index_a-1", 0)),
        outputLines());
  }
}
