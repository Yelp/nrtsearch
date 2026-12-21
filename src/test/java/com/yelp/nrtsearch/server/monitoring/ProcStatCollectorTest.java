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
package com.yelp.nrtsearch.server.monitoring;

import static org.junit.Assert.assertEquals;

import io.prometheus.metrics.model.snapshots.GaugeSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshot;
import io.prometheus.metrics.model.snapshots.MetricSnapshots;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ProcStatCollectorTest {
  @Rule public final TemporaryFolder folder = new TemporaryFolder();

  private static String statLine(long minor, long childMinor, long major, long childMajor) {
    return "12345 (java) S 1 12345 12345 0 -1 4194560 "
        + minor
        + " "
        + childMinor
        + " "
        + major
        + " "
        + childMajor
        + " 50 60 0 0 20 0 42 0 100 1000000 2000 18446744073709551615 1 1 0 0 0 0 0 0 0 0 0 0"
        + " 17 3 0 0 0 0 0 0 0 0 0 0 0 0 0\n";
  }

  private File writeStatFile(String contents) throws IOException {
    File statFile = new File(folder.getRoot(), "stat");
    Files.writeString(statFile.toPath(), contents);
    return statFile;
  }

  private static Map<String, Double> values(MetricSnapshots snapshots) {
    Map<String, Double> values = new HashMap<>();
    for (MetricSnapshot snapshot : snapshots) {
      assertEquals(1, snapshot.getDataPoints().size());
      GaugeSnapshot.GaugeDataPointSnapshot point =
          (GaugeSnapshot.GaugeDataPointSnapshot) snapshot.getDataPoints().getFirst();
      values.put(snapshot.getMetadata().getName(), point.getValue());
    }
    return values;
  }

  private static Map<String, Double> expected(
      double minor, double childMinor, double major, double childMajor) {
    return Map.of(
        "nrt_stat_minor_faults", minor,
        "nrt_stat_child_minor_faults", childMinor,
        "nrt_stat_major_faults", major,
        "nrt_stat_child_major_faults", childMajor);
  }

  @Test
  public void testValidStatLine() throws IOException {
    ProcStatCollector collector =
        new ProcStatCollector(writeStatFile(statLine(1001, 2002, 3003, 4004)));
    assertEquals(expected(1001, 2002, 3003, 4004), values(collector.collect()));
  }

  @Test
  public void testValuesUpdatedOnEachCollection() throws IOException {
    File statFile = writeStatFile(statLine(1, 2, 3, 4));
    ProcStatCollector collector = new ProcStatCollector(statFile);
    assertEquals(expected(1, 2, 3, 4), values(collector.collect()));

    Files.writeString(statFile.toPath(), statLine(10, 20, 30, 40));
    assertEquals(expected(10, 20, 30, 40), values(collector.collect()));
  }

  @Test
  public void testShortLineDoesNotStopCollection() throws IOException {
    File statFile = writeStatFile("12345 (java) S 1 12345\n");
    ProcStatCollector collector = new ProcStatCollector(statFile);
    collector.collect();

    Files.writeString(statFile.toPath(), statLine(5, 6, 7, 8));
    assertEquals(expected(5, 6, 7, 8), values(collector.collect()));
  }

  @Test
  public void testUnparsableField() throws IOException {
    String line = statLine(1, 2, 3, 4).replace(" 1 2 3 4 ", " 1 2 not_a_number 4 ");
    ProcStatCollector collector = new ProcStatCollector(writeStatFile(line));
    assertEquals(0, collector.collect().size());
  }

  @Test
  public void testMissingFile() {
    ProcStatCollector collector = new ProcStatCollector(new File(folder.getRoot(), "missing"));
    assertEquals(0, collector.collect().size());
  }

  @Test
  public void testReadFailure() throws IOException {
    File statFile = writeStatFile(statLine(1, 2, 3, 4));
    ProcStatCollector collector = new ProcStatCollector(statFile);
    Files.delete(statFile.toPath());
    assertEquals(0, collector.collect().size());
  }

  @Test
  public void testShortReadAfterValidReadReportsNothing() throws IOException {
    File statFile = writeStatFile(statLine(1, 2, 3, 4));
    ProcStatCollector collector = new ProcStatCollector(statFile);
    assertEquals(expected(1, 2, 3, 4), values(collector.collect()));

    Files.writeString(statFile.toPath(), "12345 (java) S 1 12345\n");
    assertEquals(0, collector.collect().size());
  }

  @Test
  public void testEmptyReadAfterValidReadReportsNothing() throws IOException {
    File statFile = writeStatFile(statLine(1, 2, 3, 4));
    ProcStatCollector collector = new ProcStatCollector(statFile);
    assertEquals(expected(1, 2, 3, 4), values(collector.collect()));

    Files.writeString(statFile.toPath(), "");
    assertEquals(0, collector.collect().size());
  }

  @Test
  public void testInstancesDoNotShareValues() throws IOException {
    ProcStatCollector first =
        new ProcStatCollector(writeStatFile(statLine(1001, 2002, 3003, 4004)));
    assertEquals(expected(1001, 2002, 3003, 4004), values(first.collect()));

    File otherFile = new File(folder.getRoot(), "other_stat");
    Files.writeString(otherFile.toPath(), "12345 (java) S 1 12345\n");
    ProcStatCollector second = new ProcStatCollector(otherFile);
    assertEquals(0, second.collect().size());
  }
}
