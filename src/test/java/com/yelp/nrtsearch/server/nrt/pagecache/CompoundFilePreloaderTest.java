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
package com.yelp.nrtsearch.server.nrt.pagecache;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import com.yelp.nrtsearch.server.config.IndexPreloadConfig;
import com.yelp.nrtsearch.server.config.PageCachePolicyConfig;
import com.yelp.nrtsearch.server.config.PageCachePolicyConfig.Action;
import com.yelp.nrtsearch.server.config.PageCachePolicyConfig.IndexPageCachePolicy;
import com.yelp.nrtsearch.server.config.PageCachePolicyConfig.Rule;
import com.yelp.nrtsearch.server.index.DirectoryFactory;
import com.yelp.nrtsearch.server.nrt.pagecache.CompoundFilePreloader.PreloadResult;
import com.yelp.nrtsearch.server.utils.PageCacheTestUtils;
import com.yelp.nrtsearch.server.utils.PageCacheUtils;
import com.yelp.nrtsearch.server.utils.PageCacheUtils.FileRange;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NIOFSDirectory;
import org.apache.lucene.store.NRTCachingDirectory;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class CompoundFilePreloaderTest {
  private static final String INDEX = "test_index";
  private static final Rule EVICT_QUANTIZED_VEC =
      new Rule(List.of("*QuantizedVectorsFormat_*.vec"), Action.EVICT);
  private static final Rule PRELOAD_ALL = new Rule(List.of("*"), Action.PRELOAD);

  @org.junit.Rule public TemporaryFolder folder = new TemporaryFolder();

  private static IndexPageCachePolicy policy(Rule... rules) {
    return new PageCachePolicyConfig(List.of(rules), Map.of()).getGlobalPolicy();
  }

  private static String findFile(Directory directory, String suffix) throws IOException {
    return Arrays.stream(directory.listAll())
        .filter(f -> f.endsWith(suffix))
        .findFirst()
        .orElseThrow();
  }

  private static long totalLength(List<FileRange> ranges) {
    return ranges.stream().mapToLong(FileRange::length).sum();
  }

  private static boolean overlaps(FileRange a, FileRange b) {
    return a.offset() < b.offset() + b.length() && b.offset() < a.offset() + a.length();
  }

  @Test
  public void testCreate() throws IOException {
    try (Directory directory = new MMapDirectory(folder.getRoot().toPath())) {
      assertSame(
          CompoundFilePreloader.NOOP,
          CompoundFilePreloader.create(
              INDEX, folder.getRoot().toPath(), directory, policy(EVICT_QUANTIZED_VEC)));
      assertTrue(
          CompoundFilePreloader.create(
                  INDEX, folder.getRoot().toPath(), directory, policy(PRELOAD_ALL))
              != CompoundFilePreloader.NOOP);
    }
  }

  @Test
  public void testCreate_legacyPolicy() throws IOException {
    // the deprecated preload config preloads compound files as whole files, through MMapDirectory
    IndexPageCachePolicy legacyPolicy = new IndexPreloadConfig(true, Set.of("*")).getPolicy();
    try (Directory directory = new MMapDirectory(folder.getRoot().toPath())) {
      assertSame(
          CompoundFilePreloader.NOOP,
          CompoundFilePreloader.create(INDEX, folder.getRoot().toPath(), directory, legacyPolicy));
    }
  }

  @Test
  public void testCreate_directoryType() throws IOException {
    Path path = folder.getRoot().toPath();
    IndexPageCachePolicy policy = policy(PRELOAD_ALL);
    // preloading only applies to memory mapped files
    try (Directory directory = new NIOFSDirectory(path)) {
      assertSame(
          CompoundFilePreloader.NOOP, CompoundFilePreloader.create(INDEX, path, directory, policy));
    }
    try (Directory directory = new NRTCachingDirectory(new NIOFSDirectory(path), 1, 1)) {
      assertSame(
          CompoundFilePreloader.NOOP, CompoundFilePreloader.create(INDEX, path, directory, policy));
    }
    try (Directory directory = new NRTCachingDirectory(new MMapDirectory(path), 1, 1)) {
      assertTrue(
          CompoundFilePreloader.create(INDEX, path, directory, policy)
              != CompoundFilePreloader.NOOP);
    }
  }

  @Test
  public void testNoopPreload() {
    assertEquals(
        PreloadResult.EMPTY,
        CompoundFilePreloader.NOOP.preload(List.of("_0.cfs"), PageCacheTrigger.STARTUP));
  }

  @Test
  public void testMergeAdjacent() {
    int gap = CompoundFilePreloader.MAX_ALIGNMENT_GAP;
    assertEquals(List.of(), CompoundFilePreloader.mergeAdjacent(List.of()));
    // adjacent ranges, and alignment padding, are merged
    assertEquals(
        List.of(new FileRange(0, 300)),
        CompoundFilePreloader.mergeAdjacent(
            List.of(new FileRange(0, 100), new FileRange(100, 100), new FileRange(263, 37))));
    // larger gaps may be another sub-file, and are not merged
    assertEquals(
        List.of(new FileRange(0, 100), new FileRange(100 + gap, 100)),
        CompoundFilePreloader.mergeAdjacent(
            List.of(new FileRange(0, 100), new FileRange(100 + gap, 100))));
    // contained ranges, and empty ranges
    assertEquals(
        List.of(new FileRange(10, 100)),
        CompoundFilePreloader.mergeAdjacent(
            List.of(new FileRange(10, 100), new FileRange(20, 10), new FileRange(500, 0))));
  }

  @Test
  public void testPreloadRanges_preloadAll() throws IOException {
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.write(indexPath, true);
    try (Directory directory = new MMapDirectory(indexPath)) {
      String cfsName = findFile(directory, ".cfs");
      CompoundFilePreloader preloader =
          new CompoundFilePreloader(INDEX, indexPath, directory, policy(PRELOAD_ALL));
      List<FileRange> ranges = preloader.getPreloadRanges(cfsName);
      // all sub-files are within one read buffer of each other
      assertEquals(1, ranges.size());
      Map<String, FileRange> subFiles = CompoundFileRanges.read(directory, cfsName);
      long first = subFiles.values().stream().mapToLong(FileRange::offset).min().orElseThrow();
      long last =
          subFiles.values().stream().mapToLong(r -> r.offset() + r.length()).max().orElseThrow();
      assertEquals(new FileRange(first, last - first), ranges.getFirst());
    }
  }

  @Test
  public void testPreloadRanges_disjointFromEvict() throws IOException {
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.write(indexPath, true);
    try (Directory directory = new MMapDirectory(indexPath)) {
      String cfsName = findFile(directory, ".cfs");
      IndexPageCachePolicy policy = policy(EVICT_QUANTIZED_VEC, PRELOAD_ALL);
      FileRange evictRange =
          CompoundFileRanges.read(directory, cfsName).get(PageCacheTestIndex.QUANTIZED_VEC);

      // without merging gaps, preload ranges must not overlap the evict range
      List<FileRange> preloadSubFiles = new ArrayList<>();
      for (Map.Entry<String, FileRange> entry :
          CompoundFileRanges.read(directory, cfsName).entrySet()) {
        if (policy.fileAction(entry.getKey()) == Action.PRELOAD) {
          preloadSubFiles.add(entry.getValue());
        }
      }
      assertFalse(preloadSubFiles.isEmpty());
      assertFalse(preloadSubFiles.contains(evictRange));

      // merged ranges only span alignment padding, never the evicted sub-file
      CompoundFilePreloader preloader =
          new CompoundFilePreloader(INDEX, indexPath, directory, policy);
      List<FileRange> ranges = preloader.getPreloadRanges(cfsName);
      assertTrue(totalLength(preloadSubFiles) <= totalLength(ranges));
      assertTrue(
          totalLength(ranges)
              < totalLength(preloadSubFiles)
                  + (long) CompoundFilePreloader.MAX_ALIGNMENT_GAP * preloadSubFiles.size());
      for (FileRange range : ranges) {
        assertFalse(overlaps(range, evictRange));
      }
    }
  }

  @Test
  public void testPreloadRanges_missingEntries() throws IOException {
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.write(indexPath, true);
    try (Directory directory = new MMapDirectory(indexPath)) {
      directory.deleteFile(findFile(directory, ".cfe"));
      CompoundFilePreloader preloader =
          new CompoundFilePreloader(INDEX, indexPath, directory, policy(PRELOAD_ALL));
      assertEquals(List.of(), preloader.getPreloadRanges(findFile(directory, ".cfs")));
    }
  }

  @Test
  public void testPreload_ignoresNonCompoundFiles() throws IOException {
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.write(indexPath, false);
    try (Directory directory = new MMapDirectory(indexPath)) {
      CompoundFilePreloader preloader =
          new CompoundFilePreloader(INDEX, indexPath, directory, policy(PRELOAD_ALL));
      PreloadResult result =
          preloader.preload(List.of(directory.listAll()), PageCacheTrigger.STARTUP);
      assertEquals(0, result.files());
      assertEquals(List.of(), result.readFileNames());
      assertEquals(0, result.failures());
    }
  }

  @Test
  public void testPreload_residency() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.write(indexPath, true);
    try (Directory directory = new MMapDirectory(indexPath)) {
      String cfsName = findFile(directory, ".cfs");
      Path cfsPath = indexPath.resolve(cfsName);
      Map<String, FileRange> subFiles = CompoundFileRanges.read(directory, cfsName);
      FileRange vecRange = subFiles.get(PageCacheTestIndex.QUANTIZED_VEC);
      FileRange veqRange = subFiles.get(PageCacheTestIndex.QUANTIZED_VEQ);
      long fileLength = directory.fileLength(cfsName);
      PageCacheUtils.dropFromPageCache(cfsPath, List.of(new FileRange(0, fileLength)));
      assertEquals(0, PageCacheUtils.residentPages(cfsPath, veqRange));

      IndexPageCachePolicy policy = policy(EVICT_QUANTIZED_VEC, PRELOAD_ALL);
      CompoundFilePreloader preloader =
          CompoundFilePreloader.create(INDEX, indexPath, directory, policy);
      PreloadResult result =
          preloader.preload(List.of(directory.listAll()), PageCacheTrigger.STARTUP);
      assertEquals(1, result.files());
      assertEquals(List.of(cfsName), result.readFileNames());
      assertEquals(0, result.failures());

      // preloaded sub-files are resident
      assertEquals(
          PageCacheTestUtils.pagesInRange(veqRange),
          PageCacheUtils.residentPages(cfsPath, veqRange));
      // the evicted sub-file is not part of the preload ranges, and is not read ahead while
      // reading its neighbors, so only blocks shared with them are resident
      for (FileRange range : preloader.getPreloadRanges(cfsName)) {
        assertFalse(overlaps(range, vecRange));
      }
      PageCacheTestUtils.assertDroppedExceptEdgeBlocks(cfsPath, vecRange);
    }
  }

  /**
   * Evict, preload and evict again, and check that the hot sub-file is resident, and the cold
   * sub-file is dropped except blocks at its edges.
   *
   * @param dropFirst if the compound file is dropped from the page cache before applying the
   *     policy, as when a restore has pushed hot data out of the cache. Otherwise all data is
   *     cached, as after a copy.
   */
  private void verifyApplyWithPreload(boolean dropFirst) throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    Path indexPath = folder.newFolder().toPath();
    PageCacheTestIndex.writeLarge(indexPath, true);
    try (Directory directory = new MMapDirectory(indexPath)) {
      String cfsName = findFile(directory, ".cfs");
      Path cfsPath = indexPath.resolve(cfsName);
      Map<String, FileRange> subFiles = CompoundFileRanges.read(directory, cfsName);
      FileRange vecRange = subFiles.get(PageCacheTestIndex.QUANTIZED_VEC);
      FileRange veqRange = subFiles.get(PageCacheTestIndex.QUANTIZED_VEQ);
      FileRange fullRange = new FileRange(0, directory.fileLength(cfsName));
      if (dropFirst) {
        PageCacheUtils.dropFromPageCache(cfsPath, List.of(fullRange));
      } else {
        PageCacheTestUtils.assumeResident(cfsPath, fullRange);
      }

      IndexPageCachePolicy policy = policy(EVICT_QUANTIZED_VEC, PRELOAD_ALL);
      List<String> files = List.of(directory.listAll());
      PageCachePolicyApplier.create(
              INDEX, indexPath, directory, policy, DirectoryFactory.MMapReadAdvice.BY_CONTEXT)
          .applyWithPreload(
              CompoundFilePreloader.create(INDEX, indexPath, directory, policy),
              files,
              PageCacheTrigger.NRT_POINT);

      assertEquals(
          PageCacheTestUtils.pagesInRange(veqRange),
          PageCacheUtils.residentPages(cfsPath, veqRange));
      // the evicted sub-file is not preloaded, except cached blocks shared with neighboring
      // sub-files at its edges
      PageCacheTestUtils.assertDroppedExceptEdgeBlocks(cfsPath, vecRange);
    }
  }

  @Test
  public void testApplyWithPreload_cached() throws IOException {
    verifyApplyWithPreload(false);
  }

  @Test
  public void testApplyWithPreload_hotDataNotCached() throws IOException {
    verifyApplyWithPreload(true);
  }
}
