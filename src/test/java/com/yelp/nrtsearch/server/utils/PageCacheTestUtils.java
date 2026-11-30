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
package com.yelp.nrtsearch.server.utils;

import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.yelp.nrtsearch.server.utils.PageCacheUtils.FileRange;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Helpers for tests that check page cache residency. Residency depends on the environment, such as
 * memory pressure on a shared test machine, or a temp directory on a file system that ignores
 * dropping pages. These helpers make the starting state explicit, and skip tests when it cannot be
 * set up, instead of failing.
 */
public final class PageCacheTestUtils {
  private PageCacheTestUtils() {}

  /** Get the number of pages that contain any part of the range. */
  public static long pagesInRange(FileRange range) throws IOException {
    if (range.length() == 0) {
      return 0;
    }
    long pageSize = PageCacheUtils.getPageSize();
    return (range.offset() + range.length() - 1) / pageSize - range.offset() / pageSize + 1;
  }

  /**
   * Largest page cache block (folio) to allow for at each edge of a dropped range. Kernels with
   * large folios cache file data in blocks of multiple pages, up to a PMD sized block, which is 512
   * pages on systems with 4 KB pages.
   */
  public static final int MAX_BLOCK_PAGES = 512;

  /**
   * Assert that a range was dropped from the page cache, allowing for page cache blocks that cross
   * the range edges. Dropping a range only drops cached blocks fully inside it. A block that
   * crosses an edge stays resident, which is a single partial page with 4 KB pages, but can be a
   * larger block on kernels with large folios. So any pages of the range that are still resident
   * must be a run at its start, a run at its end, or both, and each run is at most {@link
   * #MAX_BLOCK_PAGES}. If the range is large enough, some pages must have been dropped.
   *
   * @param path file path
   * @param range dropped range
   */
  public static void assertDroppedExceptEdgeBlocks(Path path, FileRange range) throws IOException {
    if (range.length() == 0) {
      return;
    }
    long pageSize = PageCacheUtils.getPageSize();
    long fileSize = Files.size(path);
    long firstPage = range.offset() / pageSize;
    long lastPage = (range.offset() + range.length() - 1) / pageSize;
    int numPages = (int) (lastPage - firstPage + 1);
    boolean[] resident = new boolean[numPages];
    StringBuilder residency = new StringBuilder();
    for (int i = 0; i < numPages; ++i) {
      long start = (firstPage + i) * pageSize;
      FileRange page = new FileRange(start, Math.min(pageSize, fileSize - start));
      resident[i] = PageCacheUtils.residentPages(path, page) > 0;
      residency.append(resident[i] ? '1' : '0');
    }
    int prefix = 0;
    while (prefix < numPages && resident[prefix]) {
      prefix++;
    }
    int suffix = 0;
    while (suffix < numPages - prefix && resident[numPages - 1 - suffix]) {
      suffix++;
    }
    String message = "range " + range + " of " + path + ", resident pages: " + residency;
    for (int i = prefix; i < numPages - suffix; ++i) {
      assertTrue("resident page inside dropped range, " + message, !resident[i]);
    }
    assertTrue("too many resident pages at range start, " + message, prefix <= MAX_BLOCK_PAGES);
    assertTrue("too many resident pages at range end, " + message, suffix <= MAX_BLOCK_PAGES);
  }

  /**
   * Assert that all pages that are fully outside the given ranges are resident in the page cache,
   * for a file that was fully resident before the ranges were dropped.
   *
   * @param path file path
   * @param droppedRanges dropped ranges
   */
  public static void assertResidentOutside(Path path, List<FileRange> droppedRanges)
      throws IOException {
    long pageSize = PageCacheUtils.getPageSize();
    long fileSize = Files.size(path);
    long numPages = (fileSize + pageSize - 1) / pageSize;
    for (long page = 0; page < numPages; ++page) {
      long start = page * pageSize;
      long end = Math.min(start + pageSize, fileSize);
      boolean touchesRange = false;
      for (FileRange range : droppedRanges) {
        if (range.length() > 0 && start < range.offset() + range.length() && range.offset() < end) {
          touchesRange = true;
          break;
        }
      }
      if (!touchesRange) {
        assertTrue(
            "page " + page + " outside dropped ranges is not resident in " + path,
            PageCacheUtils.residentPages(path, new FileRange(start, end - start)) > 0);
      }
    }
  }

  /** Read a file range, so its pages are resident in the page cache. */
  public static void readRange(Path path, FileRange range) throws IOException {
    ByteBuffer buffer = ByteBuffer.allocate(64 * 1024);
    try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
      long position = range.offset();
      long end = range.offset() + range.length();
      while (position < end) {
        buffer.clear();
        buffer.limit((int) Math.min(buffer.capacity(), end - position));
        int read = channel.read(buffer, position);
        if (read < 0) {
          break;
        }
        position += read;
      }
    }
  }

  /**
   * Read a file range, and skip the test if it is not then fully resident in the page cache, such
   * as when the machine is under memory pressure.
   */
  public static void assumeResident(Path path, FileRange range) throws IOException {
    readRange(path, range);
    assumeTrue(
        "file range not fully resident in page cache: " + path + " " + range,
        PageCacheUtils.residentPages(path, range) == pagesInRange(range));
  }

  /** File systems that keep file data in memory, so pages cannot be dropped from the page cache. */
  private static final Set<String> MEMORY_FILE_SYSTEMS = Set.of("tmpfs", "ramfs");

  /**
   * Skip the test if page cache operations are not supported, or if the given directory is on a
   * file system that keeps file data in memory. For example, tmpfs ignores {@code
   * POSIX_FADV_DONTNEED}.
   */
  public static void assumeDropSupported(Path directory) throws IOException {
    assumeTrue("page cache operations not supported", PageCacheUtils.isSupported());
    assumeTrue("file system keeps file data in memory: " + directory, isDropSupported(directory));
  }

  /**
   * Get if page cache operations are supported, and the given directory is not on a file system
   * that keeps file data in memory. This checks the file system type, and does not use {@link
   * PageCacheUtils#dropFromPageCache}, so a test that depends on it fails, rather than skips, if
   * dropping pages is broken.
   */
  public static boolean isDropSupported(Path directory) throws IOException {
    if (!PageCacheUtils.isSupported()) {
      return false;
    }
    String type = Files.getFileStore(directory).type();
    return !MEMORY_FILE_SYSTEMS.contains(type.toLowerCase(Locale.ROOT));
  }
}
