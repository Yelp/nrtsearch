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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import com.yelp.nrtsearch.server.utils.PageCacheUtils.FileRange;
import com.yelp.nrtsearch.server.utils.PageCacheUtils.PageCacheFile;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.util.Constants;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class PageCacheUtilsTest {
  private static final int NUM_PAGES = 64;

  @Rule public TemporaryFolder folder = new TemporaryFolder();

  private Path writeFile(long size) throws IOException {
    byte[] data = new byte[(int) size];
    new Random(0).nextBytes(data);
    Path path = folder.newFile().toPath();
    Files.write(path, data);
    return path;
  }

  @Test
  public void testSupported() {
    assertEquals(Constants.LINUX && Constants.JRE_IS_64BIT, PageCacheUtils.isSupported());
  }

  @Test
  public void testInvalidRange() {
    assertThrows(IllegalArgumentException.class, () -> new FileRange(-1, 10));
    assertThrows(IllegalArgumentException.class, () -> new FileRange(0, -1));
  }

  @Test
  public void testNotSupported() throws IOException {
    assumeFalse(PageCacheUtils.isSupported());
    Path path = writeFile(1024);
    assertThrows(
        IOException.class,
        () -> PageCacheUtils.dropFromPageCache(path, List.of(new FileRange(0, 1024))));
    assertThrows(
        IOException.class, () -> PageCacheUtils.residentPages(path, new FileRange(0, 1024)));
    assertThrows(IOException.class, PageCacheUtils::getPageSize);
    assertThrows(IOException.class, () -> PageCacheUtils.open(path));
  }

  @Test
  public void testDropFile() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    long size = NUM_PAGES * pageSize;
    Path path = writeFile(size);
    FileRange fullRange = new FileRange(0, size);
    PageCacheTestUtils.assumeResident(path, fullRange);
    assertEquals(NUM_PAGES, PageCacheUtils.residentPages(path, fullRange));

    PageCacheUtils.dropFromPageCache(path, List.of(fullRange));
    assertEquals(0, PageCacheUtils.residentPages(path, fullRange));
  }

  @Test
  public void testDropRanges() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    long size = NUM_PAGES * pageSize;
    Path path = writeFile(size);
    FileRange fullRange = new FileRange(0, size);
    PageCacheTestUtils.assumeResident(path, fullRange);

    // ranges are not page aligned, only cached blocks fully inside a range are dropped. A block is
    // a page, or a larger folio on kernels with large folios.
    FileRange range1 = new FileRange(pageSize + 100, 10 * pageSize);
    FileRange range2 = new FileRange(20 * pageSize, 5 * pageSize);
    PageCacheUtils.dropFromPageCache(path, List.of(range1, range2));

    PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, range1);
    PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, range2);
    // nothing outside the ranges is dropped, including the partial pages at the edges of range1
    PageCacheTestUtils.assertResidentOutside(path, List.of(range1, range2));
    assertEquals(1, PageCacheUtils.residentPages(path, new FileRange(pageSize, 100)));
    assertEquals(1, PageCacheUtils.residentPages(path, new FileRange(11 * pageSize + 100, 1)));
  }

  @Test
  public void testDropLargeRange() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    // larger than two of the largest page cache blocks, so the middle of the range must be dropped
    long numPages = 3L * PageCacheTestUtils.MAX_BLOCK_PAGES;
    long size = numPages * pageSize;
    Path path = writeFile(size);
    FileRange fullRange = new FileRange(0, size);
    PageCacheTestUtils.assumeResident(path, fullRange);

    FileRange range = new FileRange(pageSize + 100, size - 2 * pageSize);
    PageCacheUtils.dropFromPageCache(path, List.of(range));

    PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, range);
    PageCacheTestUtils.assertResidentOutside(path, List.of(range));
    assertTrue(
        PageCacheUtils.residentPages(path, range) <= 2L * PageCacheTestUtils.MAX_BLOCK_PAGES);
  }

  @Test
  public void testResidentPages_unaligned() throws IOException {
    assumeTrue(PageCacheUtils.isSupported());
    long pageSize = PageCacheUtils.getPageSize();
    Path path = writeFile(NUM_PAGES * pageSize);
    PageCacheTestUtils.assumeResident(path, new FileRange(0, NUM_PAGES * pageSize));
    // spans parts of 3 pages
    assertEquals(3, PageCacheUtils.residentPages(path, new FileRange(pageSize - 1, pageSize + 2)));
    assertEquals(0, PageCacheUtils.residentPages(path, new FileRange(10, 0)));
  }

  @Test
  public void testDropEmptyRange() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    long size = NUM_PAGES * pageSize;
    Path path = writeFile(size);
    FileRange fullRange = new FileRange(0, size);
    PageCacheTestUtils.assumeResident(path, fullRange);

    // a zero length would mean to the end of the file for the native calls
    PageCacheUtils.dropFromPageCache(path, List.of(new FileRange(pageSize, 0)));
    assertEquals(NUM_PAGES, PageCacheUtils.residentPages(path, fullRange));
  }

  @Test
  public void testDropMissingFile() {
    assumeTrue(PageCacheUtils.isSupported());
    Path path = folder.getRoot().toPath().resolve("missing");
    IOException e =
        assertThrows(
            IOException.class,
            () -> PageCacheUtils.dropFromPageCache(path, List.of(new FileRange(0, 10))));
    assertTrue(e.getMessage(), e.getMessage().startsWith("open failed for " + path));
  }

  @Test
  public void testFileHandle_dropRanges() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    long size = NUM_PAGES * pageSize;
    Path path = writeFile(size);
    PageCacheTestUtils.assumeResident(path, new FileRange(0, size));

    FileRange range1 = new FileRange(pageSize + 100, 10 * pageSize);
    FileRange range2 = new FileRange(20 * pageSize, 5 * pageSize);
    try (PageCacheFile file = PageCacheUtils.open(path)) {
      assertEquals(path, file.getPath());
      // the handle can be used for more than one call
      file.drop(List.of(range1));
      file.drop(List.of(range2));
    }
    PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, range1);
    PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, range2);
    PageCacheTestUtils.assertResidentOutside(path, List.of(range1, range2));
  }

  @Test
  public void testFileHandle_dropWhileWriting() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    // larger than two of the largest page cache blocks, so the middle of each half must be dropped
    long half = 3L * PageCacheTestUtils.MAX_BLOCK_PAGES * pageSize;
    byte[] data = new byte[(int) half];
    new Random(0).nextBytes(data);
    Path path = folder.getRoot().toPath().resolve("writing");
    FileRange firstHalf = new FileRange(0, half);
    FileRange secondHalf = new FileRange(half, half);

    try (FileChannel channel =
            FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        PageCacheFile file = PageCacheUtils.open(path)) {
      writeFully(channel, data);
      // start write back of the dirty first half, and keep writing the file
      file.startWriteback(firstHalf);
      writeFully(channel, data);
      PageCacheTestUtils.assumeResident(path, new FileRange(0, 2 * half));

      // the first half is dropped while the file is still open for writing
      file.drop(List.of(firstHalf));
      PageCacheTestUtils.assertDroppedExceptEdgeBlocks(path, firstHalf);
      assertEquals(
          PageCacheTestUtils.pagesInRange(secondHalf),
          PageCacheUtils.residentPages(path, secondHalf));

      // dropped data is written to disk, writing can continue after a drop
      writeFully(channel, data);
    }
    byte[] written = Files.readAllBytes(path);
    assertEquals(3 * half, written.length);
    for (int i = 0; i < 3; ++i) {
      assertArrayEquals(
          data, Arrays.copyOfRange(written, (int) (i * half), (int) ((i + 1) * half)));
    }
  }

  private static void writeFully(FileChannel channel, byte[] data) throws IOException {
    ByteBuffer buffer = ByteBuffer.wrap(data);
    while (buffer.hasRemaining()) {
      channel.write(buffer);
    }
  }

  @Test
  public void testFileHandle_startWriteback() throws IOException, InterruptedException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    // each half is aligned to the largest page cache block, so no block spans both halves
    long halfPages = PageCacheTestUtils.MAX_BLOCK_PAGES;
    long size = 2 * halfPages * pageSize;
    byte[] data = new byte[(int) size];
    new Random(0).nextBytes(data);
    Path path = folder.getRoot().toPath().resolve("writeback");
    FileRange firstHalf = new FileRange(0, size / 2);
    FileRange secondHalf = new FileRange(size / 2, size / 2);

    try (FileChannel channel =
            FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        PageCacheFile file = PageCacheUtils.open(path)) {
      PageCacheTestUtils.assumeCacheStatSupported(path);
      writeFully(channel, data);
      // the kernel writes back dirty pages on its own after about 30 seconds
      PageCacheTestUtils.CacheStat before = PageCacheTestUtils.cacheStat(path, firstHalf);
      assumeTrue("pages already written back: " + before, before.dirtyPages() > 0);

      file.startWriteback(firstHalf);
      // write back runs in the background, wait for the range to be clean
      long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
      PageCacheTestUtils.CacheStat stat = PageCacheTestUtils.cacheStat(path, firstHalf);
      while ((stat.dirtyPages() > 0 || stat.writebackPages() > 0) && System.nanoTime() < deadline) {
        Thread.sleep(10);
        stat = PageCacheTestUtils.cacheStat(path, firstHalf);
      }
      assertEquals("first half: " + stat, 0, stat.dirtyPages());
      assertEquals("first half: " + stat, 0, stat.writebackPages());
      // write back does not drop pages, but clean pages may be reclaimed under memory pressure
      assertTrue("first half: " + stat, stat.cachedPages() <= halfPages);
      // data outside the range is not written back, unless the kernel flusher ran meanwhile
      PageCacheTestUtils.CacheStat other = PageCacheTestUtils.cacheStat(path, secondHalf);
      assertTrue("second half: " + other, other.dirtyPages() > 0);
    }
  }

  @Test
  public void testFileHandle_emptyRange() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    long size = NUM_PAGES * pageSize;
    byte[] data = new byte[(int) size];
    new Random(0).nextBytes(data);
    Path path = folder.getRoot().toPath().resolve("empty_range");
    FileRange fullRange = new FileRange(0, size);

    try (FileChannel channel =
            FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        PageCacheFile file = PageCacheUtils.open(path)) {
      PageCacheTestUtils.assumeCacheStatSupported(path);
      writeFully(channel, data);
      PageCacheTestUtils.CacheStat before = PageCacheTestUtils.cacheStat(path, fullRange);
      assumeTrue("pages already written back: " + before, before.dirtyPages() == NUM_PAGES);

      // a zero length would mean to the end of the file for the native calls
      file.startWriteback(new FileRange(pageSize, 0));
      file.drop(List.of(new FileRange(pageSize, 0)));

      // nothing was written back or dropped. Write back started by the calls would still be
      // running, or would have cleaned pages.
      PageCacheTestUtils.CacheStat after = PageCacheTestUtils.cacheStat(path, fullRange);
      assertEquals("after: " + after, 0, after.writebackPages());
      assertTrue("after: " + after, after.dirtyPages() > NUM_PAGES / 2);
      assertEquals(NUM_PAGES, PageCacheUtils.residentPages(path, fullRange));
    }
  }

  @Test
  public void testFileHandle_closed() throws IOException {
    assumeTrue(PageCacheUtils.isSupported());
    Path path = writeFile(1024);
    PageCacheFile file = PageCacheUtils.open(path);
    file.close();
    // closing again has no effect
    file.close();
    IOException e =
        assertThrows(IOException.class, () -> file.startWriteback(new FileRange(0, 1024)));
    assertEquals("Page cache file is closed: " + path, e.getMessage());
    e = assertThrows(IOException.class, () -> file.drop(List.of(new FileRange(0, 1024))));
    assertEquals("Page cache file is closed: " + path, e.getMessage());
  }

  @Test
  public void testOpenMissingFile() {
    assumeTrue(PageCacheUtils.isSupported());
    Path path = folder.getRoot().toPath().resolve("missing");
    IOException e = assertThrows(IOException.class, () -> PageCacheUtils.open(path));
    assertTrue(e.getMessage(), e.getMessage().startsWith("open failed for " + path));
  }
}
