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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

import com.yelp.nrtsearch.server.utils.PageCacheUtils.FileRange;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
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
    assertThrows(
        IOException.class,
        () -> PageCacheUtils.readIntoPageCache(path, List.of(new FileRange(0, 1024)), 1024));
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
  public void testReadIntoPageCache() throws IOException {
    PageCacheTestUtils.assumeDropSupported(folder.getRoot().toPath());
    long pageSize = PageCacheUtils.getPageSize();
    // much larger than the ranges read, so readahead past them would load more pages
    long numPages = 4L * NUM_PAGES;
    long size = numPages * pageSize;
    Path path = writeFile(size);
    FileRange fullRange = new FileRange(0, size);
    PageCacheUtils.dropFromPageCache(path, List.of(fullRange));
    assertEquals(0, PageCacheUtils.residentPages(path, fullRange));

    // unaligned ranges, read with a buffer that is not a multiple of the page size
    FileRange range1 = new FileRange(10 * pageSize + 100, 20 * pageSize);
    FileRange range2 = new FileRange(100 * pageSize, 5 * pageSize);
    List<FileRange> ranges = List.of(range1, new FileRange(50 * pageSize, 0), range2);
    long read = PageCacheUtils.readIntoPageCache(path, ranges, 3 * (int) pageSize + 7);
    assertEquals(range1.length() + range2.length(), read);

    // only pages that contain part of a range are resident, nothing is read ahead
    for (long page = 0; page < numPages; ++page) {
      FileRange pageRange = new FileRange(page * pageSize, pageSize);
      boolean inRange = page >= 10 && page <= 30 || page >= 100 && page < 105;
      assertEquals("page " + page, inRange ? 1 : 0, PageCacheUtils.residentPages(path, pageRange));
    }
  }

  @Test
  public void testReadIntoPageCache_errors() throws IOException {
    assumeTrue(PageCacheUtils.isSupported());
    long pageSize = PageCacheUtils.getPageSize();
    Path path = writeFile(NUM_PAGES * pageSize);
    IOException e =
        assertThrows(
            IOException.class,
            () ->
                PageCacheUtils.readIntoPageCache(
                    path, List.of(new FileRange((NUM_PAGES - 1) * pageSize, 2 * pageSize)), 1024));
    assertTrue(e.getMessage(), e.getMessage().startsWith("Unexpected end of file " + path));
    assertThrows(
        IllegalArgumentException.class,
        () -> PageCacheUtils.readIntoPageCache(path, List.of(new FileRange(0, 10)), 0));
    Path missing = folder.getRoot().toPath().resolve("missing");
    e =
        assertThrows(
            IOException.class,
            () -> PageCacheUtils.readIntoPageCache(missing, List.of(new FileRange(0, 10)), 1024));
    assertTrue(e.getMessage(), e.getMessage().startsWith("open failed for " + missing));
  }
}
