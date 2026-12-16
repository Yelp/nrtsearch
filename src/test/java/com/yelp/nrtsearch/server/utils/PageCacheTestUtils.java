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

import static java.lang.foreign.ValueLayout.ADDRESS;
import static java.lang.foreign.ValueLayout.JAVA_INT;
import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

import com.yelp.nrtsearch.server.utils.PageCacheUtils.FileRange;
import java.io.IOException;
import java.lang.foreign.Arena;
import java.lang.foreign.FunctionDescriptor;
import java.lang.foreign.Linker;
import java.lang.foreign.MemoryLayout;
import java.lang.foreign.MemorySegment;
import java.lang.foreign.StructLayout;
import java.lang.foreign.SymbolLookup;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.VarHandle;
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

  /**
   * File systems where pages cannot be dropped from the page cache as expected. tmpfs and ramfs
   * keep file data in memory. On overlayfs, sync_file_range does not write back the underlying
   * file, so dirty pages are not dropped.
   */
  private static final Set<String> DROP_UNSUPPORTED_FILE_SYSTEMS =
      Set.of("tmpfs", "ramfs", "overlay");

  /**
   * Skip the test if page cache operations are not supported, or if the given directory is on a
   * file system where pages cannot be dropped as expected. For example, tmpfs ignores {@code
   * POSIX_FADV_DONTNEED}.
   */
  public static void assumeDropSupported(Path directory) throws IOException {
    assumeTrue("page cache operations not supported", PageCacheUtils.isSupported());
    assumeTrue(
        "file system does not support dropping pages: " + directory, isDropSupported(directory));
  }

  /**
   * Get if page cache operations are supported, and the given directory is not on a file system
   * where pages cannot be dropped as expected. This checks the file system type, and does not use
   * {@link PageCacheUtils#dropFromPageCache}, so a test that depends on it fails, rather than
   * skips, if dropping pages is broken.
   */
  public static boolean isDropSupported(Path directory) throws IOException {
    if (!PageCacheUtils.isSupported()) {
      return false;
    }
    String type = Files.getFileStore(directory).type();
    return !DROP_UNSUPPORTED_FILE_SYSTEMS.contains(type.toLowerCase(Locale.ROOT));
  }

  /**
   * Page cache state of a file range, from the cachestat system call.
   *
   * @param cachedPages pages in the page cache
   * @param dirtyPages dirty pages
   * @param writebackPages pages under write back
   */
  public record CacheStat(long cachedPages, long dirtyPages, long writebackPages) {}

  /**
   * Get the page cache state of a file range, using the cachestat system call added in Linux 6.5.
   *
   * @param path file path
   * @param range file range, a zero length means to the end of the file
   * @return page cache state, or null if cachestat is not available
   * @throws IOException on error
   */
  public static CacheStat cacheStat(Path path, FileRange range) throws IOException {
    if (!PageCacheUtils.isSupported()) {
      return null;
    }
    try {
      return CacheStatCall.INSTANCE.cacheStat(path, range);
    } catch (IOException | RuntimeException | Error e) {
      throw e;
    } catch (Throwable t) {
      throw new IOException(t);
    }
  }

  /** Skip the test if the cachestat system call is not available. */
  public static void assumeCacheStatSupported(Path path) throws IOException {
    assumeTrue("cachestat is not available", cacheStat(path, new FileRange(0, 0)) != null);
  }

  private static final class CacheStatCall {
    // Same value on x86_64 and aarch64
    private static final long SYS_CACHESTAT = 451;
    // Same values on x86_64 and aarch64. A seccomp filter that does not know the call may return
    // EPERM instead of ENOSYS.
    private static final Set<Integer> UNSUPPORTED_ERRNOS = Set.of(1, 38, 95);
    private static final int O_RDONLY = 0;
    private static final int O_CLOEXEC = 0x80000;
    private static final StructLayout CALL_STATE_LAYOUT = Linker.Option.captureStateLayout();
    private static final VarHandle ERRNO_HANDLE =
        CALL_STATE_LAYOUT.varHandle(MemoryLayout.PathElement.groupElement("errno"));
    static final CacheStatCall INSTANCE = new CacheStatCall();

    private final MethodHandle open;
    private final MethodHandle close;
    private final MethodHandle syscall;

    private CacheStatCall() {
      Linker linker = Linker.nativeLinker();
      SymbolLookup lookup = linker.defaultLookup();
      Linker.Option captureErrno = Linker.Option.captureCallState("errno");
      open =
          linker.downcallHandle(
              lookup.find("open").orElseThrow(),
              FunctionDescriptor.of(JAVA_INT, ADDRESS, JAVA_INT, JAVA_INT),
              captureErrno,
              Linker.Option.firstVariadicArg(2));
      close =
          linker.downcallHandle(
              lookup.find("close").orElseThrow(), FunctionDescriptor.of(JAVA_INT, JAVA_INT));
      // long syscall(long number, unsigned int fd, struct cachestat_range *range,
      //              struct cachestat *cstat, unsigned int flags)
      // syscall reads each argument as a long
      syscall =
          linker.downcallHandle(
              lookup.find("syscall").orElseThrow(),
              FunctionDescriptor.of(JAVA_LONG, JAVA_LONG, JAVA_LONG, ADDRESS, ADDRESS, JAVA_LONG),
              captureErrno,
              Linker.Option.firstVariadicArg(1));
    }

    CacheStat cacheStat(Path path, FileRange range) throws Throwable {
      try (Arena arena = Arena.ofConfined()) {
        MemorySegment callState = arena.allocate(CALL_STATE_LAYOUT);
        int fd =
            (int)
                open.invokeExact(
                    callState, arena.allocateFrom(path.toString()), O_RDONLY | O_CLOEXEC, 0);
        if (fd < 0) {
          throw new IOException("open failed for " + path + ", errno: " + errno(callState));
        }
        try {
          // struct cachestat_range { __u64 off; __u64 len; }
          MemorySegment cacheStatRange = arena.allocate(JAVA_LONG, 2);
          cacheStatRange.setAtIndex(JAVA_LONG, 0, range.offset());
          cacheStatRange.setAtIndex(JAVA_LONG, 1, range.length());
          // struct cachestat { __u64 nr_cache, nr_dirty, nr_writeback, nr_evicted,
          //                    nr_recently_evicted; }
          MemorySegment stat = arena.allocate(JAVA_LONG, 5);
          long ret =
              (long)
                  syscall.invokeExact(
                      callState, SYS_CACHESTAT, (long) fd, cacheStatRange, stat, 0L);
          if (ret != 0) {
            int errno = errno(callState);
            if (UNSUPPORTED_ERRNOS.contains(errno)) {
              return null;
            }
            throw new IOException("cachestat failed for " + path + ", errno: " + errno);
          }
          return new CacheStat(
              stat.getAtIndex(JAVA_LONG, 0),
              stat.getAtIndex(JAVA_LONG, 1),
              stat.getAtIndex(JAVA_LONG, 2));
        } finally {
          int unused = (int) close.invokeExact(fd);
        }
      }
    }

    private static int errno(MemorySegment callState) {
      return (int) ERRNO_HANDLE.get(callState, 0L);
    }
  }
}
