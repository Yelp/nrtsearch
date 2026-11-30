/*
 * Copyright 2024 Yelp Inc.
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
package com.yelp.nrtsearch.server.nrt;

import static org.apache.lucene.replicator.nrt.Node.bytesToString;

import com.yelp.nrtsearch.server.grpc.FileMetadata;
import com.yelp.nrtsearch.server.grpc.FilesMetadata;
import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.NoSuchFileException;
import java.util.HashMap;
import java.util.Map;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.replicator.nrt.FileMetaData;
import org.apache.lucene.replicator.nrt.Node;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.store.ReadOnceHint;

public class NrtUtils {
  /**
   * Context to read the header and footer of a local file. This is read once, so MMapDirectory maps
   * it in a confined arena that is closed with the input, and the preload predicate does not load
   * the whole file (see {@link com.yelp.nrtsearch.server.config.IndexPreloadConfig}). It is also
   * random access, so the OS does not read ahead from the header. With {@link IOContext#READONCE}
   * the read advice is sequential, which reads ahead into data that may have been dropped from the
   * page cache by an EVICT rule.
   */
  static final IOContext READ_HEADER_FOOTER_CONTEXT =
      IOContext.DEFAULT.withHints(ReadOnceHint.INSTANCE, DataAccessHint.RANDOM);

  /**
   * Modified version of {@link Node} implementation that opens files with a read once, random
   * access io context.
   *
   * @param fileName the name of the file to read
   * @param cache a map to cache file metadata
   * @param node the nrt node reading the metadata
   * @return the metadata of the file, or null if the file is corrupt or does not exist
   * @throws IOException if an I/O error occurs
   */
  public static FileMetaData readOnceLocalFileMetaData(
      String fileName, Map<String, FileMetaData> cache, Node node) throws IOException {

    FileMetaData result;
    if (cache != null) {
      // We may already have this file cached from the last NRT point:
      result = cache.get(fileName);
    } else {
      result = null;
    }

    if (result == null) {
      // Pull from the filesystem
      long checksum;
      long length;
      byte[] header;
      byte[] footer;
      try (IndexInput in = node.getDirectory().openInput(fileName, READ_HEADER_FOOTER_CONTEXT)) {
        try {
          length = in.length();
          header = CodecUtil.readIndexHeader(in);
          footer = CodecUtil.readFooter(in);
          checksum = CodecUtil.retrieveChecksum(in);
        } catch (@SuppressWarnings("unused") EOFException | CorruptIndexException cie) {
          // File exists but is busted: we must copy it.  This happens when node had crashed,
          // corrupting an un-fsync'd file.  On init we try
          // to delete such unreferenced files, but virus checker can block that, leaving this bad
          // file.
          if (node.isVerboseFiles()) {
            node.message("file " + fileName + ": will copy [existing file is corrupt]");
          }
          return null;
        }
        if (node.isVerboseFiles()) {
          node.message("file " + fileName + " has length=" + bytesToString(length));
        }
      } catch (@SuppressWarnings("unused") FileNotFoundException | NoSuchFileException e) {
        if (node.isVerboseFiles()) {
          node.message("file " + fileName + ": will copy [file does not exist]");
        }
        return null;
      }

      // NOTE: checksum is redundant w/ footer, but we break it out separately because when the bits
      // cross the wire we need direct access to
      // checksum when copying to catch bit flips:
      result = new FileMetaData(header, footer, length, checksum);
    }

    return result;
  }

  /**
   * Reads {@link FilesMetadata} and converts it to a map of file names to {@link FileMetaData}.
   *
   * @param filesMetadata the FilesMetadata to read
   * @return a map of file names to FileMetaData
   * @throws IOException if an I/O error occurs
   */
  public static Map<String, FileMetaData> readFilesMetaData(FilesMetadata filesMetadata)
      throws IOException {
    int fileCount = filesMetadata.getNumFiles();
    assert fileCount == filesMetadata.getFileMetadataCount();

    Map<String, FileMetaData> files = new HashMap<>();
    for (FileMetadata fileMetadata : filesMetadata.getFileMetadataList()) {
      String fileName = fileMetadata.getFileName();
      long length = fileMetadata.getLen();
      long checksum = fileMetadata.getChecksum();
      byte[] header = new byte[fileMetadata.getHeaderLength()];
      fileMetadata.getHeader().copyTo(ByteBuffer.wrap(header));
      byte[] footer = new byte[fileMetadata.getFooterLength()];
      fileMetadata.getFooter().copyTo(ByteBuffer.wrap(footer));
      files.put(fileName, new FileMetaData(header, footer, length, checksum));
    }
    return files;
  }
}
