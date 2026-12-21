/*
 * Copyright 2025 Yelp Inc.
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
package com.yelp.nrtsearch.test_utils;

import java.io.IOException;
import java.net.BindException;
import java.net.ServerSocket;

/**
 * Utility class for finding available ports for tests.
 *
 * <p>Prefer binding a server to port 0 and reading the bound port back from it. A port returned by
 * {@link #findAvailablePort()} is free only when it is returned: another process or test can bind
 * it before the server does. When a config must contain the port before startup, start the server
 * with {@link #retryOnBindFailure(StartAction)} and call {@link #findAvailablePort()} inside the
 * action, so a port taken in between is replaced by a fresh one.
 */
public class PortUtils {
  /** Attempts made by {@link #retryOnBindFailure(StartAction)}. */
  public static final int MAX_BIND_ATTEMPTS = 5;

  /** A startup step that binds ports chosen with {@link #findAvailablePort()}. */
  @FunctionalInterface
  public interface StartAction<T> {
    /**
     * Choose ports, then start. If this throws, it must release anything it started, so that the
     * next attempt starts from a clean state.
     */
    T start() throws IOException;
  }

  /**
   * Runs {@code action}, and runs it again (up to {@link #MAX_BIND_ATTEMPTS} times) when it fails
   * because a port was already in use. Other failures are thrown at once.
   *
   * @param action startup step, which must choose its ports each time it runs
   * @return the action's result
   * @throws IOException the last bind failure, or the first other failure
   */
  public static <T> T retryOnBindFailure(StartAction<T> action) throws IOException {
    IOException lastBindFailure = null;
    for (int attempt = 0; attempt < MAX_BIND_ATTEMPTS; attempt++) {
      try {
        return action.start();
      } catch (IOException e) {
        if (!isBindFailure(e)) {
          throw e;
        }
        lastBindFailure = e;
      }
    }
    throw lastBindFailure;
  }

  /**
   * Whether {@code e} or one of its causes reports a port already in use. grpc wraps the bind error
   * as {@code IOException("Failed to bind to address ...")}; the cause is a {@link BindException}
   * with NIO, but a native Netty exception with epoll on Linux.
   */
  static boolean isBindFailure(Throwable e) {
    for (Throwable t = e; t != null; t = t.getCause()) {
      if (t instanceof BindException) {
        return true;
      }
      String message = t.getMessage();
      if (message != null
          && (message.startsWith("Failed to bind to address")
              || message.contains("Address already in use"))) {
        return true;
      }
    }
    return false;
  }

  /**
   * Finds a port that is available now. Another process can bind it before the caller does; see the
   * class comment.
   *
   * @return an available port number
   * @throws RuntimeException if no port is available
   */
  public static int findAvailablePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      socket.setReuseAddress(true);
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new RuntimeException("Failed to find available port", e);
    }
  }
}
