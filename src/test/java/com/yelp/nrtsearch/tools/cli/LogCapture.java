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
package com.yelp.nrtsearch.tools.cli;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;

/**
 * Captures the INFO and higher messages logged by one logger. Many CLI commands only report the
 * server response through the log, so tests use this to check what the command printed.
 */
class LogCapture implements AutoCloseable {
  private final List<String> messages = new CopyOnWriteArrayList<>();
  private final String loggerName;
  private final LoggerContext context;
  private final AbstractAppender appender;

  LogCapture(Class<?> loggerClass) {
    this.loggerName = loggerClass.getName();
    this.context = (LoggerContext) LogManager.getContext(false);
    this.appender =
        new AbstractAppender("capture-" + loggerName, null, null, true, Property.EMPTY_ARRAY) {
          @Override
          public void append(LogEvent event) {
            messages.add(event.getMessage().getFormattedMessage());
          }
        };
    appender.start();
    Configuration config = context.getConfiguration();
    LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.INFO, true);
    loggerConfig.addAppender(appender, Level.INFO, null);
    config.addLogger(loggerName, loggerConfig);
    context.updateLoggers();
  }

  List<String> getMessages() {
    return List.copyOf(messages);
  }

  /** Get the single captured message that starts with the given prefix. */
  String getMessageStartingWith(String prefix) {
    List<String> matching = messages.stream().filter(m -> m.startsWith(prefix)).toList();
    if (matching.size() != 1) {
      throw new AssertionError(
          "Expected one message starting with '" + prefix + "', got: " + messages);
    }
    return matching.getFirst();
  }

  @Override
  public void close() {
    context.getConfiguration().removeLogger(loggerName);
    context.updateLoggers();
    appender.stop();
  }
}
