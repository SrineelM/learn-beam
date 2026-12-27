/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.examples.complete.game.utils;

import java.util.TimeZone;
import org.joda.time.DateTimeZone;
import org.joda.time.format.DateTimeFormat;
import org.joda.time.format.DateTimeFormatter;

/** Shared constants between game series classes. */
/*
 * Purpose:
 * Defines shared constants used across the Apache Beam mobile gaming example pipelines.
 * Beginners learn how streaming pipelines coordinate the Pub/Sub timestamp attribute name and date format.
 *
 * Apache Beam concepts used in this file:
 * 1. Event-Time Attribute Name:
 *    Shared key ("timestamp_ms") passed to PubsubIO.withTimestampAttribute() across Injector and pipelines.
 */
public class GameConstants {

  // Pub/Sub message attribute name used by PubsubIO.withTimestampAttribute() for event-time windowing.
  public static final String TIMESTAMP_ATTRIBUTE = "timestamp_ms";

  // Shared timestamp formatter (America/Los_Angeles) for window bounds and processing-time logging.
  public static final DateTimeFormatter DATE_TIME_FORMATTER =
      DateTimeFormat.forPattern("yyyy-MM-dd HH:mm:ss.SSS")
          .withZone(DateTimeZone.forTimeZone(TimeZone.getTimeZone("America/Los_Angeles")));
}
