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
package org.apache.beam.examples.complete.cdap.utils;

import com.google.gson.Gson;
import io.cdap.cdap.api.data.format.StructuredRecord;

/**
 * Class for converting {@link io.cdap.cdap.api.data.format.StructuredRecord} to human-readable
 * format.
 */
/*
 * Purpose:
 *   Provides a utility method that converts a CDAP StructuredRecord into a JSON String.
 *   Beginners learn how to adapt third-party record types into plain strings for Beam sinks.
 *
 * concepts used in this file:
 * 1. StructuredRecord:
 *    CDAP's generic record representation emitted by CDAP source plugins inside CdapIO.
 * 2. Serialization for TextIO:
 *    Converting structured objects into JSON strings lets downstream TextIO.write() save them.
 */
public class StructuredRecordUtils {

  // Reuse a single thread-safe Gson instance to avoid repeated initialization overhead in workers.
  private static final Gson GSON = new Gson();

  /* Converts a nullable StructuredRecord to a JSON String, returning "{}" when the input is null. */
  /** Converts {@link StructuredRecord} to String json format. */
  public static String structuredRecordToString(StructuredRecord structuredRecord) {
    // Guard against null records so the pipeline emits an empty JSON object instead of throwing NPE.
    if (structuredRecord == null) {
      return "{}";
    }
    // Serialize the CDAP StructuredRecord into a JSON string suitable for TextIO output.
    return GSON.toJson(structuredRecord);
  }
}
