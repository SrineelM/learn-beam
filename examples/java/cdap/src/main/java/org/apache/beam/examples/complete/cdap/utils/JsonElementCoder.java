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

import com.google.gson.JsonElement;
import com.google.gson.JsonParser;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.checkerframework.checker.nullness.qual.NonNull;

/** Custom {@link org.apache.beam.sdk.coders.Coder} for {@link JsonElement}. */
/*
 * Purpose:
 *   Implements a custom Beam Coder that serializes and deserializes Gson JsonElement values.
 *   Beginners learn how to teach Apache Beam to move non-default Java types across workers.
 *
 * concepts used in this file:
 * 1. CustomCoder:
 *    A base class for writing custom encode/decode logic when built-in Beam coders do not apply.
 * 2. StringUtf8Coder:
 *    A built-in Beam Coder that encodes Java Strings as UTF-8 bytes; reused here by delegation.
 */
// CustomCoder tells Beam how to serialize/deserialize a type across workers during shuffle or checkpoints.
public class JsonElementCoder extends CustomCoder<JsonElement> {
  // Stateless singleton coder instance reused across the pipeline.
  private static final JsonElementCoder CODER = new JsonElementCoder();
  // Delegate actual byte encoding/decoding to Beam's built-in UTF-8 String coder.
  private static final StringUtf8Coder STRING_CODER = StringUtf8Coder.of();

  /* Returns the shared stateless JsonElementCoder instance following Beam's of() convention. */
  // Standard Beam factory method idiom (e.g., MyCoder.of()) for obtaining a coder instance.
  public static JsonElementCoder of() {
    return CODER;
  }

  /* Serializes a JsonElement to outStream as a UTF-8 JSON string (no-op if null). */
  @Override
  public void encode(JsonElement value, @NonNull OutputStream outStream) throws IOException {
    // Write the JSON element as a UTF-8 string; skip if null (wrap in NullableCoder if nulls are expected).
    if (value != null) {
      STRING_CODER.encode(value.toString(), outStream);
    }
  }

  /* Reads a UTF-8 JSON string from inStream and parses it back into a Gson JsonElement. */
  @Override
  public JsonElement decode(@NonNull InputStream inStream) throws IOException {
    // Read the UTF-8 string back and parse it into a Gson JsonElement tree.
    return JsonParser.parseString(STRING_CODER.decode(inStream));
  }
}
