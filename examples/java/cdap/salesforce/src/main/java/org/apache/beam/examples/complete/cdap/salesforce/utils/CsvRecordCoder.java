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
package org.apache.beam.examples.complete.cdap.salesforce.utils;

import com.google.gson.Gson;
import io.cdap.plugin.salesforce.plugin.sink.batch.CSVRecord;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;

/*
 * Purpose:
 * Provides a custom Beam Coder that serializes and deserializes Salesforce CSVRecord objects as UTF-8 JSON.
 * Beginners learn how to extend CustomCoder<T> when Beam has no built-in coder for a third-party class.
 *
 * Apache Beam concepts used in this file:
 * 1. CustomCoder<T>:
 *    Base class for defining custom byte-level encode/decode logic so Beam can shuffle and transmit PCollection elements.
 * 2. Delegating to Built-in Coders (StringUtf8Coder):
 *    Converting objects to JSON and reusing StringUtf8Coder avoids writing low-level byte framing by hand.
 * 3. Stateless Singleton Pattern:
 *    Exposing a static of() factory method reuses one thread-safe Coder instance across the pipeline.
 */
/** Custom coder for {@link CSVRecord}. */
// Custom Beam Coder serializing Salesforce CSVRecord objects as UTF-8 JSON bytes for shuffling
// and transport between workers.
public class CsvRecordCoder extends CustomCoder<CSVRecord> {

  private static final Gson GSON = new Gson();
  private static final CsvRecordCoder CODER = new CsvRecordCoder();
  private static final StringUtf8Coder STRING_CODER = StringUtf8Coder.of();

  /*
   * Returns the shared stateless CsvRecordCoder instance for use in PCollection.setCoder(...)
   * or composite coders like KvCoder.of(...).
   */
  // Reuse a singleton coder instance because CustomCoder implementations are stateless.
  public static CsvRecordCoder of() {
    return CODER;
  }

  /*
   * Serializes a CSVRecord (e.g., row fields from Salesforce JSON) into UTF-8 JSON bytes
   * written to the provided OutputStream.
   */
  @Override
  public void encode(CSVRecord value, OutputStream outStream) throws IOException {
    // Convert CSVRecord to JSON and delegate byte encoding to Beam's StringUtf8Coder.
    STRING_CODER.encode(GSON.toJson(value), outStream);
  }

  /*
   * Reads UTF-8 JSON bytes from the InputStream and reconstructs the original CSVRecord object.
   */
  @Override
  public CSVRecord decode(InputStream inStream) throws IOException {
    // Read UTF-8 JSON bytes and deserialize back into a CSVRecord.
    return GSON.fromJson(STRING_CODER.decode(inStream), CSVRecord.class);
  }
}
