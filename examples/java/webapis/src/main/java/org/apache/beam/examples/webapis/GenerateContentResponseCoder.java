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
package org.apache.beam.examples.webapis;

import com.google.cloud.vertexai.api.GenerateContentResponse;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CustomCoder;

/*
 * Purpose:
 * Implements a custom Beam `Coder` for Vertex AI `GenerateContentResponse` protobuf messages.
 * Beginners learn how to serialize protobuf responses efficiently across Beam workers with `CustomCoder`.
 *
 * concepts used in this file:
 * 1. `CustomCoder<T>`:
 *    Base class for defining custom `encode` and `decode` methods for `PCollection` serialization.
 * 2. Protobuf binary wire format:
 *    Uses `writeTo(OutputStream)` and `parseFrom(InputStream)` to avoid Java reflection serialization overhead.
 */
/** A {@link CustomCoder} of a {@link GenerateContentResponse}. */
// CustomCoder for serializing Vertex AI Protobuf responses between Beam workers.
class GenerateContentResponseCoder extends CustomCoder<GenerateContentResponse> {

  static GenerateContentResponseCoder of() {
    return new GenerateContentResponseCoder();
  }

  // Serialize using Protobuf's built-in binary encoder.
  @Override
  public void encode(GenerateContentResponse value, OutputStream outStream)
      throws CoderException, IOException {
    value.writeTo(outStream);
  }

  // Deserialize back into a GenerateContentResponse instance.
  @Override
  public GenerateContentResponse decode(InputStream inStream) throws CoderException, IOException {
    return GenerateContentResponse.parseFrom(inStream);
  }
}
