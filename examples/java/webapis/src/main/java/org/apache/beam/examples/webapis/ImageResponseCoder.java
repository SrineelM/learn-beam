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

import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;

// [START webapis_java_image_response_coder]

/*
 * Purpose:
 * Implements a custom Apache Beam Coder to serialize and deserialize ImageResponse objects.
 * Beginners learn how to combine ByteArrayCoder and StringUtf8Coder for binary + text payloads.
 *
 * Apache Beam concepts used in this file:
 * 1. CustomCoder:
 *    A base class for defining deterministic encode/decode logic for custom Java types
 *    sent between pipeline workers.
 * 2. ByteArrayCoder and StringUtf8Coder:
 *    Built-in Beam Coders that serialize raw byte arrays and UTF-8 strings respectively.
 */
/** A {@link CustomCoder} of an {@link ImageResponse}. */
// CustomCoder serializing ImageResponse's byte payload and MIME type across workers.
class ImageResponseCoder extends CustomCoder<ImageResponse> {
  public static ImageResponseCoder of() {
    return new ImageResponseCoder();
  }

  // Delegate primitive field serialization to Beam's built-in coders.
  private static final Coder<byte[]> BYTE_ARRAY_CODER = ByteArrayCoder.of();
  private static final Coder<String> STRING_CODER = StringUtf8Coder.of();

  /*
   * Serializes an ImageResponse's raw image bytes followed by its MIME type string.
   * Input: ImageResponse. Output: length-prefixed byte array and UTF-8 string in outStream.
   */
  // Encode fields in a fixed order so decode() can reconstruct the exact object.
  @Override
  public void encode(ImageResponse value, OutputStream outStream)
      throws CoderException, IOException {
    BYTE_ARRAY_CODER.encode(value.getData().toByteArray(), outStream);
    STRING_CODER.encode(value.getMimeType(), outStream);
  }

  /*
   * Deserializes bytes from inStream back into an immutable ImageResponse instance.
   * Input: bytes written by encode(). Output: reconstructed ImageResponse with ByteString data.
   */
  // Decode in the same order and wrap the raw bytes back into an immutable Protobuf ByteString.
  @Override
  public ImageResponse decode(InputStream inStream) throws CoderException, IOException {
    byte[] data = BYTE_ARRAY_CODER.decode(inStream);
    String mimeType = STRING_CODER.decode(inStream);
    return ImageResponse.builder().setData(ByteString.copyFrom(data)).setMimeType(mimeType).build();
  }
}

// [END webapis_java_image_response_coder]
