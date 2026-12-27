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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;

/*
 * Purpose:
 * Implements a custom Apache Beam Coder to serialize and deserialize ImageRequest objects.
 * Beginners learn how to extend CustomCoder by delegating field encoding to built-in coders.
 *
 * Apache Beam concepts used in this file:
 * 1. CustomCoder:
 *    A base class for writing manual serialization logic when Beam needs to shuffle,
 *    checkpoint, or transfer custom Java types between workers.
 * 2. StringUtf8Coder:
 *    A built-in Beam Coder that encodes and decodes Java String values in UTF-8 format.
 */
/** A {@link CustomCoder} of an {@link ImageRequest}. */
// CustomCoder encoding ImageRequest's two String fields in a fixed order.
class ImageRequestCoder extends CustomCoder<ImageRequest> {
  private static final StringUtf8Coder STRING_UTF_8_CODER = StringUtf8Coder.of();

  /*
   * Factory method returning a new ImageRequestCoder instance.
   * Output: an ImageRequestCoder ready to be attached to a PCollection or KvCoder.
   */
  static ImageRequestCoder of() {
    return new ImageRequestCoder();
  }

  /*
   * Serializes an ImageRequest into bytes written to outStream.
   * Input: ImageRequest (imageUrl, mimeType). Output: UTF-8 encoded bytes in outStream.
   */
  // Write fields sequentially; decode() must read them in the exact same order.
  @Override
  public void encode(ImageRequest value, OutputStream outStream)
      throws CoderException, IOException {
    STRING_UTF_8_CODER.encode(value.getImageUrl(), outStream);
    STRING_UTF_8_CODER.encode(value.getMimeType(), outStream);
  }

  /*
   * Deserializes an ImageRequest from bytes read from inStream.
   * Input: UTF-8 encoded bytes in inStream. Output: reconstructed immutable ImageRequest.
   */
  // Read the two strings back in matching order and rebuild the immutable ImageRequest.
  @Override
  public ImageRequest decode(InputStream inStream) throws CoderException, IOException {
    String imageUrl = STRING_UTF_8_CODER.decode(inStream);
    String mimeType = STRING_UTF_8_CODER.decode(inStream);
    return ImageRequest.builder().setImageUrl(imageUrl).setMimeType(mimeType).build();
  }
}
