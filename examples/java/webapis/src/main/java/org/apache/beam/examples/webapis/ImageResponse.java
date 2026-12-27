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

import com.google.auto.value.AutoValue;
import com.google.protobuf.ByteString;
import java.io.Serializable;
import org.apache.beam.sdk.schemas.AutoValueSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;

// [START webapis_java_image_response]

/*
 * Purpose:
 * Defines an immutable data model representing an HTTP image response (MIME type and raw bytes).
 * Beginners learn how to use @AutoValue with @DefaultSchema so Beam can infer schemas automatically.
 *
 * Apache Beam concepts used in this file:
 * 1. @DefaultSchema(AutoValueSchema.class):
 *    Tells Beam to automatically derive a Beam Schema and row conversion coder from an
 *    @AutoValue class without writing manual boilerplate.
 * 2. Serializable:
 *    Ensures the data class can be safely moved across worker JVMs in a distributed pipeline.
 */
/** An HTTP response of an image request. */
// Immutable @AutoValue response class carrying raw image bytes and MIME type;
// @DefaultSchema enables Beam schema support.
@DefaultSchema(AutoValueSchema.class)
@AutoValue
abstract class ImageResponse implements Serializable {

  static Builder builder() {
    return new AutoValue_ImageResponse.Builder();
  }

  /** The MIME type of the response payload. */
  abstract String getMimeType();

  /** The payload of the response containing the image data. */
  abstract ByteString getData();

  /*
   * Builder for creating immutable ImageResponse instances field by field.
   * Output: an ImageResponse containing the configured MIME type and ByteString payload.
   */
  @AutoValue.Builder
  abstract static class Builder {
    abstract Builder setMimeType(String value);

    abstract Builder setData(ByteString value);

    abstract ImageResponse build();
  }
}

// [END webapis_java_image_response]
