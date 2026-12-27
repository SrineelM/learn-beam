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

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.auto.value.AutoValue;
import com.google.cloud.vertexai.VertexAI;
import com.google.cloud.vertexai.api.GenerateContentRequest;
import com.google.cloud.vertexai.api.GenerateContentResponse;
import com.google.cloud.vertexai.generativeai.GenerativeModel;
import java.io.IOException;
import java.util.Optional;
import org.apache.beam.io.requestresponse.Caller;
import org.apache.beam.io.requestresponse.RequestResponseIO;
import org.apache.beam.io.requestresponse.SetupTeardown;
import org.apache.beam.io.requestresponse.UserCodeExecutionException;
import org.apache.beam.sdk.values.KV;
import org.checkerframework.checker.nullness.qual.MonotonicNonNull;

/*
 * Purpose:
 * Implements RequestResponseIO's `Caller` and `SetupTeardown` interfaces to call Vertex AI's
 * Gemini models for each keyed request. Beginners learn how to manage non-serializable API
 * clients per worker bundle and wrap errors for Beam dead-letter handling.
 *
 * Apache Beam concepts used in this example:
 * 1. RequestResponseIO (`Caller` and `SetupTeardown`):
 *    Standard Beam pattern for invoking external APIs with lifecycle hooks (`setup`/`teardown`) and failure routing.
 * 2. UserCodeExecutionException:
 *    Signals invalid inputs or transient I/O errors so `RequestResponseIO` captures them as `ApiIOError` failures.
 * 3. KV<K, V>:
 *    Pairs each request and response with a correlation key so outputs remain matched to inputs.
 * 4. Transient worker-scoped clients:
 *    Non-serializable clients (`VertexAI`, `GenerativeModel`) are marked `transient` and initialized in `setup()`.
 */
// [START webapis_java_gemini_ai_client]

/**
 * Example {@link Caller} and {@link SetupTeardown} implementation for use with {@link
 * RequestResponseIO} to process Gemini AI {@link GenerateContentRequest}s into {@link
 * GenerateContentResponse}s.
 */
// Caller handles per-element API invocation; SetupTeardown manages client lifecycle on each worker.
@AutoValue
abstract class GeminiAIClient
    implements Caller<KV<String, GenerateContentRequest>, KV<String, GenerateContentResponse>>,
        SetupTeardown {

  static Builder builder() {
    return new AutoValue_GeminiAIClient.Builder();
  }

  static final String MODEL_GEMINI_PRO = "gemini-pro";
  static final String MODEL_GEMINI_PRO_VISION = "gemini-pro-vision";

  // Marked transient because API clients aren't Serializable; initialized once per worker in setup().
  private transient @MonotonicNonNull VertexAI vertexAI;
  private transient @MonotonicNonNull GenerativeModel client;

  /*
   * Sends a single keyed `GenerateContentRequest` to the initialized Gemini `GenerativeModel` and
   * returns the keyed `GenerateContentResponse`, throwing `UserCodeExecutionException` on invalid
   * input or I/O failure.
   */
  @Override
  public KV<String, GenerateContentResponse> call(KV<String, GenerateContentRequest> requestKV)
      throws UserCodeExecutionException {

    String key = requestKV.getKey();
    GenerateContentRequest request = requestKV.getValue();

    if (request == null) {
      // RequestResponseIO catches UserCodeExecutionException and routes the element to failures.
      throw new UserCodeExecutionException("request is empty");
    }

    if (request.getContentsList().isEmpty()) {
      throw new UserCodeExecutionException("contentsList is empty");
    }

    try {

      // Forward the request contents to Gemini and preserve the original key in the output KV.
      GenerateContentResponse response =
          checkStateNotNull(client).generateContent(request.getContentsList());

      return KV.of(key, response);

    } catch (IOException e) {
      // Wrap checked I/O errors so RequestResponseIO handles them as API call failures.
      throw new UserCodeExecutionException(e);
    }
  }

  // Called once per worker bundle setup to create expensive Vertex AI client connections.
  @Override
  public void setup() throws UserCodeExecutionException {
    vertexAI = new VertexAI(getProjectId(), getLocation());
    client = new GenerativeModel(getModelName(), vertexAI);
  }

  // Called when the worker finishes to release network resources cleanly.
  @Override
  public void teardown() throws UserCodeExecutionException {
    if (vertexAI != null) {
      vertexAI.close();
    }
  }

  abstract String getModelName();

  abstract String getProjectId();

  abstract String getLocation();

  @AutoValue.Builder
  abstract static class Builder {

    abstract Builder setModelName(String name);

    abstract Optional<String> getModelName();

    abstract Builder setProjectId(String value);

    abstract Builder setLocation(String value);

    abstract GeminiAIClient autoBuild();

    // AutoValue builder helper that defaults the model to gemini-pro when omitted.
    final GeminiAIClient build() {
      if (!getModelName().isPresent()) {
        setModelName(MODEL_GEMINI_PRO);
      }
      return autoBuild();
    }
  }

  // [END webapis_java_gemini_ai_client]
}
