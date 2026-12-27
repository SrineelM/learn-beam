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

import com.google.common.collect.ImmutableList;
import java.util.List;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/*
 * Purpose:
 * JUnit test that runs GeminiAIExample end-to-end against a list of sample image URLs.
 * Beginners learn how to create and configure custom PipelineOptions programmatically in tests.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptionsFactory:
 *    Creates a typed PipelineOptions proxy (here, GeminiAIOptions) with default values so
 *    tests can set runner or GCP properties like location and project in code.
 */
/** Tests for {@link GeminiAIExample}. */
@RunWith(JUnit4.class)
public class GeminiAIExampleTest {
  // Build default GeminiAIOptions with the required Vertex AI region and a fallback GCP project.
  private static final GeminiAIOptions OPTIONS =
      PipelineOptionsFactory.create().as(GeminiAIOptions.class);

  static {
    OPTIONS.setLocation("us-central1");
    if (OPTIONS.getProject() == null || OPTIONS.getProject().isEmpty()) {
      OPTIONS.setProject("apache-beam-testing");
    }
  }

  /*
   * Invokes GeminiAIExample.whatIsThisImage with six public sample images and configured
   * Vertex AI options. Note: calling this test requires live access to Vertex AI.
   */
  @Test
  public void testWhatIsThisImage() {
    // Runs the end-to-end example against sample public images (calls live Vertex AI).
    List<String> urls =
        ImmutableList.of(
            "https://storage.googleapis.com/generativeai-downloads/images/cake.jpg",
            "https://storage.googleapis.com/generativeai-downloads/images/chocolate.png",
            "https://storage.googleapis.com/generativeai-downloads/images/croissant.jpg",
            "https://storage.googleapis.com/generativeai-downloads/images/dog_form.jpg",
            "https://storage.googleapis.com/generativeai-downloads/images/factory.png",
            "https://storage.googleapis.com/generativeai-downloads/images/scones.jpg");
    GeminiAIExample.whatIsThisImage(urls, OPTIONS);
  }
}
