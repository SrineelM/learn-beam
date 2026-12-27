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

import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/*
 * Purpose:
 * Defines custom PipelineOptions for the Gemini AI web API example, adding a required `--location`
 * flag on top of standard GCP options. Beginners learn how to declare validated CLI options in Beam.
 *
 * concepts used in this file:
 * 1. PipelineOptions (`GcpOptions`):
 *    Interface-based configuration parsed from CLI args; extending `GcpOptions` inherits flags like `--project`.
 * 2. `@Description` and `@Validation.Required`:
 *    Documents options in `--help` output and fails early if a required flag is omitted.
 */
/**
 * Options for use with the {@link GeminiAIClient} to make API calls to Google Cloud Vertex AI using
 * {@link com.google.cloud.vertexai.generativeai.GenerativeModel}.
 */
// Extends GcpOptions to inherit standard GCP flags (e.g. --project) for Vertex AI pipelines.
public interface GeminiAIOptions extends GcpOptions {
  // Adds a required --location flag parsed from command-line arguments by PipelineOptionsFactory.
  @Description("Location of model")
  @Validation.Required
  String getLocation();

  void setLocation(String value);
}
