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
package org.apache.beam.examples.complete;

import org.apache.beam.examples.complete.AutoComplete.Options;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestPipelineOptions;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Run integration tests for a basic AutoComplete pipeline. */
/*
 * Purpose: Runs an end-to-end integration test for the AutoComplete pipeline on sample data.
 * Beginners learn how Beam IT tests configure TestPipelineOptions and verify output via checksum.
 *
 * Apache Beam concepts used in this file:
 * 1. TestPipelineOptions:
 *    Provides runner and integration-test CLI options parsed via PipelineOptionsFactory.
 * 2. Custom Options Inheritance:
 *    Combines TestPipelineOptions with AutoComplete.Options in a single options interface.
 * 3. Checksum Verification:
 *    Disables external sinks (BigQuery/Datastore) and compares the pipeline output checksum.
 */
@RunWith(JUnit4.class)
public class AutoCompleteIT {

  public static final String DEFAULT_INPUT =
      "gs://apache-beam-samples/shakespeare/kinglear-hashtag.txt";

  public static final Long DEFAULT_INPUT_CHECKSUM = -25447108232L;

  /** Options for the Autocomplete Integration test. */
  public interface AutoCompleteITOptions extends TestPipelineOptions, Options {}

  /*
   * Registers TestPipelineOptions before any test method runs so test flags parse properly.
   */
  @BeforeClass
  public static void setUp() {
    // Register TestPipelineOptions so integration test runner options can be parsed.
    PipelineOptionsFactory.register(TestPipelineOptions.class);
  }

  /*
   * Executes AutoComplete end-to-end against DEFAULT_INPUT and asserts the expected checksum.
   */
  @Test
  public void testE2EAutoComplete() throws Exception {
    // Build test options from CLI/system properties and configure checksum-only verification.
    AutoCompleteITOptions options =
        TestPipeline.testingPipelineOptions().as(AutoCompleteITOptions.class);

    options.setInputFile(DEFAULT_INPUT);
    // Disable external BigQuery/Datastore sinks and verify output via an expected checksum instead.
    options.setOutputToBigQuery(false);
    options.setOutputToDatastore(false);
    options.setOutputToChecksum(true);
    options.setExpectedChecksum(DEFAULT_INPUT_CHECKSUM);

    AutoComplete.runAutocompletePipeline(options);
  }
}
