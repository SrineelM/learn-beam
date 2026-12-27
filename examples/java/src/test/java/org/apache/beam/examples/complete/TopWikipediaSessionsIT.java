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

import static org.apache.beam.sdk.testing.FileChecksumMatcher.fileContentsHaveChecksum;
import static org.hamcrest.MatcherAssert.assertThat;

import java.time.LocalDateTime;
import java.time.ZoneId;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResolveOptions.StandardResolveOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestPipelineOptions;
import org.apache.beam.sdk.util.NumberedShardedFile;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** End-to-end tests of TopWikipediaSessions. */
/*
 * Purpose: End-to-end integration test for TopWikipediaSessions over sample Wikipedia edits in GCS.
 * Beginners learn how to configure TestPipelineOptions, build temp paths, and verify sharded checksums.
 *
 * Apache Beam concepts used in this file:
 * 1. TestPipelineOptions:
 *    Combines integration-test runner flags with TopWikipediaSessions.Options.
 * 2. FileSystems Resource Resolution:
 *    Creates a unique timestamped output directory under options.getTempRoot().
 * 3. FileChecksumMatcher & NumberedShardedFile:
 *    Validates the combined contents of all output shards match the expected checksum.
 */
@RunWith(JUnit4.class)
public class TopWikipediaSessionsIT {

  private static final String DEFAULT_INPUT_10_FILES =
      "gs://apache-beam-samples/wikipedia_edits/wiki_data-000000000000.json";
  private static final String DEFAULT_OUTPUT_CHECKSUM = "13347784d49129bade295c371e30f9eb5325318a";

  /** PipelineOptions for the TopWikipediaSessions integration test. */
  public interface TopWikipediaSessionsITOptions
      extends TestPipelineOptions, TopWikipediaSessions.Options {}

  /*
   * Registers TestPipelineOptions before running the integration test.
   */
  @BeforeClass
  public static void setUp() {
    // Register TestPipelineOptions so integration test flags can be parsed.
    PipelineOptionsFactory.register(TestPipelineOptions.class);
  }

  /*
   * Executes TopWikipediaSessions against the sample GCS file and verifies the output checksum.
   */
  @Test
  public void testE2ETopWikiPages() throws Exception {
    // Build integration test options pointing to the sample Wikipedia edits file in GCS.
    TopWikipediaSessionsITOptions options =
        TestPipeline.testingPipelineOptions().as(TopWikipediaSessionsITOptions.class);

    options.setWikiInput(DEFAULT_INPUT_10_FILES);
    options.setOutput(
        FileSystems.matchNewResource(options.getTempRoot(), true)
            .resolve(
                String.format(
                    "topwikisessions-it-%tF-%<tH-%<tM-%<tS-%<tL",
                    LocalDateTime.now(ZoneId.of("UTC"))),
                StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("output", StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("results", StandardResolveOptions.RESOLVE_FILE)
            .toString());

    // Execute the full pipeline and compare the sharded output checksum against the expected hash.
    TopWikipediaSessions.run(options);

    assertThat(
        new NumberedShardedFile(options.getOutput() + "*-of-*"),
        fileContentsHaveChecksum(DEFAULT_OUTPUT_CHECKSUM));
  }
}
