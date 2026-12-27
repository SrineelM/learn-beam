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
package org.apache.beam.examples;

import static org.apache.beam.sdk.testing.FileChecksumMatcher.fileContentsHaveChecksum;
import static org.hamcrest.MatcherAssert.assertThat;

import java.time.LocalDateTime;
import java.time.ZoneId;
import org.apache.beam.examples.WordCount.WordCountOptions;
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

/** End-to-end tests of WordCount. */
/*
 * Purpose: Executes an end-to-end integration test of the WordCount pipeline against a Shakespeare sample on GCS.
 * Beginners learn how to combine TestPipelineOptions with custom pipeline options, resolve unique output paths, and verify output checksums.
 *
 * concepts used in this file:
 * 1. TestPipelineOptions & PipelineOptionsFactory:
 *    Extends and registers custom WordCountOptions so integration test flags can be parsed from CLI/system properties.
 * 2. FileSystems & StandardResolveOptions:
 *    Builds a unique UTC-timestamped output path under tempRoot compatible with local and cloud filesystems.
 * 3. NumberedShardedFile & FileChecksumMatcher:
 *    Reads all output shards matching "*-of-*" and checks their combined SHA-1 digest against DEFAULT_OUTPUT_CHECKSUM.
 */
@RunWith(JUnit4.class)
public class WordCountIT {
  private static final String DEFAULT_INPUT =
      "gs://apache-beam-samples/shakespeare/winterstale-personae";
  private static final String DEFAULT_OUTPUT_CHECKSUM = "ebf895e7324e8a3edc72e7bcc96fa2ba7f690def";

  /**
   * Options for the WordCount Integration Test.
   *
   * <p>Define expected output file checksum to verify WordCount pipeline result with customized
   * input.
   */
  public interface WordCountITOptions extends TestPipelineOptions, WordCountOptions {}

  /* Registers TestPipelineOptions once per test class so runner options are recognized. */
  @BeforeClass
  public static void setUp() {
    // Register TestPipelineOptions so integration test runner options are recognized.
    PipelineOptionsFactory.register(TestPipelineOptions.class);
  }

  /*
   * Configures WordCountITOptions with DEFAULT_INPUT and a unique output path, executes
   * WordCount.runWordCount(options), and asserts output shards match DEFAULT_OUTPUT_CHECKSUM.
   */
  @Test
  public void testE2EWordCount() throws Exception {
    // Build integration test options from system properties/CLI and cast to WordCountITOptions.
    WordCountITOptions options = TestPipeline.testingPipelineOptions().as(WordCountITOptions.class);

    options.setInputFile(DEFAULT_INPUT);
    // Write results to a unique timestamped directory under the configured tempRoot.
    options.setOutput(
        FileSystems.matchNewResource(options.getTempRoot(), true)
            .resolve(
                String.format(
                    "WordCountIT-%tF-%<tH-%<tM-%<tS-%<tL", LocalDateTime.now(ZoneId.of("UTC"))),
                StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("output", StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("results", StandardResolveOptions.RESOLVE_FILE)
            .toString());
    // Run the full WordCount pipeline on the target runner.
    WordCount.runWordCount(options);
    // Verify the sharded output files' combined contents match the expected SHA-1 checksum.
    assertThat(
        new NumberedShardedFile(options.getOutput() + "*-of-*"),
        fileContentsHaveChecksum(DEFAULT_OUTPUT_CHECKSUM));
  }
}
