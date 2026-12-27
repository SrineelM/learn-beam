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
package org.apache.beam.examples.cookbook;

import static org.apache.beam.sdk.testing.FileChecksumMatcher.fileContentsHaveChecksum;
import static org.hamcrest.MatcherAssert.assertThat;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.regex.Pattern;
import org.apache.beam.sdk.io.FileSystems;
import org.apache.beam.sdk.io.fs.ResolveOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestPipelineOptions;
import org.apache.beam.sdk.util.NumberedShardedFile;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** An end-to-end test for {@link org.apache.beam.examples.cookbook.JoinExamples}. */
/*
 * Purpose: Runs an end-to-end integration test for JoinExamples and verifies its sharded output checksum.
 * Beginners learn how to configure runner-agnostic output directories and assert full pipeline output integrity.
 *
 * concepts used in this file:
 * 1. TestPipelineOptions & PipelineOptionsFactory:
 *    Merges integration test options with JoinExamples.Options and registers them for CLI flag parsing.
 * 2. FileSystems & ResolveOptions:
 *    Builds a unique UTC-timestamped output path under tempRoot compatible with local and cloud filesystems.
 * 3. NumberedShardedFile & FileChecksumMatcher:
 *    Matches output shards using DEFAULT_SHARD_TEMPLATE and verifies combined contents via SHA-1 checksum.
 */
@RunWith(JUnit4.class)
public class JoinExamplesIT {
  private static final String EXPECTED_OUTPUT_CHECKSUM = "22394366a77255b6941ec747794df4f51f73c07d";
  private static final Pattern DEFAULT_SHARD_TEMPLATE =
      Pattern.compile("(?x) \\S* (?<shardnum> \\d+) -of- (?<numshards> \\d+)");

  /** Options for the JoinExamples Integration Test. */
  public interface JoinExamplesOptions extends TestPipelineOptions, JoinExamples.Options {}

  /* Registers TestPipelineOptions once before running tests so integration test flags are recognized. */
  @BeforeClass
  public static void setUp() {
    // Register TestPipelineOptions so integration test flags can be parsed.
    PipelineOptionsFactory.register(TestPipelineOptions.class);
  }

  /*
   * Executes JoinExamples end-to-end writing to a unique directory under tempRoot, then verifies
   * the sharded output files match EXPECTED_OUTPUT_CHECKSUM.
   */
  @Test
  public void testE2EJoinExamples() throws Exception {
    // Build test options pointing to a unique timestamped output directory under tempRoot.
    JoinExamplesIT.JoinExamplesOptions options =
        TestPipeline.testingPipelineOptions().as(JoinExamplesIT.JoinExamplesOptions.class);
    options.setOutput(
        FileSystems.matchNewResource(options.getTempRoot(), true)
            .resolve(
                String.format(
                    "JoinExamples-%tF-%<tH-%<tM-%<tS-%<tL", LocalDateTime.now(ZoneId.of("UTC"))),
                ResolveOptions.StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("output", ResolveOptions.StandardResolveOptions.RESOLVE_DIRECTORY)
            .resolve("results", ResolveOptions.StandardResolveOptions.RESOLVE_FILE)
            .toString());
    // Run the full pipeline and compare sharded output contents against the expected checksum.
    JoinExamples.runJoinExamples(options);

    assertThat(
        new NumberedShardedFile(options.getOutput() + "*-of-*", DEFAULT_SHARD_TEMPLATE),
        fileContentsHaveChecksum(EXPECTED_OUTPUT_CHECKSUM));
  }
}
