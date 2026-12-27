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

import com.google.common.io.Files;
import java.io.File;
import java.nio.charset.StandardCharsets;
import org.apache.beam.examples.DebuggingWordCount.WordCountOptions;
import org.apache.beam.sdk.testing.TestPipeline;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests for {@link DebuggingWordCount}. */
/*
 * Purpose: Runs a self-contained smoke test for DebuggingWordCount using temporary local input and output files.
 * Beginners learn how to configure TestPipeline.testingPipelineOptions() with JUnit's TemporaryFolder to run a full pipeline locally.
 *
 * concepts used in this file:
 * 1. TestPipeline.testingPipelineOptions:
 *    Creates default test PipelineOptions cast to DebuggingWordCount.WordCountOptions.
 * 2. Pipeline Execution:
 *    Calls DebuggingWordCount.runDebuggingWordCount(options) to run the full pipeline graph end-to-end on local files.
 */
@RunWith(JUnit4.class)
public class DebuggingWordCountTest {
  // JUnit rule that creates and automatically cleans up temporary files for each test.
  @Rule public TemporaryFolder tmpFolder = new TemporaryFolder();

  // Normalizes Windows drive-letter paths (e.g., C:\foo -> /foo) for Beam file handling.
  private String getFilePath(String filePath) {
    if (filePath.contains(":")) {
      return filePath.replace("\\", "/").split(":", -1)[1];
    }
    return filePath;
  }

  /*
   * Writes a short sample phrase containing "Flourish" to a temp file, configures WordCountOptions,
   * and executes runDebuggingWordCount to verify the pipeline runs without error.
   */
  @Test
  public void testDebuggingWordCount() throws Exception {
    // Create temporary input and output files for a self-contained smoke test.
    File inputFile = tmpFolder.newFile();
    File outputFile = tmpFolder.newFile();
    Files.asCharSink(inputFile, StandardCharsets.UTF_8)
        .write("stomach secret Flourish message Flourish here Flourish");
    // Build default test PipelineOptions and cast them to the pipeline's custom options interface.
    WordCountOptions options = TestPipeline.testingPipelineOptions().as(WordCountOptions.class);
    options.setInputFile(getFilePath(inputFile.getAbsolutePath()));
    options.setOutput(getFilePath(outputFile.getAbsolutePath()));
    // Run the full pipeline end-to-end; verifies it completes without error on local files.
    DebuggingWordCount.runDebuggingWordCount(options);
  }
}
