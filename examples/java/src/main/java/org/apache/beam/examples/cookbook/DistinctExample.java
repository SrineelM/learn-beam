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

// beam-playground:
//   name: DistinctExample
//   description: An example uses as input text of King Lear,
//     by William Shakespeare as plain text files and removes
//     duplicate lines across all the files.
//   multifile: false
//   pipeline_options: --output output.txt
//   context_line: 102
//   categories:
//     - Filtering
//     - Options
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - distinct
//     - strings

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.gcp.util.gcsfs.GcsPath;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.DefaultValueFactory;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Distinct;

/**
 * This example uses as input text of King Lear, by William Shakespeare as plaintext files, and will
 * remove any duplicate lines from this file. (The output does not preserve any input order).
 *
 * <p>Concepts: the Distinct transform, and how to wire transforms together. Demonstrates {@link
 * org.apache.beam.sdk.io.TextIO.Read}/ {@link Distinct}/{@link
 * org.apache.beam.sdk.io.TextIO.Write}.
 *
 * <p>To execute this pipeline locally, specify a local output file or output prefix on GCS:
 * --output=[YOUR_LOCAL_FILE | gs://YOUR_OUTPUT_PREFIX]
 *
 * <p>To change the runner, specify:
 *
 * <pre>{@code
 * --runner=YOUR_SELECTED_RUNNER
 * }</pre>
 *
 * See examples/java/README.md for instructions about how to configure different runners.
 *
 * <p>The input defaults to {@code gs://apache-beam-samples/shakespeare/kinglear.txt} and can be
 * overridden with {@code --input}.
 */
/*
 * Purpose: Reads plain-text lines (King Lear by default), removes all duplicate lines across the
 * input, and writes unique lines to an output file. Beginners learn how Distinct deduplicates a
 * PCollection and how DefaultValueFactory computes dynamic defaults in PipelineOptions.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions & DefaultValueFactory:
 *    Parses --input and --output CLI flags; OutputFactory derives a default output path from
 *    --tempLocation when --output is omitted.
 * 2. TextIO (read / write):
 *    Reads text files line by line into a PCollection<String> and writes sharded text output.
 * 3. Distinct.create():
 *    Core transform that removes duplicate elements globally (output order is not preserved).
 * 4. Lazy Execution:
 *    Transforms build a pipeline graph; execution starts only on p.run().waitUntilFinish().
 */
public class DistinctExample {

  /**
   * Options supported by {@link DistinctExample}.
   *
   * <p>Inherits standard configuration options.
   */
  public interface Options extends PipelineOptions {
    @Description("Path to the directory or GCS prefix containing files to read from")
    @Default.String("gs://apache-beam-samples/shakespeare/kinglear.txt")
    String getInput();

    void setInput(String value);

    @Description("Path of the file to write to")
    @Default.InstanceFactory(OutputFactory.class)
    String getOutput();

    void setOutput(String value);

    /** Returns gs://${TEMP_LOCATION}/"deduped.txt". */
    // DefaultValueFactory computes a default option value at runtime from other PipelineOptions.
    class OutputFactory implements DefaultValueFactory<String> {
      @Override
      public String create(PipelineOptions options) {
        if (options.getTempLocation() != null) {
          return GcsPath.fromUri(options.getTempLocation()).resolve("deduped.txt").toString();
        } else {
          throw new IllegalArgumentException("Must specify --output or --tempLocation");
        }
      }
    }
  }

  /* Entry point: parses CLI flags into Options and invokes runDistinctExample. */
  public static void main(String[] args) throws Exception {

    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    runDistinctExample(options);
  }

  /* Builds and runs the Read -> Distinct -> Write pipeline. */
  static void runDistinctExample(Options options) {
    Pipeline p = Pipeline.create(options);

    // TextIO.read() produces one element per line; Distinct.create() deduplicates globally
    // (shuffling equal lines together across workers).
    p.apply("ReadLines", TextIO.read().from(options.getInput()))
        .apply(Distinct.create())
        // TextIO.write() writes sharded output files using the given path/prefix.
        .apply("DedupedShakespeare", TextIO.write().to(options.getOutput()));

    // Execute the pipeline graph and wait until all output shards are written.
    p.run().waitUntilFinish();
  }
}
