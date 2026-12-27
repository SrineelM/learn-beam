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

// beam-playground:
//   name: setting-pipeline
//   description: Setting pipeline example.
//   multifile: false
//   pipeline_options: --output output.txt
//   context_line: 33
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose: Demonstrates how to define, default, validate, and read custom PipelineOptions
 * from command-line arguments to configure a Beam pipeline that reads and logs text lines.
 *
 * Apache Beam concepts used in this example:
 * 1. Custom PipelineOptions interface:
 *    Extends PipelineOptions with getter/setter pairs to declare typed CLI flags.
 * 2. @Default.String & @Validation.Required:
 *    Provide default flag values and enforce required arguments at startup via withValidation().
 * 3. TextIO.read() & Filter.by():
 *    Reads a file line-by-line into a bounded PCollection and drops empty lines.
 * 4. ParDo & DoFn:
 *    Logs every remaining line in parallel across the PCollection.
 * 5. Lazy execution:
 *    pipeline.run().waitUntilFinish() executes the built DAG and blocks until completion.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Custom command-line options interface parsed by PipelineOptionsFactory.
     * Defines an optional --inputFile with a default GCS path and a required --output flag.
     */
    // Define custom command-line options by extending PipelineOptions with getter/setter pairs.
    public interface MyOptions extends PipelineOptions {
        // Default value if [--inputFile] equal null
        @Description("Path of the file to read from")
        @Default.String("gs://apache-beam-samples/shakespeare/kinglear.txt")
        String getInputFile();

        void setInputFile(String value);


        // Set this required option to specify where to write the output.
        // @Validation.Required causes fromArgs().withValidation() to fail fast if --output is missing.
        @Description("Path of the file to write to")
        @Validation.Required
        String getOutput();

        void setOutput(String value);
    }

    /*
     * Parses and validates CLI arguments into MyOptions, then runs the line-reading pipeline.
     */
    public static void main(String[] args) {
        // Parse and validate CLI flags against the MyOptions interface.
        MyOptions options = PipelineOptionsFactory.fromArgs(args).withValidation().as(MyOptions.class);

        readLines(options);
    }

    /*
     * Builds and executes a pipeline that reads non-empty lines from options.getInputFile()
     * and logs each line. Input: validated MyOptions. Output: logs to SLF4J.
     */
    static void readLines(MyOptions options) {
        // Instantiate the Pipeline with the custom options.
        Pipeline pipeline = Pipeline.create(options);
        // TextIO.read() reads one element per line; Filter.by() drops empty lines into a new PCollection.
        PCollection<String> output = pipeline.apply("ReadLines", TextIO.read().from(options.getInputFile()))
                .apply(Filter.by((String line) -> !line.isEmpty()));

        // Apply a ParDo transform to log each remaining line.
        output.apply("Log", ParDo.of(new LogOutput<String>()));
        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until completion.
        pipeline.run().waitUntilFinish();
    }

    /*
     * Generic DoFn that logs each element with a configurable prefix.
     * Input: T (e.g., a non-empty line String). Output: none emitted (terminal logging sink).
     */
    static class LogOutput<T> extends DoFn<T, T> {
        private String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }
}
