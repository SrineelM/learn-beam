// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// beam-playground:
//   name: map-elements
//   description: Map elements example.
//   multifile: false
//   context_line: 41
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to transform every element in a PCollection using MapElements with a lambda expression.
 * Beginners learn concise one-to-one mapping and why Java requires TypeDescriptors for lambda output types.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptions configures the execution environment and runner; Pipeline holds the graph of data and transforms.
 * 2. Create:
 *    A root PTransform that builds a bounded PCollection from an in-memory Java list of elements.
 * 3. PCollection:
 *    An immutable, potentially distributed collection of elements passed between transforms.
 * 4. MapElements:
 *    A core transform for simple one-to-one element-wise conversions without writing a full DoFn.
 * 5. TypeDescriptors:
 *    Explicit runtime type hints needed because Java erases generic lambda return types during compilation.
 * 6. ParDo and DoFn:
 *    ParDo runs a user-defined DoFn in parallel on each element (used here in LogOutput to log results).
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Builds and runs the Beam pipeline: reads integers into memory, multiplies each by 5, and logs the output.
     */
    public static void main(String[] args) {
        // Parse command-line arguments into PipelineOptions and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection<Integer> from in-memory values: [10, 20, 30, 40, 50]
        PCollection<Integer> input =
                pipeline.apply(Create.of(10, 20, 30, 40, 50));

        // Apply the 1-to-1 transformation; produces a new immutable PCollection: [50, 100, 150, 200, 250]
        PCollection<Integer> output = applyTransform(input);

        // Attach a logging sink; nothing executes until pipeline.run() is called below
        output.apply("Log", ParDo.of(new LogOutput<Integer>()));

        // Execute the pipeline graph (lazy evaluation ends here)
        pipeline.run();
    }

    /*
     * Multiplies each integer in the input PCollection by 5 using MapElements.
     * Input:  PCollection<Integer> (e.g., 10, 20, 30)
     * Output: PCollection<Integer> (e.g., 50, 100, 150)
     */
    // MapElements is a concise 1-to-1 transform for simple element-wise conversions
    static PCollection<Integer> applyTransform(PCollection<Integer> input) {
        return input.apply(
                // TypeDescriptors.integers() is required because Java erases generic lambda return types at runtime
                MapElements.into(TypeDescriptors.integers())
                        .via(number -> number * 5)
        );
    }

    /*
     * Helper DoFn that logs each element it receives via SLF4J without modifying the data.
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