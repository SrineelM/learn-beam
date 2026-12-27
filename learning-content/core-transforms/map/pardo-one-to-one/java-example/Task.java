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
//   name: pardo-one-to-one
//   description: ParDo one-to-one example.
//   multifile: false
//   context_line: 40
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates a one-to-one ParDo transformation that multiplies each input integer by 10 using a custom DoFn.
 * Beginners learn the structure of a DoFn with @ProcessElement, @Element, and OutputReceiver.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptions holds configuration flags; Pipeline builds and executes the graph of PCollections and PTransforms.
 * 2. Create:
 *    A source PTransform that loads a fixed Java sequence into a bounded PCollection.
 * 3. PCollection:
 *    An immutable, potentially distributed dataset passed from one transform to the next.
 * 4. ParDo:
 *    A parallel processing transform that executes a user-defined DoFn element by element.
 * 5. DoFn and @ProcessElement:
 *    Encapsulates per-element transformation logic invoked across workers by the runner.
 * 6. @Element and OutputReceiver:
 *    Injects the current input element and emits zero, one, or more output elements (one here).
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Builds and runs the Beam pipeline: creates integers in memory, multiplies each by 10, and logs the output.
     */
    public static void main(String[] args) {
        // Parse command-line arguments and create the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection<Integer> from in-memory elements: [1, 2, 3, 4, 5]
        PCollection<Integer> input =
                pipeline.apply(Create.of(1, 2, 3, 4, 5));

        // Apply the 1-to-1 ParDo transform; produces a new PCollection: [10, 20, 30, 40, 50]
        PCollection<Integer> output = applyTransform(input);

        // Attach a logging ParDo; transforms are lazy until pipeline.run() executes the graph
        output.apply("Log", ParDo.of(new LogOutput<Integer>()));

        // Submit and run the pipeline
        pipeline.run();
    }

    /*
     * Multiplies each integer by 10 using a custom one-to-one DoFn inside ParDo.
     * Input:  PCollection<Integer> (e.g., 1, 2, 3)
     * Output: PCollection<Integer> (e.g., 10, 20, 30)
     */
    // ParDo applies a DoFn<InputT, OutputT> element-by-element across distributed workers
    static PCollection<Integer> applyTransform(PCollection<Integer> input) {
        return input.apply(ParDo.of(new DoFn<Integer, Integer>() {

            // @Element injects the current element; OutputReceiver emits the transformed result (1-to-1 here)
            @ProcessElement
            public void processElement(@Element Integer number, OutputReceiver<Integer> out) {
                out.output(number * 10);
            }

        }));
    }

    /*
     * Helper DoFn that logs each element it receives via SLF4J.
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