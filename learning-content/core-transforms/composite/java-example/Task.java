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
//   name: composite
//   description: Composite example.
//   multifile: false
//   context_line: 42
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import static org.apache.beam.sdk.values.TypeDescriptors.integers;

import java.util.Arrays;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Bundles a ParDo (splitting CSV strings into integers) and a MapElements (multiplying by 10) inside a composite PTransform.
 * Beginners learn how to encapsulate multi-step logic into a reusable, testable PTransform unit.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates an immutable, bounded PCollection of comma-separated number strings.
 *
 * 3. Composite PTransform (PTransform<InputT, OutputT>):
 *    Groups multiple transforms behind a single reusable step by overriding expand().
 *
 * 4. ParDo, DoFn, @Element & OutputReceiver:
 *    Splits each CSV string into individual integers (1-to-many emission).
 *
 * 5. MapElements & TypeDescriptors:
 *    Multiplies each integer by 10 (1-to-1) while supplying runtime type info
 *    for the lambda expression.
 *
 * 6. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        pipeline
                // List of elements
                .apply(Create.of("1,2,3,4,5", "6,7,8,9,10"))

                // Apply our reusable composite PTransform as a single logical step
                .apply(new ExtractAndMultiplyNumbers())

                .apply("Log", ParDo.of(new LogOutput<Integer>()));


        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Composite PTransform that parses CSV strings into integers and multiplies each by 10.
     *
     * Input: PCollection<String> containing ["1,2,3,4,5", "6,7,8,9,10"]
     * Output: PCollection<Integer> containing [10, 20, 30, ..., 100]
     */
    // Composite PTransform groups multiple transforms into one reusable unit with explicit input/output types
    static class ExtractAndMultiplyNumbers
            extends PTransform<PCollection<String>, PCollection<Integer>> {

        // expand() defines the internal DAG of transforms executed inside this composite transform
        @Override
        public PCollection<Integer> expand(PCollection<String> input) {
            return input
                    // Step 1: ParDo splits each comma-separated string and emits individual integers (1-to-many)
                    .apply(ParDo.of(new DoFn<String, Integer>() {
                        @ProcessElement
                        public void processElement(@Element String numbers, OutputReceiver<Integer> out) {
                            Arrays.stream(numbers.split(","))
                                    .forEach(numStr -> out.output(Integer.parseInt(numStr)));
                        }

                    }))

                    // Step 2: MapElements multiplies each integer by 10 (1-to-1); TypeDescriptors supplies lambda output type
                    .apply(MapElements.into(integers()).via(number -> number * 10));
        }

    }

    /*
     * A custom DoFn used with ParDo to process and log elements.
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