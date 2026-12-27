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
//   name: pardo-one-to-many
//   description: ParDo one-to-many example.
//   multifile: false
//   context_line: 39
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
 * Demonstrates a one-to-many ParDo transformation that splits sentence strings into individual word elements.
 * Beginners learn how a DoFn calls OutputReceiver.output() multiple times for a single input element.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptions configures the runner and arguments; Pipeline manages the directed acyclic graph (DAG) of transforms.
 * 2. Create:
 *    A source PTransform that creates a bounded PCollection from in-memory elements.
 * 3. PCollection:
 *    An immutable collection of elements distributed across workers during execution.
 * 4. ParDo:
 *    A general-purpose parallel processing transform that executes a DoFn on every element.
 * 5. DoFn and @ProcessElement:
 *    A user-defined function class whose @ProcessElement method runs once per input element and emits 0, 1, or many outputs.
 * 6. @Element and OutputReceiver:
 *    Parameter annotations/types that inject the current element and let the DoFn emit output elements.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the Beam pipeline: creates sentences in memory, splits them into words, and logs each word.
     */
    public static void main(String[] args) {
        // Parse command-line arguments and initialize the Beam Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection<String> containing two sentences in memory
        PCollection<String> input =
                pipeline.apply(Create.of("Hello Beam", "It is awesome"));

        // Transform each sentence into multiple word elements (e.g., "Hello Beam" -> "Hello", "Beam")
        PCollection<String> output = applyTransform(input);

        // Log every emitted word; Beam builds the execution graph lazily until run() is called
        output.apply("Log", ParDo.of(new LogOutput<String>()));


        // Trigger pipeline execution
        pipeline.run();
    }

    /*
     * Splits each input sentence on spaces and emits each word as a separate element.
     * Input:  PCollection<String> (e.g., "Hello Beam", "It is awesome")
     * Output: PCollection<String> (e.g., "Hello", "Beam", "It", "is", "awesome")
     */
    // ParDo runs a custom DoFn in parallel on each element; here one sentence produces many words
    static PCollection<String> applyTransform(PCollection<String> input) {
        return input.apply(ParDo.of(new DoFn<String, String>() {

            // @ProcessElement is invoked once per input element; call out.output() 0, 1, or many times
            @ProcessElement
            public void processElement(@Element String sentence, OutputReceiver<String> out) {
                String[] words = sentence.split(" ");

                for (String word : words) {
                    out.output(word);
                }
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