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

//   beam-playground:
//     name: branching
//     description: Branching example.
//     multifile: false
//     context_line: 41
//     categories:
//       - Quickstart
//     complexity: MEDIUM
//     tags:
//       - hellobeam

import static org.apache.beam.sdk.values.TypeDescriptors.integers;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Splits a single input PCollection into two independent branches (multiplied by 5 and by 10) and logs both.
 * Beginners learn that PCollections are immutable, so multiple transforms can read the same source safely.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Immutability:
 *    A distributed, immutable collection of data. Because input is never modified,
 *    two separate branches can consume it concurrently in the pipeline DAG.
 *
 * 3. Create:
 *    Creates a bounded PCollection from in-memory elements.
 *
 * 4. Branching:
 *    Applying multiple transforms to the same PCollection to create parallel
 *    processing paths in the DAG.
 *
 * 5. MapElements & TypeDescriptors:
 *    Applies a 1-to-1 function to every element; TypeDescriptors.integers()
 *    supplies output type info lost to Java generic type erasure on lambdas.
 *
 * 6. Transform Naming:
 *    Passing distinct names ("Multiply by 5", "Multiply by 10") keeps each branch
 *    clearly identified in the pipeline graph.
 *
 * 7. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs each element from both output branches.
 *
 * 8. Pipeline.run():
 *    Triggers lazy execution of the entire pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // List of elements
        PCollection<Integer> input =
                pipeline.apply(Create.of(1, 2, 3, 4, 5));

        // Branching: apply two independent transforms to the same immutable PCollection
        // The applyMultiply5Transform() converts [input] to [mult5Results]
        PCollection<Integer> mult5Results = applyMultiply5Transform(input);

        // The applyMultiply10Transform() converts [input] to [mult10Results]
        PCollection<Integer> mult10Results = applyMultiply10Transform(input);

        mult5Results.apply("Log multiplied by 5: ", ParDo.of(new LogOutput<Integer>("Multiplied by 5: ")));
        mult10Results.apply("Log multiplied by 10: ", ParDo.of(new LogOutput<Integer>("Multiplied by 10: ")));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Multiplies each element in the input PCollection by 5 using MapElements.
     *
     * Input: PCollection<Integer> containing [1, 2, 3, 4, 5]
     * Output: PCollection<Integer> containing [5, 10, 15, 20, 25]
     */
    // MapElements applies a 1-to-1 function; TypeDescriptors.integers() overcomes Java type erasure for lambdas
    // The applyMultiply5Transform return PCollection with elements multiplied by 5
    static PCollection<Integer> applyMultiply5Transform(PCollection<Integer> input) {
        return input.apply("Multiply by 5", MapElements.into(integers()).via(num -> num * 5));
    }

    /*
     * Multiplies each element in the input PCollection by 10 using MapElements.
     *
     * Input: PCollection<Integer> containing [1, 2, 3, 4, 5]
     * Output: PCollection<Integer> containing [10, 20, 30, 40, 50]
     */
    // Second branch operating on the same input PCollection; named step distinguishes it in the pipeline graph
    // The applyMultiply5Transform return PCollection with elements multiplied by 10
    static PCollection<Integer> applyMultiply10Transform(PCollection<Integer> input) {
        return input.apply("Multiply by 10", MapElements.into(integers()).via(num -> num * 10));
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