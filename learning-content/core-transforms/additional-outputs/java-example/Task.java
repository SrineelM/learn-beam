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
//   name: additional-outputs
//   description: Additional outputs example.
//   multifile: false
//   context_line: 44
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.Arrays;
import org.apache.beam.sdk.values.TypeDescriptors;

/*
 * Purpose:
 * Routes integers from a single ParDo into two separate output PCollections (<= 100 and > 100) using TupleTags.
 * Beginners learn how to emit multiple tagged outputs from one pass over the input data.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection:
 *    An immutable, distributed collection of data in Apache Beam.
 *
 * 3. Create:
 *    Creates a bounded PCollection from in-memory elements.
 *
 * 4. ParDo & DoFn:
 *    Processes each element individually using custom logic annotated with @ProcessElement.
 *
 * 5. TupleTag & TupleTagList:
 *    Typed labels identifying the main output and additional (side) output branches.
 *    Anonymous subclasses (`new TupleTag<Integer>() {}`) preserve generic types at runtime.
 *
 * 6. PCollectionTuple:
 *    A container holding multiple tagged output PCollections returned by a single ParDo.
 *
 * 7. MultiOutputReceiver & @Element:
 *    Allows a @ProcessElement method to receive the input element directly and emit
 *    it to a chosen output tag via out.get(tag).output(value).
 *
 * 8. withOutputTags():
 *    Declares the main output TupleTag and the TupleTagList of additional outputs on a ParDo.
 *
 * 9. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Parse CLI args into PipelineOptions and construct the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // List of elements
        PCollection<Integer> input = pipeline.apply(Create.of(10, 50, 120, 20, 200, 0));

        // Anonymous subclasses ({}) preserve the generic Integer type at runtime despite Java type erasure
        TupleTag<Integer> numBelow100Tag = new TupleTag<Integer>() {};
        TupleTag<Integer> numAbove100Tag = new TupleTag<Integer>() {};

        // PCollectionTuple holds multiple tagged output PCollections returned by a single ParDo
        PCollectionTuple outputTuple = applyTransform(input, numBelow100Tag, numAbove100Tag);

        // Retrieve each output branch by its TupleTag
        outputTuple.get(numBelow100Tag).apply("Log Number <= 100: ", ParDo.of(new LogOutput<Integer>("Number <= 100: ")));

        outputTuple.get(numAbove100Tag).apply("Log Number > 100: ", ParDo.of(new LogOutput<Integer>("Number > 100: ")));


        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Splits input integers into two tagged output PCollections in a single ParDo pass.
     *
     * withOutputTags() registers numBelow100Tag as the main output and numAbove100Tag
     * as an additional output; MultiOutputReceiver routes each element accordingly.
     *
     * Input: PCollection<Integer> containing [10, 50, 120, 20, 200, 0]
     * Output: PCollectionTuple with numBelow100Tag -> [10, 50, 20, 0] and numAbove100Tag -> [120, 200]
     */
    static PCollectionTuple applyTransform(
            PCollection<Integer> input, TupleTag<Integer> numBelow100Tag,
            TupleTag<Integer> numAbove100Tag) {

        return input.apply(ParDo.of(new DoFn<Integer, Integer>() {

            // MultiOutputReceiver lets a single DoFn emit elements to different tagged PCollections
            @ProcessElement
            public void processElement(@Element Integer number, MultiOutputReceiver out) {
                if (number <= 100) {
                    // Main output PCollection
                    out.get(numBelow100Tag).output(number);
                } else {
                    // Additional (side) output PCollection
                    out.get(numAbove100Tag).output(number);
                }
            }

        // Register the main output tag and any additional output tags via TupleTagList
        }).withOutputTags(numBelow100Tag, TupleTagList.of(numAbove100Tag)));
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