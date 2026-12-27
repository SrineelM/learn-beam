/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

// beam-playground:
//   name: simple-function
//   description: Simple function
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.learning.katas.util.Log;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose:
 * Sums integers in a bounded PCollection using Combine.globally() with a custom SerializableFunction.
 * Beginners learn the lightweight function-based API for combining an Iterable of elements into one value.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates an immutable, bounded PCollection from in-memory integers.
 *
 * 3. Combine.globally():
 *    Aggregates all elements in a PCollection into a single output value.
 *
 * 4. SerializableFunction<Iterable<Integer>, Integer>:
 *    A Beam-serializable function interface that reduces an Iterable of inputs
 *    to a single output. Unlike CombineFn, it does not define a separate accumulator.
 *
 * 5. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs the single resulting Integer sum.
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

        // Create a bounded PCollection of integers in memory.
        PCollection<Integer> input = pipeline.apply(Create.of(10, 30, 50, 70, 90));

        // Combine all integers into a single sum using SumIntegerFn.
        PCollection<Integer> output = applyTransform(input);

        // ParDo logs the single combined sum.
        output.apply(ParDo.of(new LogOutput<>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Combines all integers into one total using Combine.globally(new SumIntegerFn()).
     *
     * Input: PCollection<Integer> containing [10, 30, 50, 70, 90]
     * Output: PCollection<Integer> containing [250]
     */
    static PCollection<Integer> applyTransform(PCollection<Integer> input) {
        // Combine.globally accepts a SerializableFunction over an Iterable of inputs for simple aggregations
        return input.apply(Combine.globally(new SumIntegerFn()));
    }

    /*
     * Sums an Iterable<Integer> into a single Integer.
     *
     * Implements SerializableFunction so Beam can serialize and ship it to workers.
     */
    static class SumIntegerFn implements SerializableFunction<Iterable<Integer>, Integer> {

        @Override
        public Integer apply(Iterable<Integer> input) {
            int sum = 0;

            for (int item : input) {
                sum += item;
            }

            return sum;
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