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
//   name: binary-combine-fn
//   description: Core Transforms third motivating challenge.
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import java.math.BigInteger;
import org.apache.beam.learning.katas.util.Log;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.BinaryCombineFn;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose:
 * Sums a bounded PCollection of BigInteger values using Combine.globally() and a custom BinaryCombineFn.
 * Beginners learn the simplest way to implement an associative, commutative combine when input and output types match.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates an immutable, bounded PCollection from in-memory BigInteger values.
 *
 * 3. Combine.globally():
 *    Aggregates all elements in a PCollection into a single output value across workers.
 *
 * 4. BinaryCombineFn<T>:
 *    A concise subclass of CombineFn for associative and commutative pairwise operations
 *    where the input, accumulator, and output all share the same type T.
 *
 * 5. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs the single resulting BigInteger sum.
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

        // Create a bounded PCollection of BigInteger values in memory.
        PCollection<BigInteger> input =
                pipeline.apply(
                        Create.of(
                                BigInteger.valueOf(10), BigInteger.valueOf(20), BigInteger.valueOf(30),
                                BigInteger.valueOf(40), BigInteger.valueOf(50)
                        ));

        // Apply the global combine transform to reduce all BigIntegers into one sum.
        PCollection<BigInteger> output = applyTransform(input);

        // ParDo logs the single combined sum.
        output.apply("Log", ParDo.of(new LogOutput<>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Combines all BigInteger elements into a single sum using Combine.globally().
     *
     * Input: PCollection<BigInteger> containing [10, 20, 30, 40, 50]
     * Output: PCollection<BigInteger> containing [150]
     */
    static PCollection<BigInteger> applyTransform(PCollection<BigInteger> input) {
        // Combine.globally aggregates all elements across the PCollection into a single output value
        return input.apply(Combine.globally(new SumBigIntegerFn()));
    }

    /*
     * Pairwise addition function extending BinaryCombineFn<BigInteger>.
     *
     * Beam invokes apply(left, right) to combine pairs of values locally on
     * each worker before merging partial results across workers.
     */
    static class SumBigIntegerFn extends BinaryCombineFn<BigInteger> {

        @Override
        public BigInteger apply(BigInteger left, BigInteger right) {
            return left.add(right);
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