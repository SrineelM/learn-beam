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
//   name: combine-fn
//   description: Combine-fn example.
//   multifile: false
//   context_line: 49
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import java.io.Serializable;
import java.util.Objects;
import org.apache.beam.learning.katas.util.Log;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.CombineFn;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose:
 * Computes the average of a bounded PCollection of integers using Combine.globally() and a full custom CombineFn.
 * Beginners learn how to separate input, accumulator, and output types for distributed aggregations.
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
 *    Reduces all elements in a PCollection into a single output value across workers.
 *
 * 4. CombineFn<InputT, AccumT, OutputT>:
 *    Defines a four-step aggregation (createAccumulator, addInput, mergeAccumulators,
 *    extractOutput) when intermediate state differs from input/output types.
 *
 * 5. Serializable Accumulator:
 *    The intermediate Accum class implements Serializable (with equals/hashCode)
 *    so Beam can shuffle partial aggregates between workers.
 *
 * 6. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs the single resulting Double average.
 *
 * 7. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection of integers in memory.
        PCollection<Integer> input = pipeline.apply(Create.of(10, 20, 50, 70, 90));

        // Combine all integers into a single average Double.
        PCollection<Double> output = applyTransform(input);

        // ParDo logs the single combined average.
        output.apply(ParDo.of(new LogOutput<>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Computes the global mean of input integers using Combine.globally(new AverageFn()).
     *
     * Input: PCollection<Integer> containing [10, 20, 50, 70, 90]
     * Output: PCollection<Double> containing [48.0]
     */
    static PCollection<Double> applyTransform(PCollection<Integer> input) {
        // Combine.globally reduces the entire PCollection into one Double using the custom CombineFn
        return input.apply(Combine.globally(new AverageFn()));
    }

    /*
     * Custom CombineFn that tracks a running sum and count to compute an average.
     *
     * InputT = Integer, AccumT = AverageFn.Accum (sum + count), OutputT = Double.
     */
    static class AverageFn extends CombineFn<Integer, AverageFn.Accum, Double> {

        // Accumulator must be Serializable so Beam can shuffle partial aggregates between distributed workers
        class Accum implements Serializable {
            int sum = 0;
            int count = 0;

            @Override
            public boolean equals(Object o) {
                if (this == o) {
                    return true;
                }
                if (o == null || getClass() != o.getClass()) {
                    return false;
                }
                Accum accum = (Accum) o;
                return sum == accum.sum &&
                        count == accum.count;
            }

            @Override
            public int hashCode() {
                return Objects.hash(sum, count);
            }
        }

        // Creates a new empty accumulator on each worker
        @Override
        public Accum createAccumulator() {
            return new Accum();
        }

        // Incorporates a single input element into a worker's accumulator
        @Override
        public Accum addInput(Accum accumulator, Integer input) {
            accumulator.sum += input;
            accumulator.count++;

            return accumulator;
        }

        // Combines partial accumulators produced across different workers into one
        @Override
        public Accum mergeAccumulators(Iterable<Accum> accumulators) {
            Accum merged = createAccumulator();

            for (Accum accumulator : accumulators) {
                merged.sum += accumulator.sum;
                merged.count += accumulator.count;
            }

            return merged;
        }

        // Produces the final output value from the fully merged accumulator
        @Override
        public Double extractOutput(Accum accumulator) {
            return ((double) accumulator.sum) / accumulator.count;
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