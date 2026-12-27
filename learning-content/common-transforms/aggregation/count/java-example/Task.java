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
//   name: Count
//   description: Count example.
//   multifile: false
//   context_line: 43
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.values.KV;

/*
 * Purpose:
 * Counts all integers in a bounded PCollection using Count.globally() and logs the result.
 * Beginners learn how to build a Beam pipeline, create in-memory data, apply a global aggregation, and run it.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline:
 *    A Pipeline represents a data processing job. It defines the
 *    sequence of data processing operations that Beam will execute.
 *
 * 2. PipelineOptions:
 *    Configuration settings for a Beam pipeline, such as the
 *    pipeline runner and execution-related options.
 *
 * 3. PipelineOptionsFactory:
 *    A utility class used to create PipelineOptions from
 *    command-line arguments.
 *
 * 4. PCollection:
 *    A distributed collection of data in Apache Beam.
 *    It is the main data structure used to represent data
 *    being processed by a pipeline. A PCollection is immutable.
 *
 * 5. Create:
 *    A Beam transform that creates a PCollection from
 *    a given set of elements.
 *
 * 6. Transform:
 *    An operation that processes input data and produces
 *    output data. Transforms are added to a pipeline using apply().
 *
 * 7. apply():
 *    The method used to attach a transform to a Pipeline
 *    or an existing PCollection.
 *
 * 8. Count.globally():
 *    A built-in Beam aggregation transform that counts all
 *    elements in a PCollection and produces a single Long value.
 *
 * 9. ParDo:
 *    A Beam transform used for processing elements individually
 *    using a user-defined DoFn.
 *
 * 10. DoFn:
 *     A class that defines the processing logic executed by ParDo.
 *     It specifies what should happen to each input element.
 *
 * 11. @ProcessElement:
 *     An annotation that identifies the method Beam invokes
 *     to process an element inside a DoFn.
 *
 * 12. ProcessContext:
 *     Provides access to the current input element and other
 *     processing information inside a DoFn.
 *
 * 13. PCollection output:
 *     The result of applying a transform to an input PCollection.
 *     In this example, the output contains the total element count.
 *
 * 14. Pipeline.run():
 *     Submits the pipeline for execution using the configured
 *     pipeline runner.
 *
 * 15. Pipeline DAG:
 *     DAG stands for Directed Acyclic Graph. Beam represents
 *     the pipeline's processing steps and their dependencies
 *     as a directed acyclic graph.
 *
 * 16. Bounded PCollection:
 *     A PCollection containing a finite amount of data.
 *     The input created in this example is bounded.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {

        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create input PCollection (immutable, bounded collection from in-memory
        // integers).
        PCollection<Integer> input = pipeline.apply(Create.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));

        // The applyTransform() converts [input] to [output].
        PCollection<Long> output = applyTransform(input);

        // ParDo applies the LogOutput DoFn to the resulting count.
        // "Log" is the name of this transform in the pipeline graph.
        output.apply("Log", ParDo.of(new LogOutput<>("Input has elements")));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Applies the Count.globally() transform.
     *
     * Count.globally() is a built-in Apache Beam aggregation transform.
     * It counts all elements in the input PCollection and produces
     * a PCollection containing one Long value representing the count.
     *
     * Input: PCollection<Integer> containing [1, 2, 3, ..., 10]
     * Output: PCollection<Long> containing [10]
     */
    static PCollection<Long> applyTransform(PCollection<Integer> input) {
        return input.apply(Count.globally());
    }

    /*
     * A custom DoFn used with ParDo to process and log elements.
     *
     * DoFn (Distributed Function):
     * Defines the processing logic that Beam executes for each
     * element received by this transform.
     *
     * @ProcessElement:
     * Marks the method Beam invokes to process an input element.
     *
     * ProcessContext:
     * Provides access to the current element through c.element().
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

            // c.element() returns the current element being processed.
            LOG.info(prefix + ": {}", c.element());
        }
    }
}