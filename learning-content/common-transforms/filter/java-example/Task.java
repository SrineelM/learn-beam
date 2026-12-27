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
/*
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// beam-playground:
//   name: Filter
//   description: Filter example.
//   multifile: false
//   context_line: 42
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Filters a bounded PCollection of integers to keep only even numbers using Filter.by() and logs them.
 * Beginners learn how to drop unwanted elements declaratively without mutating the source PCollection.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline:
 *    A Pipeline represents a data processing job and defines the sequence
 *    of operations Beam will execute.
 *
 * 2. PipelineOptions:
 *    Configuration settings for a Beam pipeline, such as the runner and
 *    execution-related options.
 *
 * 3. PipelineOptionsFactory:
 *    A utility class used to create PipelineOptions from command-line arguments.
 *
 * 4. PCollection:
 *    An immutable, distributed collection of data in Apache Beam representing
 *    elements flowing through a pipeline.
 *
 * 5. Create:
 *    A built-in Beam transform that creates a bounded PCollection from
 *    in-memory elements.
 *
 * 6. Transform & apply():
 *    Operations that process input data and produce output data, attached
 *    to a Pipeline or PCollection with apply().
 *
 * 7. Filter.by():
 *    A built-in Beam transform that keeps only elements for which a
 *    SerializableFunction predicate returns true.
 *
 * 8. ParDo:
 *    A Beam transform that processes elements individually using a user-defined DoFn.
 *
 * 9. DoFn:
 *    A serializable class defining per-element processing logic executed by ParDo.
 *
 * 10. @ProcessElement & ProcessContext:
 *     Marks the method Beam calls for each element and exposes it via c.element().
 *
 * 11. Pipeline.run():
 *     Submits the pipeline DAG for execution; nothing runs until this is called.
 *
 * 12. Bounded PCollection:
 *     A PCollection with a finite number of elements, such as data created in memory.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create input PCollection (immutable, bounded collection from in-memory integers).
        PCollection<Integer> input =
                pipeline.apply(Create.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));

        // The [input] filtered with the applyTransform()
        PCollection<Integer> output = applyTransform(input);

        // ParDo logs each surviving element in parallel.
        output.apply("Log", ParDo.of(new LogOutput<>("PCollection filtered value")));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Applies Filter.by() with an even-number predicate.
     *
     * Filter.by() evaluates the lambda for each element and emits only those
     * returning true into a new PCollection (the input remains unchanged).
     *
     * Input: PCollection<Integer> containing [1, 2, 3, ..., 10]
     * Output: PCollection<Integer> containing [2, 4, 6, 8, 10]
     */
    static PCollection<Integer> applyTransform(PCollection<Integer> input) {
        return input.apply(Filter.by(number -> number % 2 == 0));
    }

    /*
     * A custom DoFn used with ParDo to process and log elements.
     *
     * @ProcessElement marks the method Beam calls for each element, and
     * ProcessContext exposes the current element through c.element().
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