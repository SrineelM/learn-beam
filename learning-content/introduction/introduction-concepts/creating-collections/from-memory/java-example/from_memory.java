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
//   name: ParDo
//   description: ParDo example.
//   multifile: false
//   context_line: 36
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to create bounded PCollections from in-memory Java values using Create.of() and log them with ParDo.
 * Beginners learn Pipeline setup, immutable typed PCollections, basic DoFn classes, and lazy pipeline execution.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptions configures execution settings; Pipeline builds the directed acyclic graph (DAG) of transforms.
 * 2. Create.of():
 *    A root PTransform that turns an in-memory sequence of Java values into a bounded PCollection.
 * 3. PCollection:
 *    An immutable, strongly typed dataset passed between transforms in a pipeline.
 * 4. ParDo and DoFn:
 *    ParDo executes a user-defined DoFn in parallel across workers on each element of a PCollection.
 * 5. @ProcessElement and ProcessContext:
 *    Marks the method invoked once per element and provides access to the element (c.element()) and output (c.output()).
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the Beam pipeline: creates two in-memory PCollections (words and numbers) and logs each element.
     */
    public static void main(String[] args) {

        LOG.info("Running Task");

        // Parse command-line arguments into PipelineOptions to configure the runner and job settings.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        // Create the Pipeline object, which builds the execution graph before running it.
        Pipeline pipeline = Pipeline.create(options);

        // Create.of() turns an in-memory list of values into a distributed PCollection.
        PCollection<String> words =
                pipeline.apply(
                        Create.of("To", "be", "or", "not", "to", "be","that", "is", "the", "question")
                );

        // PCollections are immutable and strongly typed; each Create.of() produces a new PCollection.
        PCollection<Integer> numbers =
                pipeline.apply(
                        Create.of(1,2,3,4,5,6,7,8,9,10)
                );

        // ParDo applies a DoFn element-by-element in parallel; the string is a human-readable step name.
        words.apply("Log words", ParDo.of(new LogStrings()));
        numbers.apply("Log numbers", ParDo.of(new LogIntegers()));


        // Execution is lazy: nothing runs until pipeline.run() submits the graph to the runner.
        pipeline.run();
    }


    /*
     * DoFn that logs each String element and forwards it unchanged.
     */
    // A DoFn defines per-element processing logic; it must be static/serializable so runners can ship it to workers.
    public static class LogStrings extends DoFn<String, String> {

        // @ProcessElement is invoked once for each input element in the PCollection.
        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info("Processing word: {}", c.element());
            // Emit the element downstream (leaving the original PCollection unchanged).
            c.output(c.element());
        }
    }

    /*
     * DoFn that logs each Integer element and forwards it unchanged.
     */
    // DoFn<InputType, OutputType> enforces type safety for elements entering and leaving the transform.
    public static class LogIntegers extends DoFn<Integer, Integer> {

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info("Processing number: {}", c.element());
            c.output(c.element());
        }
    }
}
