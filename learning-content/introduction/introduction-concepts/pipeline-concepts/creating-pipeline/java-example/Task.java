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
//   name: creating-pipeline
//   description: Creating pipeline example.
//   multifile: false
//   context_line: 33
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

/*
 * Purpose: Shows the minimal structure of an Apache Beam Java job by creating a Pipeline,
 * building an in-memory PCollection, logging its element, and running the pipeline.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions & PipelineOptionsFactory:
 *    Parses command-line arguments into configuration objects for the runner and job.
 * 2. Pipeline:
 *    Represents the entire data processing job as a directed acyclic graph (DAG) of transforms.
 * 3. Create.of():
 *    Creates a bounded PCollection from hardcoded in-memory values.
 * 4. ParDo & DoFn:
 *    Applies user-defined processing logic to each element in parallel.
 * 5. Lazy execution:
 *    Transforms only construct the graph; nothing runs until pipeline.run() is invoked.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Configures default options, creates the Pipeline, populates a single-element PCollection,
     * logs it with ParDo, and triggers execution.
     */
    public static void main(String[] args) {
        // Parse command-line arguments into PipelineOptions (runner, project, custom flags, etc.).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        // A Pipeline represents the entire data processing job as a DAG of transforms.
        Pipeline pipeline = Pipeline.create(options);

        // A PCollection is an immutable, distributed dataset owned by a Pipeline.
        PCollection<String> output = createPCollection(pipeline);

        // ParDo applies a DoFn element-by-element; "Log" is a descriptive transform name.
        output.apply("Log", ParDo.of(new LogOutput<String>()));

        // Transforms are lazy: execution starts only when pipeline.run() is called.
        pipeline.run();
    }

    /*
     * Creates a bounded PCollection containing a single greeting string.
     * Input: Pipeline. Output: PCollection<String> containing "Hello Beam".
     */
    // Create.of() builds a bounded PCollection from an in-memory value.
    static PCollection<String> createPCollection(Pipeline pipeline) {
        return pipeline.apply(Create.of("Hello Beam"));
    }

    /*
     * Generic DoFn that logs every incoming element with a configurable prefix.
     * Input: T (e.g., "Hello Beam"). Output: none emitted (terminal logging sink).
     * Static so Beam can serialize it without capturing an outer Task instance.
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