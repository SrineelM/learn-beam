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
//   name: flatten
//   description: Flatten example.
//   multifile: false
//   context_line: 40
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
import org.apache.beam.sdk.values.PCollectionList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Merges two separate PCollection<String> datasets into a single PCollection<String> using Flatten.pCollections().
 * Beginners learn how to union multiple homogeneous PCollections in a Beam pipeline.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates two bounded in-memory PCollections of Strings.
 *
 * 3. PCollectionList:
 *    Groups multiple PCollections that share the same element type so they
 *    can be passed together to Flatten.
 *
 * 4. Flatten.pCollections():
 *    Merges all PCollections in a PCollectionList into one unordered PCollection.
 *
 * 5. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs every element in the merged PCollection.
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

        // List of elements start with a
        PCollection<String> wordsStartingWithA =
                pipeline.apply("Words starting with A",
                        Create.of("apple", "ant", "arrow")
                );

        // List of elements start with b
        PCollection<String> wordsStartingWithB =
                pipeline.apply("Words starting with B",
                        Create.of("ball", "book", "bow")
                );

        // The applyTransform() converts [wordsStartingWithA] and [wordsStartingWithB] to [output]
        PCollection<String> output = applyTransform(wordsStartingWithA, wordsStartingWithB);

        output.apply("Log", ParDo.of(new LogOutput<String>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Merges two PCollection<String> inputs into a single PCollection<String>.
     *
     * Input: ["apple", "ant", "arrow"] and ["ball", "book", "bow"]
     * Output: ["apple", "ant", "arrow", "ball", "book", "bow"] (order not guaranteed)
     */
    // Flatten merges multiple PCollections of the same element type into a single PCollection
    static PCollection<String> applyTransform(
            PCollection<String> words1, PCollection<String> words2) {

        // PCollectionList groups PCollections of the same type before calling Flatten.pCollections()
        return PCollectionList.of(words1).and(words2)
                .apply(Flatten.pCollections());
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