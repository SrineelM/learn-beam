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
//   name: partition
//   description: Partition example.
//   multifile: false
//   context_line: 42
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.transforms.Partition.PartitionFn;
import org.apache.beam.sdk.transforms.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how Partition splits a single PCollection of integers into two disjoint PCollections (> 100 and <= 100).
 * Beginners learn how to write a PartitionFn and retrieve individual output branches from a PCollectionList.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures runner options and builds the directed acyclic graph (DAG) of transforms.
 * 2. Create:
 *    A root PTransform that builds a bounded PCollection from an in-memory list of integers.
 * 3. Partition and PartitionFn:
 *    Routes each element to exactly one of N output PCollections by returning a 0-based partition index.
 * 4. PCollectionList:
 *    An ordered list holding the multiple same-type PCollections returned by Partition.
 * 5. ParDo and DoFn:
 *    Executes LogOutput in parallel on each partition branch with distinct label prefixes.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Builds and runs the Beam pipeline: creates integers in memory, partitions them around 100, and logs each branch.
     */
    public static void main(String[] args) {
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection<Integer> containing numbers above and below 100
        PCollection<Integer> input =
                pipeline.apply(
                        Create.of(1, 2, 3, 4, 5, 100, 110, 150, 250)
                );

        // Split the input into 2 disjoint PCollections: index 0 (> 100) and index 1 (<= 100)
        PCollectionList<Integer> partition = applyTransform(input);

        // Log each partition separately; both branches run independently in the same pipeline DAG
        partition.get(0).apply("Log", ParDo.of(new LogOutput<Integer>("Number > 100: ")));
        partition.get(1).apply("Log", ParDo.of(new LogOutput<Integer>("Number <= 100: ")));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Partitions integers into two PCollections: index 0 for values > 100, index 1 for values <= 100.
     * Input:  PCollection<Integer> (e.g., 1, 100, 110, 250)
     * Output: PCollectionList<Integer> ([110, 150, 250], [1, 2, 3, 4, 5, 100])
     */
    // Partition splits one PCollection into N mutually exclusive PCollections returned as a PCollectionList
    static PCollectionList<Integer> applyTransform(PCollection<Integer> input) {
        return input
                // PartitionFn returns the 0-based partition index for each element
                .apply(Partition.of(2,
                        (PartitionFn<Integer>) (number, numPartitions) -> {
                            if (number > 100) {
                                return 0;
                            } else {
                                return 1;
                            }
                        }));
    }

    /*
     * Helper DoFn that logs each element with a configurable prefix via SLF4J.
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