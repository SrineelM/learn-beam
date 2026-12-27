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
//   name: text-io-gcs-read
//   description: TextIO GCS read example.
//   multifile: false
//   context_line: 34
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose: Reads Shakespeare's King Lear from Google Cloud Storage line-by-line using
 * TextIO.read() and prints each space-separated word via an inline DoFn.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Constructs the execution graph with default runner configuration.
 * 2. TextIO.read():
 *    Reads a GCS text file line-by-line into a bounded PCollection<String>.
 * 3. ParDo & DoFn<String, Void>:
 *    Processes each line in parallel; Void output type indicates no downstream elements are emitted.
 * 4. Lazy execution:
 *    Transforms build the DAG; execution starts when pipeline.run() is called.
 */
public class Task {

    /*
     * Reads a GCS text file with TextIO.read(), splits each line into words in a DoFn,
     * prints each word to stdout, and runs the pipeline.
     */
    public static void main(String[] args) {
        // Create default PipelineOptions and construct the Pipeline execution graph.
        PipelineOptions options = PipelineOptionsFactory.create();

        Pipeline pipeline = Pipeline.create(options);

        // TextIO.read() reads the GCS file into a PCollection where each element is one line.
        // ParDo runs an inline DoFn<String, Void> (Void indicates it produces no downstream elements).
        pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(ParDo.of(new DoFn<String, Void>() {
                    // Invoked once per input line.
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        String[] line = c.element().split(" ");
                        for (String word : line) {
                            System.out.println(word);
                        }
                    }
                }));

        // Lazy execution: nothing runs until pipeline.run() is called.
        pipeline.run();
    }
}
