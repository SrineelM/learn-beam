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
//   name: text-io-local-read
//   description: TextIO read local file example.
//   multifile: true
//   files:
//     - name: myfile.txt
//   context_line: 34
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam


import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose: Reads a local text file line-by-line using TextIO.read(), splits each line
 * on spaces inside a DoFn, and prints every word to stdout.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Creates the execution graph using default PipelineOptions.
 * 2. TextIO.read():
 *    Reads a local file ("myfile.txt") line-by-line into a bounded PCollection<String>.
 * 3. ParDo & DoFn<String, Void>:
 *    Runs per-line word splitting and printing in parallel; Void means no downstream output.
 * 4. Lazy execution:
 *    pipeline.run().waitUntilFinish() executes the DAG and waits for completion.
 */
public class Task {
    /*
     * Reads "myfile.txt" line-by-line, prints each space-separated word via an inline DoFn,
     * and blocks until the pipeline completes.
     */
    public static void main(String[] args) {
        // Create a Pipeline with default PipelineOptions.
        Pipeline pipeline = Pipeline.create(PipelineOptionsFactory.create());

        // TextIO.read() reads each line of the local file into a PCollection<String>.
        // ParDo runs an inline DoFn<String, Void> (Void means no elements are emitted downstream).
        pipeline.apply(TextIO.read().from("myfile.txt"))
                .apply(ParDo.of(new DoFn<String, Void>() {
                    // Called once per line in myfile.txt.
                    @ProcessElement
                    public void processElement(ProcessContext c) {
                        String[] line = c.element().split(" ");
                        for (String word : line) {
                            System.out.println(word);
                        }
                    }
                }));

        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until done.
        pipeline.run().waitUntilFinish();
    }
}
