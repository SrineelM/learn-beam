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
//   name: text-io-local-write
//   description: TextIO write local file example.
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
import org.apache.beam.sdk.transforms.Create;


/*
 * Purpose: Creates a single-element in-memory PCollection<String> and writes it to a
 * local text file using TextIO.write().
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Creates the execution graph using default PipelineOptions.
 * 2. Create.of():
 *    Builds a bounded PCollection<String> containing "Hello, World!".
 * 3. TextIO.write():
 *    Writes elements to sharded local output files using "myfile.txt" as the path prefix.
 * 4. Lazy execution:
 *    Nothing is written until pipeline.run() is invoked.
 */
public class Task {
    /*
     * Creates a bounded PCollection with "Hello, World!", writes it via TextIO.write(),
     * and runs the pipeline.
     */
    public static void main(String[] args) {
        // Create a Pipeline with default PipelineOptions.
        Pipeline pipeline = Pipeline.create(PipelineOptionsFactory.create());

        // Create.of() produces a bounded PCollection<String>; TextIO.write() saves it to sharded local files.
        pipeline.apply(Create.of("Hello, World!"))
                .apply(TextIO.write().to("myfile.txt"));

        // Lazy execution: nothing is written until pipeline.run() is invoked.
        pipeline.run();
    }
}
