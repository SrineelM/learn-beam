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
//   name: text-io-gcs-write
//   description: TextIO GCS write example.
//   multifile: false
//   context_line: 35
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
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.transforms.Create;

/*
 * Purpose: Shows how to create an in-memory PCollection<String> and prepare it for writing
 * to Google Cloud Storage with TextIO.write().
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Constructs the execution graph with default runner configuration.
 * 2. Create.of():
 *    Creates a bounded PCollection<String> from an in-memory string value.
 * 3. TextIO.write() (commented template):
 *    Writes a PCollection<String> to a GCS bucket path (disabled without GCP credentials).
 * 4. Lazy execution:
 *    Transforms build the DAG; nothing executes until pipeline.run() is called.
 */
public class Task {

    public String locationGCS = "gs://mybucket/myfile.txt";

    /*
     * Creates a single-element PCollection ("Hello, World!"), outlines the TextIO.write()
     * call for GCS (commented out), and runs the pipeline.
     */
    public static void main(String[] args) {
        // Create default PipelineOptions and construct the Pipeline execution graph.
        PipelineOptions options = PipelineOptionsFactory.create();

        Pipeline pipeline = Pipeline.create(options);

        // Create.of() turns an in-memory value into a bounded PCollection<String>.
        PCollection<String> input = pipeline.apply(Create.of("Hello, World!"));

        // It may be unsupported. Since gcs requires credentials
/*
        // TextIO.write().to("gs://...") writes the PCollection elements to Google Cloud Storage.
        input.apply(TextIO.write().to(locationGCS));
*/
        // Lazy execution: nothing runs until pipeline.run() is called.
        pipeline.run();
    }
}
