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
package org.apache.beam.examples;

import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.BatchElements;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: BatchElements
//   description: Demonstration of BatchElements transform usage.
//   multifile: false
//   default_example: false
//   context_line: 47
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - batch

/*
 * Purpose:
 * Demonstrates how to group unkeyed elements into bounded List batches using BatchElements.
 * Beginners learn how to configure minimum/maximum batch sizes for bulk downstream operations.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Pipeline encapsulates the data processing graph; PipelineOptions configures execution (default DirectRunner).
 * 2. PCollection:
 *    An immutable, potentially distributed dataset passed between transforms.
 * 3. Create.of():
 *    Creates a small bounded PCollection directly from in-memory Java values.
 * 4. BatchElements and BatchConfig:
 *    Groups unkeyed elements into List<T> batches constrained by min/max size (useful before bulk RPCs or writes).
 * 5. ParDo and DoFn:
 *    Processes each emitted batch in parallel, logging its contents and re-emitting individual elements.
 */
public class BatchElementsExample {
  /*
   * Creates a bounded PCollection<String> of fruit names, groups them into List<String> batches
   * of size 2..4 (e.g., ["apple", "strawberry", ...] -> [["apple", "strawberry"], ...]), and logs each batch.
   */
  public static void main(String[] args) {
    // PipelineOptions configures execution settings (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();

    Pipeline pipeline = Pipeline.create(options);

    // [START main_section]
    // Create input
    // Create.of builds an in-memory PCollection (useful for demos and tests).
    PCollection<String> inputs =
        pipeline.apply(Create.of("apple", "strawberry", "orange", "peach", "cherry", "pear"));

    // Create Batch Config
    // Bounds each output batch between 2 and 4 elements (except possibly a small final batch).
    BatchElements.BatchConfig config =
        BatchElements.BatchConfig.builder().withMinBatchSize(2).withMaxBatchSize(4).build();
    // Batch Elements
    // Groups unkeyed elements into Lists, useful before bulk RPCs or batch writes.
    // (For keyed batching, see GroupIntoBatches.)
    PCollection<List<String>> result = inputs.apply(BatchElements.withConfig(config));
    // [END main_section]
    result.apply(ParDo.of(new LogOutput()));
    // Executes the constructed pipeline graph.
    pipeline.run();
  }

  /*
   * DoFn<List<String>, String> that logs each incoming batch and flattens it back into individual
   * String elements on the output PCollection. Declared static so Beam can serialize it cleanly.
   */
  static class LogOutput extends DoFn<List<String>, String> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);

    // @ProcessElement receives one List<String> batch and re-emits each element individually.
    @ProcessElement
    public void processElement(@Element List<String> batch, OutputReceiver<String> receiver) {
      LOG.info("Batch Contents: {}", batch);
      for (String element : batch) {
        receiver.output(element);
      }
    }
  }
}
