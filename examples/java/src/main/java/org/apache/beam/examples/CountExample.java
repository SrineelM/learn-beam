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

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Count
//   description: Demonstration of Count transform usage.
//   multifile: false
//   default_example: false
//   context_line: 47
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers

/*
 * Purpose: Creates an in-memory PCollection of five doubles, counts the total number of elements
 * globally, and logs the result. Beginners learn the minimal Beam pipeline lifecycle and how
 * Count.globally() reduces a PCollection to a single count.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Constructs a local Pipeline using default PipelineOptions (DirectRunner).
 * 2. Create.of(...):
 *    Builds a small bounded, immutable PCollection<Double> from in-memory Java values.
 * 3. Count.globally():
 *    Aggregation transform that returns a single-element PCollection<Long> with the total count.
 * 4. DoFn & ParDo:
 *    LogOutput logs each element passing through without modifying the PCollection.
 * 5. Lazy Execution:
 *    pipeline.run() triggers execution of all transforms defined above it.
 */
public class CountExample {
  /* Entry point: creates the Pipeline, counts 5 elements globally, logs the result, and runs. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create.of builds a small in-memory PCollection (immutable distributed dataset).
    PCollection<Double> pc = pipeline.apply(Create.of(1.0, 2.0, 3.0, 4.0, 5.0));
    // Count.globally() outputs a single Long containing the total number of elements.
    PCollection<Long> count = pc.apply(Count.globally());
    // [END main_section]
    // Log values
    count.apply(ParDo.of(new LogOutput<>("PCollection numbers after Count transform: ")));
    // Triggers lazy execution of the pipeline DAG.
    pipeline.run();
  }

  /* Generic pass-through DoFn that logs each element with a prefix and emits it downstream. */
  // Static DoFn so Beam can serialize it to workers without an outer class reference.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement runs once per input element; receiver.output passes it downstream.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
