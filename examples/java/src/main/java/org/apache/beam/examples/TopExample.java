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
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Top;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Top
//   description: Demonstration of Top transform usage.
//   multifile: false
//   default_example: false
//   context_line: 48
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers

/*
 * Purpose:
 * Demonstrates how to find the N largest elements in a PCollection using Top.largest(3).
 * Beginners learn to compute bounded top-K rankings across a distributed dataset.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures the runner (DirectRunner by default) and owns the transform graph.
 * 2. Create.of():
 *    Creates an in-memory bounded PCollection of Integer values.
 * 3. Top.largest(N):
 *    A Combine transform that collects the N greatest elements into a single List<T> output.
 * 4. ParDo and DoFn:
 *    Logs the resulting top-3 List while emitting it unchanged via OutputReceiver.
 */
public class TopExample {
  /*
   * Creates integers 1..6, selects the 3 largest with Top.largest(3), logs them, and runs the
   * pipeline.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs locally on DirectRunner) and construct the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create an in-memory PCollection of integers.
    PCollection<Integer> input = pipeline.apply(Create.of(1, 2, 3, 4, 5, 6));
    // Top.largest(3) is a Combine transform returning a single List containing the 3 greatest elements.
    PCollection<List<Integer>> result = input.apply(Top.largest(3));
    // [END main_section]
    // Log the resulting list of top 3 numbers.
    result.apply(ParDo.of(new LogOutput<>("Three largest numbers: ")));
    // Execute the pipeline.
    pipeline.run();
  }

  /*
   * Pass-through DoFn that logs each incoming element with a prefix and forwards it downstream.
   */
  // Pass-through DoFn that logs each element it receives.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // Invoked once per input element; forwards it downstream unchanged.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
