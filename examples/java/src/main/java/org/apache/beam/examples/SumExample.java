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
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Sum
//   description: Demonstration of Sum transform usage.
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
 * Purpose:
 * Demonstrates how to compute the global sum of all Double elements in a PCollection.
 * Beginners learn to use Sum.doublesGlobally() to aggregate numeric data into a single value.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures the runner (DirectRunner by default) and owns the transform graph.
 * 2. Create.of():
 *    Builds an in-memory bounded PCollection from Java values for quick experimentation.
 * 3. Sum.doublesGlobally():
 *    A built-in Combine transform that adds every Double element into one global total.
 * 4. ParDo and DoFn:
 *    Logs the aggregated result while passing it through unchanged via OutputReceiver.
 */
public class SumExample {
  /*
   * Builds a small Double PCollection, sums all elements globally, logs the result, and runs the
   * pipeline lazily on the default runner.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Construct the Pipeline graph.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Build an in-memory PCollection of Double values.
    PCollection<Double> pc = pipeline.apply(Create.of(1.0, 2.0, 3.0, 4.0, 5.0));
    // Sum.doublesGlobally() is a Combine transform adding all Double elements into a single result.
    PCollection<Double> sum = pc.apply(Sum.doublesGlobally());
    // [END main_section]
    // Log the global sum.
    sum.apply(ParDo.of(new LogOutput<>("PCollection numbers after Sum transform: ")));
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
