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
import org.apache.beam.sdk.transforms.Mean;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Mean
//   description: Demonstration of Mean transform usage.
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
 * Demonstrates how to compute the arithmetic mean of all elements using Mean.globally().
 * Beginners learn how to apply a built-in global Combine aggregation to numeric data.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection seeded from in-memory Double values.
 * 3. Mean.globally():
 *    A built-in Combine transform that averages all elements in a window into a single Double.
 * 4. ParDo, DoFn, and @ProcessElement:
 *    Applies custom per-element logic to log the computed mean.
 */
public class MeanExample {
  /*
   * Builds and executes a pipeline that computes the mean of {1.0, 2.0, 3.0, 4.0, 5.0}
   * (producing 3.0) and logs the result.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Create the Pipeline object to assemble transforms.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Build an in-memory PCollection of Double values.
    PCollection<Double> pc = pipeline.apply(Create.of(1.0, 2.0, 3.0, 4.0, 5.0));
    // Mean.globally() is a Combine transform that computes the arithmetic mean across all elements (per window).
    PCollection<Double> mean = pc.apply(Mean.globally());
    // [END main_section]
    // Log the single computed mean value.
    mean.apply(ParDo.of(new LogOutput<>("PCollection numbers after Mean transform: ")));
    // Execute the pipeline.
    pipeline.run();
  }

  /*
   * Pass-through DoFn<T, T> that logs each element with a prefix and forwards it downstream.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    /*
     * Invoked once per input element; emits the element unchanged.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
