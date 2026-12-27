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
import org.apache.beam.sdk.transforms.Latest;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Latest
//   description: Demonstration of Latest transform usage.
//   multifile: false
//   default_example: false
//   context_line: 51
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - timestamps
//     - latest

/*
 * Purpose:
 * Demonstrates how to find the element with the most recent event-time timestamp using Latest.
 * Beginners learn how event timestamps affect Latest.globally() compared to untimestamped elements.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection and seeds it from in-memory Java values.
 * 3. WithTimestamps:
 *    Assigns an event-time Instant to each element so Beam can reason about element recency.
 * 4. Latest.globally():
 *    A built-in Combine transform that returns the element with the largest timestamp per window.
 * 5. ParDo, DoFn, and @ProcessElement:
 *    Runs custom per-element processing (here, logging and forwarding the winning element).
 */
public class LatestExample {
  /*
   * Builds and executes the pipeline comparing Latest.globally() on untimestamped elements
   * (where order is arbitrary) against elements timestamped by value (always returning 5).
   */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);

    // [START main_section]
    Instant baseInstant = Instant.now().minus(Duration.standardSeconds(10));

    // Create collection
    // Elements from Create.of all share the default minimum timestamp, so their order is arbitrary.
    PCollection<Integer> numbers = pipeline.apply(Create.of(5, 4, 3, 2, 1));

    // Add Timestamps for elements based on elements values. Largest element will be
    // the latest.
    // WithTimestamps attaches an event-time timestamp to each element (must be Serializable lambda).
    PCollection<Integer> withTimestamps =
        numbers.apply(
            WithTimestamps.of(duration -> baseInstant.plus(Duration.standardSeconds(duration))));

    // Get the latest element from collection without timestamps. It will vary from
    // run to run
    // Latest.globally() picks the element with the largest event timestamp per window.
    PCollection<Integer> latest = numbers.apply(Latest.globally());

    // Get the latest element from collection with timestamps. Should always be 5
    PCollection<Integer> latestTimestamped = withTimestamps.apply(Latest.globally());
    // [END main_section]

    latest.apply(ParDo.of(new LogOutput<>("Latest element (without timestamps): ")));
    latestTimestamped.apply(ParDo.of(new LogOutput<>("Latest element (with timestamps): ")));
    // Executes the pipeline graph.
    pipeline.run();
  }

  /*
   * Reusable pass-through DoFn<T, T> that logs each element with a prefix and emits it downstream.
   * Declared static so Beam can serialize it without capturing an outer class instance.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    /*
     * Invoked once per element. @Element injects the value and OutputReceiver emits it downstream.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
