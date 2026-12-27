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
import org.apache.beam.sdk.transforms.ApproximateQuantiles;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: ApproximateQuantiles
//   description: Demonstration of ApproximateQuantiles transform usage.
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
 * Demonstrates how to compute approximate quantiles (min, Q1, median, Q3, max) across a PCollection.
 * Beginners learn how to build a pipeline, apply a global aggregation transform, and log results with ParDo.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Pipeline holds the directed graph of computations; PipelineOptions configures the runner and settings.
 * 2. PCollection:
 *    An immutable, distributed collection of elements that flows through pipeline transforms.
 * 3. Create.of():
 *    A source transform that builds a bounded in-memory PCollection from literal values for demos and tests.
 * 4. ApproximateQuantiles.globally():
 *    A built-in aggregation transform that estimates N evenly spaced quantiles across all elements into one List.
 * 5. ParDo and DoFn:
 *    ParDo applies a user-defined DoFn element-by-element to process, transform, or log elements in parallel.
 */
public class ApproximateQuantilesExample {
  /*
   * Builds and executes a local pipeline that computes 5 approximate quantiles from a sample
   * PCollection<Integer> (e.g., [1, 1, 2, 2, 3, 4, 4, 5, 5] -> [1, 2, 3, 4, 5]) and logs the list.
   */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create a collection with numbers
    PCollection<Integer> input = pipeline.apply(Create.of(1, 1, 2, 2, 3, 4, 4, 5, 5));
    // This will produce a collection containing 5 values: the minimum value,
    // Quartile 1 value, Quartile 2 value (median), Quartile 3 value, and the
    // maximum value.
    // ApproximateQuantiles.globally(n) aggregates the whole PCollection into one List of size n.
    PCollection<List<Integer>> result = input.apply(ApproximateQuantiles.globally(5));
    // [END main_section]
    // ParDo applies a DoFn element-by-element; PCollections are immutable so this returns a new one.
    result.apply(
        ParDo.of(
            new LogOutput<>(
                "PCollection numbers after ApproximateQuantiles.globally transform: ")));
    // Pipeline execution is lazy: nothing runs until pipeline.run() is called.
    pipeline.run();
  }

  /*
   * Generic DoFn<T, T> that logs each element with a configured prefix and passes it through
   * unchanged via OutputReceiver. Must be static and Serializable so Beam can ship it to workers.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement is called once per input element; OutputReceiver emits zero or more outputs.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
