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
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: SumPerKey
//   description: Demonstration of Sum.integersPerKey transform usage.
//   multifile: false
//   default_example: false
//   context_line: 49
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers
//     - pairs

/*
 * Purpose:
 * Demonstrates how to sum Integer values grouped by key using Sum.integersPerKey().
 * Beginners learn how Beam aggregates KV<K, V> pairs independently for each distinct key.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures the runner (DirectRunner by default) and owns the transform graph.
 * 2. Create.of() and KV:
 *    Builds an in-memory bounded PCollection of key/value pairs.
 * 3. Sum.integersPerKey():
 *    A Combine.perKey transform that sums all integers sharing the same key (triggers a shuffle).
 * 4. ParDo and DoFn:
 *    Logs each KV<String, Integer> result and forwards it unchanged via OutputReceiver.
 */
public class SumPerKeyExample {
  /*
   * Creates sample KV<String, Integer> pairs, sums values per key, logs the totals, and runs the
   * pipeline on the default runner.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs locally on DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Create the Pipeline graph.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Build an in-memory PCollection of KV<String, Integer> pairs.
    PCollection<KV<String, Integer>> input =
        pipeline.apply(
            Create.of(KV.of("a", 1), KV.of("a", 2), KV.of("b", 3), KV.of("b", 4), KV.of("b", 5)));
    // Sum.integersPerKey() is a Combine.perKey transform that sums all integers sharing the same key.
    PCollection<KV<String, Integer>> sumPerKey = input.apply(Sum.integersPerKey());
    // [END main_section]
    // Log the summed value for each key.
    sumPerKey.apply(ParDo.of(new LogOutput<>("PCollection numbers after Sum transform: ")));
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

    // Invoked once per input KV; forwards it downstream unchanged.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
