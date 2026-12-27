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
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Values
//   description: Demonstration of Values transform usage.
//   multifile: false
//   default_example: false
//   context_line: 48
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - pairs

/*
 * Purpose:
 * Demonstrates how to drop keys from a KV<K, V> PCollection using Values.create().
 * Beginners learn to extract only the value component when keys are no longer needed.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures the runner (DirectRunner by default) and owns the transform graph.
 * 2. Create.of() and KV:
 *    Creates an in-memory bounded PCollection of KV<String, Integer> pairs.
 * 3. Values.create():
 *    An element-wise transform projecting PCollection<KV<K, V>> down to PCollection<V>.
 * 4. ParDo and DoFn:
 *    Logs both the original pairs and the extracted values via OutputReceiver.
 */
public class ValuesExample {
  /*
   * Builds sample KV<String, Integer> pairs, extracts only values with Values.create(), logs
   * elements before and after, and runs the pipeline.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner locally) and build the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create a PCollection of KV<String, Integer> pairs.
    PCollection<KV<String, Integer>> pairs =
        pipeline.apply(
            Create.of(KV.of("one", 1), KV.of("two", 2), KV.of("three", 3), KV.of("four", 4)));
    // Values.create() drops the keys and emits only the values: PCollection<KV<K, V>> -> PCollection<V>.
    PCollection<Integer> valuesOnly = pairs.apply(Values.create());
    // [END main_section]
    // Log elements before and after stripping keys.
    pairs.apply(ParDo.of(new LogOutput<>("PCollection element before Values.create transform: ")));
    valuesOnly.apply(
        ParDo.of(new LogOutput<>("PCollection element after Values.create transform: ")));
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
