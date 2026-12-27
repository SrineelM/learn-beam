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
import org.apache.beam.sdk.transforms.ToString;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: ToString
//   description: Demonstration of ToString transform usage.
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
 * Demonstrates how to convert KV<K, V> pairs into "key,value" Strings using ToString.kvs().
 * Beginners learn to format key/value collections for human-readable logging or text sinks.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures the runner (DirectRunner by default) and owns the transform graph.
 * 2. Create.of() and KV:
 *    Creates an in-memory bounded PCollection of String key/value pairs.
 * 3. ToString.kvs():
 *    Converts each KV<K, V> element into a single comma-delimited String element.
 * 4. ParDo and DoFn:
 *    Logs each formatted String while passing it through unchanged via OutputReceiver.
 */
public class ToStringExample {
  /*
   * Creates sample season/fruit KV pairs, formats them with ToString.kvs(), logs each line, and
   * executes the pipeline.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs locally on DirectRunner) and construct the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create an in-memory PCollection of key-value pairs.
    PCollection<KV<String, String>> pairs =
        pipeline.apply(
            Create.of(
                KV.of("fall", "apple"),
                KV.of("spring", "strawberry"),
                KV.of("winter", "orange"),
                KV.of("summer", "peach"),
                KV.of("spring", "cherry"),
                KV.of("fall", "pear")));
    // ToString.kvs() converts each KV<K, V> into a "key,value" String (useful before TextIO.write()).
    PCollection<String> result = pairs.apply(ToString.kvs());
    // [END main_section]
    // Log each formatted string.
    result.apply(
        ParDo.of(new LogOutput<>("PCollection key-value pairs after ToString transform: ")));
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

    // Invoked once per input string; forwards it downstream unchanged.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
