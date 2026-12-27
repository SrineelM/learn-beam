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
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: MinPerKey
//   description: Demonstration of Min.perKey transform usage.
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
 * Demonstrates how to find the minimum value for each unique key using Min.perKey().
 * Beginners learn how keyed Combine transforms group KV<K, V> pairs and aggregate per key.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection seeded from in-memory KV pairs.
 * 3. KV:
 *    Beam's immutable key-value pair type used by keyed transforms like Min.perKey().
 * 4. Min.perKey():
 *    A built-in Combine.perKey transform that groups values by key and emits each key's minimum.
 * 5. ParDo, DoFn, and @ProcessElement:
 *    Applies custom per-element logic to log the resulting KV pairs.
 */
public class MinPerKeyExample {
  /*
   * Builds and executes a pipeline that computes the min value per key from
   * [("a",1), ("a",2), ("b",3), ("b",4), ("b",5)], emitting ("a",1) and ("b",3).
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs on DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Create the Pipeline object to assemble transforms.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create an in-memory PCollection of key-value pairs.
    PCollection<KV<String, Integer>> input =
        pipeline.apply(
            Create.of(KV.of("a", 1), KV.of("a", 2), KV.of("b", 3), KV.of("b", 4), KV.of("b", 5)));
    // Min.perKey() is a Combine.perKey transform returning the smallest value for each unique key.
    PCollection<KV<String, Integer>> minPerKey = input.apply(Min.perKey());
    // [END main_section]
    // Log the minimum value computed for each key.
    minPerKey.apply(ParDo.of(new LogOutput<>("PCollection numbers after Min transform: ")));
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
     * Invoked once per input KV; receiver.output forwards it downstream unchanged.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("LogOutput: {} {}", prefix, element);
      receiver.output(element);
    }
  }
}
