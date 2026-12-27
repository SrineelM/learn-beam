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
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: MeanPerKey
//   description: Demonstration of Mean.perKey transform usage.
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
 * Demonstrates how to compute the arithmetic mean per key using Mean.perKey().
 * Beginners learn how keyed Combine transforms group KV pairs and change value types (Integer to Double).
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions and Pipeline:
 *    Configures the runner (DirectRunner by default) and builds the lazy execution graph.
 * 2. PCollection and Create:
 *    Represents an immutable distributed collection seeded from in-memory KV pairs.
 * 3. KV:
 *    Beam's immutable key-value pair type used for keyed grouping and aggregation.
 * 4. Mean.perKey():
 *    A built-in Combine.perKey transform that averages values per key and emits Double results.
 * 5. ParDo, DoFn, and @ProcessElement:
 *    Runs custom per-element logic to log each key's computed mean.
 */
public class MeanPerKeyExample {
  /*
   * Builds and executes a pipeline that computes the mean per key for
   * [("a",1), ("a",2), ("b",3), ("b",4), ("b",5)], emitting ("a",1.5) and ("b",4.0).
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs on DirectRunner locally).
    PipelineOptions options = PipelineOptionsFactory.create();
    // Create the Pipeline graph.
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create a PCollection of KV<String, Integer> pairs in memory.
    PCollection<KV<String, Integer>> input =
        pipeline.apply(
            Create.of(KV.of("a", 1), KV.of("a", 2), KV.of("b", 3), KV.of("b", 4), KV.of("b", 5)));
    // Mean.perKey() groups/combines by key and outputs the average as a Double per key.
    PCollection<KV<String, Double>> meanPerKey = input.apply(Mean.perKey());
    // [END main_section]
    // Log the computed mean for each key.
    meanPerKey.apply(ParDo.of(new LogOutput<>("PCollection numbers after Mean transform: ")));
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
     * Invoked once per input element; forwards it downstream unchanged.
     */
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
