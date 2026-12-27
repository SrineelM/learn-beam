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
import org.apache.beam.sdk.transforms.Combine;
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
//   name: Combine
//   description: Demonstration of Combine transform usage.
//   multifile: false
//   default_example: false
//   context_line: 49
//   categories:
//     - Core Transforms
//     - Combiners
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers

/*
 * Purpose:
 * Demonstrates how to reduce all elements in a PCollection into a single value using Combine.globally().
 * Beginners learn the basics of creating a pipeline, applying a built-in combiner (Sum), and logging output.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Pipeline defines the execution DAG; PipelineOptions selects and configures the runner (default DirectRunner).
 * 2. PCollection and Create.of():
 *    Create.of() produces a bounded, immutable PCollection<Integer> from literal values.
 * 3. Combine.globally() and Sum.ofIntegers():
 *    Reduces an entire PCollection using an associative/commutative combiner for parallel pre-aggregation.
 * 4. ParDo and DoFn:
 *    Applies a serializable DoFn to log the single combined result.
 */
public class CombineExample {
  /*
   * Creates a PCollection<Integer> of (1, 2, 3, 4, 5), sums them globally into a single value (15)
   * with Combine.globally(Sum.ofIntegers()), and logs the output.
   */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Sum.ofIntegers() combines the elements in the input PCollection. The
    // resulting PCollection, called sum,
    // contains one value: the sum of all the elements in the input PCollection.
    PCollection<Integer> pc = pipeline.apply(Create.of(1, 2, 3, 4, 5));
    // Combine.globally reduces all elements using an associative/commutative fn (enables parallel pre-aggregation).
    PCollection<Integer> sum = pc.apply(Combine.globally(Sum.ofIntegers()));
    // [END main_section]
    // Log values
    sum.apply(ParDo.of(new LogOutput<>("PCollection numbers after Combine transform: ")));
    // Executes the pipeline graph; nothing runs before pipeline.run() is called.
    pipeline.run();
  }

  /*
   * Generic DoFn<T, T> that logs each element with a prefix and emits it downstream unchanged.
   * Declared static so Beam can serialize it without capturing an enclosing class instance.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement handles one element at a time and emits it via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
