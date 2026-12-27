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
import org.apache.beam.sdk.transforms.KvSwap;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: KvSwap
//   description: Demonstration of KvSwap transform usage.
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
 * Purpose: Creates an in-memory PCollection of KV<String, Integer> pairs, swaps each key and value
 * using KvSwap.create(), and logs both collections. Beginners learn how to invert keyed pairs
 * before grouping or combining by the original value.
 *
 * Apache Beam concepts used in this example:
 * 1. Create.of(...) & KV<K, V>:
 *    Builds a bounded PCollection of immutable KV<String, Integer> pairs.
 * 2. KvSwap.create():
 *    Core transform converting PCollection<KV<K, V>> to PCollection<KV<V, K>>.
 * 3. Immutability:
 *    Both `pairs` and `swap` remain intact and can be consumed independently.
 * 4. DoFn & ParDo:
 *    Pass-through LogOutput DoFn logs elements before and after swapping.
 * 5. Pipeline & Lazy Execution:
 *    pipeline.run() executes the lazily constructed pipeline graph.
 */
public class KvSwapExample {
  /* Entry point: creates KV pairs, swaps keys/values with KvSwap.create(), logs before/after, runs. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create key/value pairs
    // KV.of(key, value) creates Beam's immutable, serializable key-value pair.
    PCollection<KV<String, Integer>> pairs =
        pipeline.apply(
            Create.of(KV.of("one", 1), KV.of("two", 2), KV.of("three", 3), KV.of("four", 4)));
    // Returns KV collection with keys and values swapped: PCollection<KV<K,V>> ->
    // PCollection<KV<V,K>>
    // Useful before grouping or combining by what was originally the value.
    PCollection<KV<Integer, String>> swap = pairs.apply(KvSwap.create());
    // [END main_section]
    // PCollections are immutable, so both `pairs` and `swap` can be logged independently.
    pairs.apply(ParDo.of(new LogOutput<>("PCollection element before KvSwap transform: ")));
    swap.apply(ParDo.of(new LogOutput<>("PCollection element after KvSwap transform: ")));
    // Executes the pipeline graph.
    pipeline.run();
  }

  /* Generic pass-through DoFn that logs each element with a prefix and forwards it unchanged. */
  // Static DoFn so Beam can serialize it without capturing an outer instance.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement processes each KV pair and forwards it downstream via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
