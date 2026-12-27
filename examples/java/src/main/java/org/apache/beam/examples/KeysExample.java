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
import org.apache.beam.sdk.transforms.Keys;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Keys
//   description: Demonstration of Keys transform usage.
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
 * Purpose: Creates an in-memory PCollection of key-value pairs, extracts only the keys with
 * Keys.create(), and logs both the original pairs and extracted keys. Beginners learn how to drop
 * values from keyed data and see PCollection immutability in action.
 *
 * Apache Beam concepts used in this example:
 * 1. Create.of(...) & KV<K, V>:
 *    Builds a bounded PCollection of immutable KV<String, Integer> pairs.
 * 2. Keys.create():
 *    Core transform mapping PCollection<KV<K, V>> to PCollection<K> by discarding values.
 * 3. Immutability:
 *    Applying Keys.create() produces a new PCollection while leaving the input `pairs` intact.
 * 4. DoFn & ParDo:
 *    Pass-through LogOutput DoFn logs elements before and after the transform.
 * 5. Pipeline & Lazy Execution:
 *    pipeline.run() executes the pipeline graph constructed above it.
 */
public class KeysExample {
  /* Entry point: creates KV pairs, extracts keys with Keys.create(), logs before/after, and runs. */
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
    // Returns only the keys of the collection: PCollection<KV<K,V>> ->
    // PCollection<K>
    // Fixed upstream quirk: renamed variable and log labels from "valuesOnly"/"Values.create" to "keysOnly"/"Keys.create" to match Keys.create().
    PCollection<String> keysOnly = pairs.apply(Keys.create());
    // [END main_section]
    // PCollections are immutable, so applying Keys.create() leaves `pairs` unchanged.
    pairs.apply(ParDo.of(new LogOutput<>("PCollection element before Keys.create transform: ")));
    keysOnly.apply(
        ParDo.of(new LogOutput<>("PCollection element after Keys.create transform: ")));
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

    // @ProcessElement processes each element and forwards it downstream via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
