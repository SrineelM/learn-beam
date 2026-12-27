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
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: GroupIntoBatches
//   description: Demonstration of GroupIntoBatches transform usage.
//   multifile: false
//   default_example: false
//   context_line: 49
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - strings
//     - group

/*
 * Purpose: Groups season-fruit key-value pairs into batches of up to two values per key and logs
 * each keyed batch. Beginners learn how GroupIntoBatches buffers values per key for downstream
 * batched operations like bulk API calls or database writes.
 *
 * Apache Beam concepts used in this example:
 * 1. Create.of(...) & KV<K, V>:
 *    Builds a bounded PCollection of immutable KV<String, String> pairs (e.g., <"fall", "apple">).
 * 2. GroupIntoBatches.ofSize(2):
 *    Collects values sharing the same key into Iterable batches of size 2 (flushing partial
 *    batches at the end of a window/bundle).
 * 3. DoFn & ParDo:
 *    Pass-through LogOutput DoFn logs each KV<String, Iterable<String>> batch.
 * 4. Pipeline & Lazy Execution:
 *    pipeline.run() executes the pipeline graph built by the apply(...) calls.
 */
public class GroupIntoBatchesExample {
  /* Entry point: creates KV pairs, batches them per key in groups of 2, logs output, and runs. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create pairs
    // KV.of(key, value) creates Beam's immutable, serializable key-value pair.
    PCollection<KV<String, String>> pairs =
        pipeline.apply(
            Create.of(
                KV.of("fall", "apple"),
                KV.of("spring", "strawberry"),
                KV.of("winter", "orange"),
                KV.of("summer", "peach"),
                KV.of("spring", "cherry"),
                KV.of("fall", "pear")));
    // Group pairs into batches of size 2
    // Unlike BatchElements (unkeyed), GroupIntoBatches batches values per key (flushing leftovers at end of window).
    PCollection<KV<String, Iterable<String>>> result = pairs.apply(GroupIntoBatches.ofSize(2));
    // [END main_section]
    result.apply(ParDo.of(new LogOutput<>("PCollection pairs after GroupIntoBatches transform: ")));
    // Executes the pipeline graph.
    pipeline.run();
  }

  /* Generic pass-through DoFn that logs each element with a prefix and emits it downstream. */
  // Static DoFn so Beam can serialize it without capturing an outer instance.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement receives each keyed batch KV<String, Iterable<String>>.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
