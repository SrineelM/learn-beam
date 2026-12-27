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
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: CountPerKey
//   description: Demonstration of Count.perKey transform usage.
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
 * Purpose: Creates an in-memory PCollection of key-value pairs, counts how many elements share each
 * key, and logs the resulting counts. Beginners learn how to represent keyed data with KV<K, V>
 * and aggregate per key using Count.perKey().
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Initializes the local execution graph using default PipelineOptions (DirectRunner).
 * 2. Create.of(...) & KV<K, V>:
 *    Builds a bounded PCollection of immutable key-value pairs (e.g., KV.of("a", 1)).
 * 3. Count.perKey():
 *    Groups elements by key and emits KV<K, Long> with the count per key (values are ignored).
 * 4. DoFn & ParDo:
 *    Uses a static pass-through LogOutput DoFn to inspect the resulting key-value counts.
 * 5. Lazy Execution:
 *    Transform calls only record the DAG; pipeline.run() actually executes it.
 */
public class CountPerKeyExample {
  /* Entry point: creates sample KV pairs, applies Count.perKey(), logs results, and runs. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // KV.of(key, value) creates Beam's immutable, serializable key-value pair.
    PCollection<KV<String, Integer>> input =
        pipeline.apply(
            Create.of(KV.of("a", 1), KV.of("a", 2), KV.of("b", 3), KV.of("b", 4), KV.of("b", 5)));
    // Count.perKey() counts elements per distinct key (ignoring values), returning KV<K, Long>.
    PCollection<KV<String, Long>> countPerKey = input.apply(Count.perKey());
    // [END main_section]
    // Log values
    countPerKey.apply(ParDo.of(new LogOutput<>("PCollection numbers after Count transform: ")));
    // Launches the pipeline (lazy evaluation until run() is called).
    pipeline.run();
  }

  /* Generic pass-through DoFn that logs each element with a prefix and forwards it downstream. */
  // Static DoFn so Beam can serialize it without capturing an enclosing instance.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement processes each KV<String, Long> pair and forwards it via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
