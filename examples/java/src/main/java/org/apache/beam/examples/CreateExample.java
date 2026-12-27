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

import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.BigEndianIntegerCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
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
//   name: Create
//   description: Demonstration of Create transform usage.
//   multifile: false
//   default_example: false
//   context_line: 53
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers
//     - pairs

/*
 * Purpose: Builds two in-memory PCollections—one of integers and one of key-value pairs from a
 * Java Map—using explicit Beam Coders, then logs their elements. Beginners learn how Create.of
 * seeds bounded test pipelines and how withCoder specifies serialization rules explicitly.
 *
 * Apache Beam concepts used in this example:
 * 1. Create.of(...):
 *    Constructs bounded, immutable PCollections from Java values or a Map<K, V> (converted to
 *    KV<K, V> elements).
 * 2. Explicit Coders (BigEndianIntegerCoder, StringUtf8Coder, KvCoder):
 *    Defines how Beam serializes and deserializes elements when moving them across workers.
 * 3. KV<K, V>:
 *    Beam's immutable key-value pair type used by keyed transforms.
 * 4. DoFn & ParDo:
 *    Pass-through LogOutput DoFn logs each element without transforming it.
 * 5. Pipeline & Lazy Execution:
 *    Builds the graph with Pipeline.create(...) and executes it on pipeline.run().
 */
public class CreateExample {
  /* Entry point: creates Integer and KV<String, Integer> PCollections with explicit coders and logs them. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Coders tell Beam how to serialize/deserialize PCollection elements across workers.
    // withCoder(...) sets the Coder explicitly instead of relying on automatic Coder inference.
    PCollection<Integer> pc =
        pipeline.apply(Create.of(3, 4, 5).withCoder(BigEndianIntegerCoder.of()));

    Map<String, Integer> map = new HashMap<>();
    map.put("a", 1);
    map.put("b", 2);

    // Create.of(Map) turns each map entry into a KV<K, V> element; KvCoder encodes key and value.
    PCollection<KV<String, Integer>> pt =
        pipeline.apply(
            Create.of(map).withCoder(KvCoder.of(StringUtf8Coder.of(), BigEndianIntegerCoder.of())));
    // [END main_section]
    // Log values
    pc.apply(ParDo.of(new LogOutput<>("PCollection<Integer> numbers after Create transform: ")));
    pt.apply(
        ParDo.of(new LogOutput<>("PCollection<KV<String, Integer>> map after Create transform: ")));
    // Executes the pipeline graph.
    pipeline.run();
  }

  /* Generic pass-through DoFn that logs each element with a prefix and emits it unchanged. */
  // Static DoFn so Beam can serialize it without capturing an enclosing instance.
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement runs once per element and forwards it via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
