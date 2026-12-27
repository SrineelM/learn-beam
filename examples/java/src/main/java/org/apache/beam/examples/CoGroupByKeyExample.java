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
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TupleTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: CoGroupByKey
//   description: Demonstration of CoGroupByKey transform usage.
//   multifile: false
//   default_example: false
//   context_line: 56
//   categories:
//     - Core Transforms
//     - Joins
//   complexity: BASIC
//   tags:
//     - transforms
//     - strings
//     - integers
//     - tuples
//     - pairs
//     - group

/*
 * Purpose:
 * Demonstrates how to join two keyed PCollections on a common key using CoGroupByKey.
 * Beginners learn how to tag each input with TupleTag, combine them in a KeyedPCollectionTuple, and log joined results.
 *
 * Apache Beam concepts used in this example:
 * 1. KV<K, V>:
 *    Beam's immutable, serializable key-value pair required for grouping and joining transforms.
 * 2. TupleTag:
 *    A typed tag that uniquely identifies each input PCollection inside the joined CoGbkResult.
 * 3. KeyedPCollectionTuple:
 *    Bundles multiple PCollections sharing the same key type into a single input for CoGroupByKey.
 * 4. CoGroupByKey and CoGbkResult:
 *    Performs a relational join (shuffle) that groups all values for each key across every tagged input.
 * 5. ParDo and DoFn:
 *    Applies custom element-by-element logging to the joined output PCollection.
 */
public class CoGroupByKeyExample {
  /*
   * Creates two KV PCollections keyed by String (integers and fruit names), joins them with
   * CoGroupByKey (e.g., key "a" -> ([1], ["apple", "avocado"])), and logs each joined record.
   */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Create pairs
    // KV<K, V> is Beam's immutable, serializable key-value pair required for keyed transforms.
    PCollection<KV<String, Integer>> pt1 =
        pipeline.apply(Create.of(KV.of("a", 1), KV.of("b", 2), KV.of("b", 3), KV.of("c", 4)));
    PCollection<KV<String, String>> pt2 =
        pipeline.apply(
            Create.of(
                KV.of("a", "apple"),
                KV.of("a", "avocado"),
                KV.of("b", "banana"),
                KV.of("c", "cherry")));

    // TupleTag identifies each input PCollection inside the joined CoGbkResult.
    final TupleTag<Integer> t1 = new TupleTag<>();
    final TupleTag<String> t2 = new TupleTag<>();
    // CoGroupByKey performs a relational join by grouping all values with the same key across inputs.
    PCollection<KV<String, CoGbkResult>> result =
        KeyedPCollectionTuple.of(t1, pt1).and(t2, pt2).apply(CoGroupByKey.create());
    // [END main_section]
    result.apply(ParDo.of(new LogOutput<>("PCollection pairs after CoGroupByKey transform: ")));
    pipeline.run();
  }

  /*
   * Generic DoFn<T, T> that logs each joined KV<String, CoGbkResult> element with a prefix and
   * forwards it downstream. Declared static so Beam can serialize it without an outer reference.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // @ProcessElement runs once per joined key; receiver.output forwards the element downstream.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
