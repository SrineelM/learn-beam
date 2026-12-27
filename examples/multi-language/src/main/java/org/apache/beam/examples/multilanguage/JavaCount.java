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
package org.apache.beam.examples.multilanguage;

import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/*
 * Purpose:
 * Defines a reusable Java PTransform that counts occurrences of each String in a PCollection.
 * Beginners learn how to wrap built-in transforms like Count.perElement() inside a PTransform
 * that can also be called from other languages such as Python via Beam's expansion service.
 *
 * Apache Beam concepts used in this example:
 * 1. PTransform:
 *    A modular, reusable pipeline step that transforms an input PCollection into an output
 *    PCollection (here, PCollection<String> -> PCollection<KV<String, Long>>).
 * 2. Count.perElement():
 *    A built-in aggregation transform that groups identical elements and counts how many times
 *    each occurs (triggers a shuffle/grouping step across workers).
 * 3. KV<String, Long>:
 *    Beam's key-value pair representing each unique string and its occurrence count.
 */
// Simple Java PTransform exposed to other SDKs (e.g., Python) via the expansion service.
public class JavaCount extends PTransform<PCollection<String>, PCollection<KV<String, Long>>> {

  /*
   * Applies Count.perElement() to the input PCollection.
   * Example: ["a", "b", "a"] -> [KV("a", 2L), KV("b", 1L)].
   */
  // Count.perElement() groups identical strings and emits (string, count) KV pairs.
  @Override
  public PCollection<KV<String, Long>> expand(PCollection<String> input) {
    return input.apply("JavaCount", Count.perElement());
  }
}
