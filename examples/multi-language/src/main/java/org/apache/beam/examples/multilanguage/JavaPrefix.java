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

import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;

/*
 * Purpose:
 * Implements a simple PTransform that prepends a fixed prefix string to every element in a
 * PCollection<String>. Beginners learn how to encapsulate a ParDo DoFn inside a reusable
 * PTransform suitable for both Java and cross-language pipelines.
 *
 * Apache Beam concepts used in this example:
 * 1. PTransform:
 *    A reusable pipeline component mapping PCollection<String> to PCollection<String>.
 * 2. ParDo and DoFn:
 *    Apply the element-wise prefixing function in parallel across all input strings.
 * 3. @ProcessElement and OutputReceiver:
 *    Define the per-element callback and emit the transformed string downstream.
 */
// Simple Java PTransform that prepends a fixed prefix string to every element.
public class JavaPrefix extends PTransform<PCollection<String>, PCollection<String>> {

  final String prefix;

  public JavaPrefix(String prefix) {
    this.prefix = prefix;
  }

  /*
   * DoFn that prepends the enclosing class's prefix field to each input string.
   * Example: prefix="foo_" and input="bar" -> emits "foo_bar".
   */
  // Non-static inner DoFn captures the enclosing PTransform's serializable prefix field.
  class AddPrefixDoFn extends DoFn<String, String> {

    @ProcessElement
    public void process(@Element String input, OutputReceiver<String> o) {
      o.output(prefix + input);
    }
  }

  /*
   * Applies AddPrefixDoFn to every element in the input PCollection.
   * Input/Output: PCollection<String> -> PCollection<String>.
   */
  // Applies the DoFn element-wise across the input PCollection.
  @Override
  public PCollection<String> expand(PCollection<String> input) {
    return input.apply("AddPrefix", ParDo.of(new AddPrefixDoFn()));
  }
}
