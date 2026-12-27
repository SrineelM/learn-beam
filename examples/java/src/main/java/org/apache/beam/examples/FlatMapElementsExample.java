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

import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.InferableFunction;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: FlatMapElements
//   description: Demonstration of FlatMapElements transform usage.
//   multifile: false
//   default_example: false
//   context_line: 52
//   categories:
//     - Core Transforms
//   complexity: BASIC
//   tags:
//     - transforms
//     - pairs
//     - strings
//     - map

/*
 * Purpose: Splits a PCollection of multi-word text lines into individual words and logs each word.
 * Beginners learn how FlatMapElements performs a one-to-many transformation that automatically
 * flattens returned collections into the output PCollection.
 *
 * Apache Beam concepts used in this example:
 * 1. Create.of(...):
 *    Creates a bounded PCollection<String> containing three sample sentences.
 * 2. FlatMapElements & InferableFunction:
 *    Applies a 1-to-many function (e.g., "the quick" -> ["the", "quick"]) and flattens the
 *    resulting Lists into a single PCollection<String> while preserving type info.
 * 3. DoFn & ParDo:
 *    Pass-through LogOutput DoFn logs every flattened word element.
 * 4. Pipeline & Lazy Execution:
 *    Pipeline graph runs only when pipeline.run() is invoked.
 */
public class FlatMapElementsExample {
  /* Entry point: splits sentences into words with FlatMapElements, logs each word, and runs. */
  public static void main(String[] args) {
    // PipelineOptions configures the runner (defaults to local DirectRunner).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    PCollection<String> lines =
        pipeline.apply(Create.of("the quick brown fox", "jumps over the lazy", "dog"));
    // Use FlatMapElements to split the lines in PCollection<String> into individual
    // words.
    // FlatMapElements is a 1-to-many transform: each input maps to an Iterable whose items are flattened.
    // InferableFunction preserves generic type info so Beam avoids needing explicit TypeDescriptors.
    PCollection<String> words =
        lines.apply(
            FlatMapElements.via(
                new InferableFunction<String, List<String>>() {
                  @Override
                  public List<String> apply(String line) {
                    return Arrays.asList(line.split(" "));
                  }
                }));
    // [END main_section]
    words.apply(ParDo.of(new LogOutput<>("PCollection elements after the transform: ")));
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

    // @ProcessElement processes each flattened word and emits it via OutputReceiver.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
