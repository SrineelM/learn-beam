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
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * A minimal "pico" example of WordCount.
 *
 * <p>This is a simplified version of MinimalWordCount with fewer concepts.
 */
/*
 * Purpose:
 * Shows the shortest possible WordCount pipeline reading from "input.txt" and writing to "output".
 * Beginners learn core Beam transform chaining with named steps and zero boilerplate options code.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline:
 *    Constructs the execution graph with default PipelineOptions (DirectRunner).
 * 2. Named Transforms:
 *    Optional string labels (e.g., "ReadLines") that identify steps in runner UIs and logs.
 * 3. TextIO.read() and TextIO.write():
 *    Reads lines from a local text file and writes sharded output text files.
 * 4. FlatMapElements, TypeDescriptors, and Filter:
 *    Splits lines into words (1-to-many) and drops empty tokens produced by delimiter splits.
 * 5. Count.perElement() and MapElements:
 *    Counts word occurrences as KV<String, Long> and formats each pair as "word: count".
 */
public class PicoWordCount {

  /*
   * Builds and synchronously runs the minimal WordCount pipeline.
   */
  public static void main(String[] args) {

    // Create a Pipeline with default options (runs on DirectRunner locally).
    Pipeline p = Pipeline.create();

    // Named transforms (first string argument) label steps in runner UIs and error messages.
    p.apply("ReadLines", TextIO.read().from("input.txt"))
        .apply(
            "ExtractWords",
            // FlatMapElements emits zero or more words per input line; TypeDescriptors preserves generic type info.
            FlatMapElements.into(TypeDescriptors.strings())
                // Split on non-word characters (\W+).
                .via((String line) -> Arrays.asList(line.split("\\W+"))))
        // Drop empty strings produced by leading/trailing delimiters.
        .apply("FilterEmptyWords", Filter.by((String word) -> !word.isEmpty()))
        // Count.perElement() groups identical words and emits KV<word, count>.
        .apply("CountWords", Count.perElement())
        .apply(
            "FormatResults",
            // MapElements performs a 1-to-1 conversion from KV<String, Long> to a printable line.
            MapElements.into(TypeDescriptors.strings())
                .via((KV<String, Long> kv) -> kv.getKey() + ": " + kv.getValue()))
        // Write sharded output files prefixed with "output".
        .apply("WriteResults", TextIO.write().to("output"));

    // Run the pipeline and block until completion.
    p.run().waitUntilFinish();
  }
}
