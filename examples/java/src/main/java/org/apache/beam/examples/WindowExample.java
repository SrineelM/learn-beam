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
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

// beam-playground:
//   name: Window
//   description: Demonstration of Window transform usage.
//   multifile: false
//   default_example: false
//   context_line: 56
//   categories:
//     - Core Transforms
//     - Windowing
//   complexity: BASIC
//   tags:
//     - transforms
//     - strings
//     - timestamps
//     - windows

/*
 * Purpose: Demonstrates grouping timestamped in-memory strings into 1-minute fixed windows.
 * Beginners learn how Create.timestamped, Window.into, and Count.perElement interact with time.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Creates a local DirectRunner pipeline graph using default options.
 * 2. Create.timestamped:
 *    Builds a small bounded PCollection where each element carries an explicit event timestamp.
 * 3. FixedWindows & Window.into:
 *    Divides the timeline into non-overlapping 1-minute buckets based on event timestamps.
 * 4. Windowed Count.perElement:
 *    Counts duplicate keys separately within each window rather than globally.
 * 5. ParDo & DoFn:
 *    Applies a generic pass-through DoFn to log every resulting KV<String, Long> element.
 */
public class WindowExample {
  /*
   * Entry point: creates timestamped elements, windows them into 1-minute fixed windows,
   * counts each key per window, logs the results, and runs the pipeline.
   */
  public static void main(String[] args) {
    // Create default PipelineOptions (runs locally on DirectRunner) and construct the Pipeline.
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);

    // [START main_section]
    // Create some input data with timestamps
    List<String> inputData = Arrays.asList("foo", "bar", "foo", "foo");
    // Event timestamps in milliseconds: first 3 fall in [0s, 60s), the 4th falls in [60s, 120s).
    List<Long> timestamps =
        Arrays.asList(
            Duration.standardSeconds(15).getMillis(),
            Duration.standardSeconds(30).getMillis(),
            Duration.standardSeconds(45).getMillis(),
            Duration.standardSeconds(90).getMillis());

    // Create.timestamped attaches each explicit event timestamp to its corresponding element.
    PCollection<String> items = pipeline.apply(Create.timestamped(inputData, timestamps));

    // Group elements into non-overlapping 1-minute fixed windows by event time.
    PCollection<String> windowedItems =
        items.apply(Window.into(FixedWindows.of(Duration.standardMinutes(1))));

    // Count.perElement() respects the active windowing, counting "foo" separately in each 1-minute window.
    PCollection<KV<String, Long>> windowedCounts = windowedItems.apply(Count.perElement());
    // [END main_section]
    // Log the per-window counts.
    windowedCounts.apply(ParDo.of(new LogOutput<>("PCollection elements after Count transform: ")));
    // Execute the pipeline.
    pipeline.run();
  }

  // Pass-through DoFn that logs each element it receives.
  /*
   * Generic pass-through DoFn that logs each element with a prefix and forwards it unchanged.
   * Input: T -> Output: T (e.g., KV<"foo", 2L> is logged and re-emitted).
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    // Invoked once per input element; forwards it downstream unchanged.
    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
