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

// Fixed upstream quirk: updated beam-playground description below (this is the challenge template, not the solution).
// beam-playground:
//   name: TriggersChallenge
//   description: Triggers motivating challenge.
//   multifile: false
//   context_line: 51
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam


import org.apache.beam.sdk.coders.*;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/*
 * Purpose:
 * Provides starter code for a triggers challenge reading NYC taxi ride costs into a 5-minute fixed window.
 * Beginners practice creating data-driven and processing-time triggers and combining them into a composite trigger.
 *
 * Apache Beam concepts used in this example:
 * 1. FixedWindows & Window:
 *    Groups elements into non-overlapping 5-minute fixed windows.
 * 2. TextIO:
 *    Reads a bounded CSV dataset of taxi rides from Google Cloud Storage.
 * 3. DoFn & ParDo:
 *    Parses the total fare amount from each CSV line and logs elements for inspection.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create input PCollection
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/nyc_taxi/misc/sample1000.csv"));

        // Extract cost from PCollection
        PCollection<Double> rideTotalAmounts = input.apply(ParDo.of(new ExtractTaxiRideCostFn()));

        // Pre-configured 5-minute FixedWindows transform ready for your trigger.
        Window<Double> window = Window.into(FixedWindows.of(Duration.standardMinutes(5)));

        // TODO (Challenge goal):
        // 1. Define both a data-driven trigger (firing after a minimum element count in a pane)
        //    and a processing-time trigger (firing after a delay past the first element in a pane).
        // 2. Combine them into a composite trigger that waits for both conditions before firing.
        // 3. Apply the windowing + trigger to rideTotalAmounts with zero allowed lateness and
        //    accumulating pane mode, then log the windowed output.
        rideTotalAmounts.apply("Log below cost",ParDo.of(new LogOutput<>("Below pCollection output")));


        // Execute the pipeline graph.
        pipeline.run();
    }

    /*
     * Parses the total ride cost (CSV column 16) from each NYC taxi ride line.
     * Input: CSV row string -> Output: Double fare amount (0.0 if missing or malformed).
     */
    static class ExtractTaxiRideCostFn extends DoFn<String, Double> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            Double totalAmount = tryParseTaxiRideCost(items);
            c.output(totalAmount);
        }
    }

    /*
     * Safely returns the CSV column at the given index, or null if out of bounds.
     */
    private static String tryParseString(String[] inputItems, int index) {
        return inputItems.length > index ? inputItems[index] : null;
    }

    /*
     * Safely parses column 16 as a Double, defaulting to 0.0 for header or malformed rows.
     */
    private static Double tryParseTaxiRideCost(String[] inputItems) {
        try {
            return Double.parseDouble(tryParseString(inputItems, 16));
        } catch (NumberFormatException | NullPointerException e) {
            return 0.0;
        }
    }

    /*
     * Utility DoFn that logs each element with a configurable prefix.
     */
    static class LogOutput<T> extends DoFn<T, T> {
        private String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }
}