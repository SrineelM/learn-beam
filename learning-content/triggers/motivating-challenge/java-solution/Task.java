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

// beam-playground:
//   name: TriggersSolution
//   description: Triggers motivating challenge solution.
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
 * Solves the triggers challenge by combining a data-driven trigger and a processing-time trigger with AfterAll.
 * Beginners learn how to apply composite triggers to windowed taxi ride costs with zero allowed lateness and accumulating panes.
 *
 * Apache Beam concepts used in this example:
 * 1. FixedWindows & Window:
 *    Groups taxi ride amounts into non-overlapping 5-minute fixed windows.
 * 2. AfterPane.elementCountAtLeast:
 *    Data-driven trigger that fires once at least 2 elements arrive in the pane.
 * 3. AfterProcessingTime:
 *    Processing-time trigger that fires 1 minute of wall-clock time after the first element in the pane.
 * 4. AfterAll (Composite Trigger):
 *    Waits until both sub-triggers have fired before emitting the pane.
 * 5. withAllowedLateness & accumulatingFiredPanes:
 *    Drops late data past window end and keeps prior pane elements in state across firings.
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

        // Assign elements to non-overlapping 5-minute fixed windows.
        Window<Double> window = Window.into(FixedWindows.of(Duration.standardMinutes(5)));

        // Data-driven trigger: fires once at least 2 elements have arrived in the pane.
        Trigger dataDrivenTrigger = AfterPane.elementCountAtLeast(2);
        // Processing-time trigger: fires 1 minute after the first element arrives in the pane.
        Trigger processingTimeTrigger = AfterProcessingTime.pastFirstElementInPane().plusDelayOf(Duration.standardMinutes(1));

        // Combine both sub-triggers with AfterAll so the pane fires only when both conditions are met.
        // accumulatingFiredPanes() retains previously emitted elements in state across firings.
        PCollection<Double> windowed = rideTotalAmounts.apply(window.triggering(AfterAll.of(Arrays.asList(dataDrivenTrigger,processingTimeTrigger))).withAllowedLateness(Duration.ZERO).accumulatingFiredPanes());

        // Log the windowed ride amounts and execute the pipeline.
        windowed.apply("Log below cost",ParDo.of(new LogOutput<>("Below pCollection output")));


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