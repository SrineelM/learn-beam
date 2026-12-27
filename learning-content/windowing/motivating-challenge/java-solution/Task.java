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
//   name: WindowingSolution
//   description: Windowing motivating challenge solution.
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam


import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.transforms.windowing.*;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;

/*
 * Purpose:
 * Solves the windowing challenge by applying overlapping SlidingWindows to taxi ride costs and finding the max per window.
 * Beginners learn how to pair non-global windows with Combine.globally(...).withoutDefaults() for per-window aggregations.
 *
 * Apache Beam concepts used in this example:
 * 1. SlidingWindows & Window.into(...):
 *    Assigns elements to overlapping 10-second windows that advance every 5 seconds.
 * 2. Combine.globally(...).withoutDefaults():
 *    Aggregates all elements within each window into a single maximum value without emitting empty-window defaults.
 * 3. TextIO:
 *    Reads a bounded CSV dataset of NYC taxi rides from Google Cloud Storage.
 * 4. DoFn & ParDo:
 *    Parses ride costs from CSV lines and logs the per-window maximum values.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    public static void main(String[] args) {

        LOG.info("Running Task");

        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read NYC taxi ride CSV lines from Cloud Storage.
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/nyc_taxi/misc/sample1000.csv"));

        // Extract ride total_amount (CSV column 16) from each line.
        PCollection<Double> rideTotalAmounts = input.apply(ParDo.of(new ExtractTaxiRideCostFn()));

        // Group ride costs into overlapping 10-second SlidingWindows advancing every 5 seconds,
        // then compute the maximum cost per window using Combine.globally(...).
        // .withoutDefaults() is required for non-global windows so Beam does not emit empty-window defaults.
        PCollection<Double> slidingWindowedItems = rideTotalAmounts.apply(
                        Window.<Double>into(SlidingWindows.of(Duration.standardSeconds(10)).every(Duration.standardSeconds(5))))
                .apply(Combine.globally((SerializableFunction<Iterable<Double>, Double>) ride -> {
                    // Find the maximum value among all elements in the current window.
                    Iterator<Double> iterator = ride.iterator();
                    double firstValue = iterator.hasNext() ? iterator.next() : -Double.MAX_VALUE;
                    for (double i : ride){
                        if(firstValue<i){
                            firstValue = i;
                        }
                    }
                    return firstValue;
                }).withoutDefaults());

        // Log each window's maximum fare and execute the pipeline.
        slidingWindowedItems.apply("Log words", ParDo.of(new LogOutput<>()));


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
