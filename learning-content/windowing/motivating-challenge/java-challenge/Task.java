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
//   name: WindowingChallenge
//   description: Windowing motivating challenge example.
//   multifile: false
//   context_line: 47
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
 * Provides starter code for a windowing challenge that reads NYC taxi ride total fare amounts from Cloud Storage.
 * Beginners practice applying SlidingWindows and computing a per-window maximum with Combine.globally(...).withoutDefaults().
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO:
 *    Reads a bounded CSV dataset of NYC taxi rides from Google Cloud Storage.
 * 2. DoFn & ParDo:
 *    Extracts the numeric total ride cost from each CSV line and logs elements for inspection.
 * 3. Pipeline & PipelineOptions:
 *    Configures and runs the Beam execution graph lazily via pipeline.run().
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

        // Extract ride total_amount (CSV column 16) into a PCollection<Double>.
        PCollection<Double> rideTotalAmounts = input.apply(ParDo.of(new ExtractTaxiRideCostFn()));

        // TODO (Challenge goal):
        // 1. Apply SlidingWindows to rideTotalAmounts (e.g., 10-second windows sliding every 5 seconds).
        // 2. Use a global aggregation transform (Combine.globally(...).withoutDefaults()) to compute
        //    the maximum ride cost within each window.
        // 3. Log the windowed maximum values instead of the raw ride amounts.
        rideTotalAmounts.apply("Log words", ParDo.of(new LogOutput<>()));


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
