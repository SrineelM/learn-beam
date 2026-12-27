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
//   name: CommonTransformsChallenge
//   description: Common Transforms motivating challenge.
//   multifile: false
//   context_line: 51
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam


import org.apache.beam.sdk.coders.*;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/*
 * Purpose:
 * Starter challenge that reads NYC taxi ride CSV rows, parses ride costs, and asks you to implement
 * filtering, summing, and key assignment. Beginners practice combining TextIO, ParDo, Filter, Sum, and WithKeys.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection:
 *    An immutable, distributed collection of data. Because it is immutable,
 *    both cost branches can safely read from rideTotalAmounts.
 *
 * 3. TextIO.read():
 *    A built-in Beam I/O transform that reads lines from text files (here a
 *    public Google Cloud Storage CSV) into a PCollection<String>.
 *
 * 4. ParDo & DoFn:
 *    Processes each element individually using custom logic defined inside a
 *    serializable DoFn subclass annotated with @ProcessElement.
 *
 * 5. ProcessContext:
 *    Provides the current input via c.element() and emits outputs via c.output().
 *
 * 6. KV<K, V> & Coder:
 *    Beam's key-value pair type and the serialization metadata needed when
 *    Java generic type erasure prevents Beam from inferring types automatically.
 *
 * 7. Transform Naming:
 *    Passing a String name to apply(name, transform) distinguishes repeated
 *    uses of the same transform (such as two sums) in the pipeline DAG.
 *
 * 8. Pipeline.run():
 *    Triggers lazy execution of the entire pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);
    private static final Double FIXED_COST = 15d;
    private static final String ABOVE_KEY = "above";
    private static final String BELOW_KEY = "below";

    public static void main(String[] args) {
        // Parse CLI args into PipelineOptions and construct the Pipeline execution graph.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create input PCollection (one String element per line from the CSV file).
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/nyc_taxi/misc/sample1000.csv"));

        // Extract cost from PCollection using a ParDo transform.
        PCollection<Double> rideTotalAmounts = input.apply(ParDo.of(new ExtractTaxiRideCostFn()));

        // Filtering with fixed cost: remember PCollections are immutable, so both branches read the same source.
        PCollection<Double> aboveCosts = getAboveCost(rideTotalAmounts);
        PCollection<Double> belowCosts = getBelowCost(rideTotalAmounts);

        // Summing up the price above the fixed price (pass the step name to distinguish duplicate transforms).
        PCollection<Double> aboveCostsSum = getSum(aboveCosts, "Sum above cost");

        // Summing up the price below the fixed price
        PCollection<Double> belowCostsSum = getSum(belowCosts, "Sum below cost");

        // Create map[key,value] and output
        // Define the type PCollection<?> — hint: key-value pairs in Beam use KV<K, V>.
        PCollection<?> aboveKV = setKeyForCost(aboveCostsSum, ABOVE_KEY)
                .apply("Log above cost", ParDo.of(new LogOutput<>("Above pCollection output")));

        // Create map[key,value] and output
        // Define the type PCollection<?>
        PCollection<?> belowKV = setKeyForCost(belowCostsSum, BELOW_KEY)
                .apply("Log below cost", ParDo.of(new LogOutput<>("Below pCollection output")));


        // Lazy execution: transforms run only after pipeline.run() is called.
        pipeline.run();
    }

    /*
     * Placeholder for a global sum transform over Double ride costs.
     *
     * Input: PCollection<Double> of filtered ride costs, plus a unique step name.
     * Output: PCollection<Double> expected to hold the single summed total.
     */
    // TODO: Apply a global aggregation transform named `name` that sums all Doubles in `input`.
    static PCollection<Double> getSum(PCollection<Double> input, String name) {
        return input;
    }

    /*
     * Placeholder for filtering rides with cost >= FIXED_COST (15.0).
     *
     * Input: PCollection<Double> of all parsed ride costs.
     * Output: PCollection<Double> expected to hold only costs >= 15.0.
     */
    // TODO: Apply a Filter transform keeping rides whose cost is at or above FIXED_COST.
    static PCollection<Double> getAboveCost(PCollection<Double> input) {
        return input;
    }

    /*
     * Placeholder for filtering rides with cost < FIXED_COST (15.0).
     *
     * Input: PCollection<Double> of all parsed ride costs.
     * Output: PCollection<Double> expected to hold only costs < 15.0.
     */
    // TODO: Apply a Filter transform keeping rides whose cost is strictly below FIXED_COST.
    static PCollection<Double> getBelowCost(PCollection<Double> input) {
        return input;
    }

    /*
     * Placeholder for wrapping each cost Double with a String key into KV<String, Double>.
     *
     * Input: PCollection<Double> containing a single total, plus key ("above" or "below").
     * Output: PCollection<KV<String, Double>> expected to hold e.g. KV.of("above", total).
     */
    // Define the type PCollection<?>
    // TODO: Wrap each Double with the given String key using a key-assigning transform
    // and attach a suitable Coder so Beam knows how to serialize the resulting KV elements.
    static PCollection<?> setKeyForCost(PCollection<Double> input, String key) {
        return input;
    }

    /*
     * Parses column 16 (total_amount) of each NYC taxi CSV line into a Double.
     *
     * Input: CSV line String, e.g. "...,18.30,..."
     * Output: Double cost value (defaults to 0.0 for headers or malformed rows).
     */
    static class ExtractTaxiRideCostFn extends DoFn<String, Double> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            Double totalAmount = tryParseTaxiRideCost(items);
            c.output(totalAmount);
        }
    }

    private static String tryParseString(String[] inputItems, int index) {
        return inputItems.length > index ? inputItems[index] : null;
    }

    private static Double tryParseTaxiRideCost(String[] inputItems) {
        try {
            return Double.parseDouble(tryParseString(inputItems, 16));
        } catch (NumberFormatException | NullPointerException e) {
            return 0.0;
        }
    }

    /*
     * A custom DoFn used with ParDo to process and log elements.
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