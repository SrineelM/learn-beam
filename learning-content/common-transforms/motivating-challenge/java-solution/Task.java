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
//   name: CommonTransformsSolution
//   description: Common Transforms motivating challenge solution.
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
 * Reference solution that reads NYC taxi ride CSV rows, parses costs, splits them above/below $15,
 * sums each branch, and tags each total as a KV pair. Beginners see common transforms composed in one pipeline.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection:
 *    An immutable, distributed collection of data. Immutability lets both
 *    filter branches safely read from rideTotalAmounts.
 *
 * 3. TextIO.read():
 *    A built-in Beam I/O transform that reads lines from text files (here a
 *    public Google Cloud Storage CSV) into a PCollection<String>.
 *
 * 4. ParDo & DoFn:
 *    Processes each element individually using custom logic defined inside a
 *    serializable DoFn subclass annotated with @ProcessElement.
 *
 * 5. Filter.by():
 *    Keeps only elements matching a SerializableFunction predicate.
 *
 * 6. Sum.doublesGlobally():
 *    Built-in aggregation transform that sums all Double elements into one total.
 *
 * 7. WithKeys & KV<K, V>:
 *    Wraps each element into a key-value pair using a key extraction function.
 *
 * 8. Coder (KvCoder, StringUtf8Coder, DoubleCoder):
 *    Explicit serialization metadata attached via setCoder() because Java
 *    lambda type erasure hides generic types from Beam at runtime.
 *
 * 9. Transform Naming:
 *    Passing a String name to apply(name, transform) distinguishes repeated
 *    uses of the same transform in the pipeline DAG.
 *
 * 10. Pipeline.run():
 *     Triggers lazy execution of the entire pipeline graph.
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

        // Filtering with fixed cost: PCollections are immutable, so both branches safely share rideTotalAmounts.
        PCollection<Double> aboveCosts = getAboveCost(rideTotalAmounts);
        PCollection<Double> belowCosts = getBelowCost(rideTotalAmounts);

        // Summing up the price above the fixed price (explicit names distinguish repeated transforms in the DAG).
        PCollection<Double> aboveCostsSum = getSum(aboveCosts, "Sum above cost");

        // Summing up the price below the fixed price
        PCollection<Double> belowCostsSum = getSum(belowCosts, "Sum below cost");

        // Create map[key,value] and output
        PCollection<KV<String,Double>> aboveKV = setKeyForCost(aboveCostsSum, ABOVE_KEY)
                .apply("Log above cost",ParDo.of(new LogOutput<>("Above pCollection output")));

        // Create map[key,value] and output
        PCollection<KV<String,Double>> belowKV = setKeyForCost(belowCostsSum, BELOW_KEY)
                .apply("Log below cost",ParDo.of(new LogOutput<>("Below pCollection output")));


        // Lazy execution: transforms run only after pipeline.run() is called.
        pipeline.run();
    }

    /*
     * Applies Sum.doublesGlobally() with an explicit transform name.
     *
     * Input: PCollection<Double> of filtered ride costs.
     * Output: PCollection<Double> containing the single summed total.
     */
    static PCollection<Double> getSum(PCollection<Double> input, String name) {
        return input.apply(name, Sum.doublesGlobally());
    }

    /*
     * Applies Filter.by() to retain rides with cost >= FIXED_COST (15.0).
     *
     * Input: PCollection<Double> of all ride costs.
     * Output: PCollection<Double> of costs >= 15.0.
     */
    static PCollection<Double> getAboveCost(PCollection<Double> input) {
        return input.apply("Filter above cost", Filter.by(number -> number >= FIXED_COST));
    }

    /*
     * Applies Filter.by() to retain rides with cost < FIXED_COST (15.0).
     *
     * Input: PCollection<Double> of all ride costs.
     * Output: PCollection<Double> of costs < 15.0.
     */
    static PCollection<Double> getBelowCost(PCollection<Double> input) {
        return input.apply("Filter below cost", Filter.by(number -> number < FIXED_COST));
    }

    /*
     * Wraps each summed cost in a KV<String, Double> using WithKeys and sets an explicit KvCoder.
     *
     * setCoder() supplies serialization metadata because Java lambda type erasure
     * prevents Beam from inferring the key Coder automatically.
     *
     * Input: PCollection<Double> containing [total], key = "above"
     * Output: PCollection<KV<String, Double>> containing [KV.of("above", total)]
     */
    static PCollection<KV<String, Double>> setKeyForCost(PCollection<Double> input,String key) {
        return input.apply(WithKeys.of(number -> key)).setCoder(KvCoder.of(StringUtf8Coder.of(),DoubleCoder.of()));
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