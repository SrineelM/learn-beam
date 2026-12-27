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
//   name: CSV
//   description: CSV example.
//   multifile: false
//   context_line: 50
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import java.util.Arrays;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;

import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/*
 * Purpose: Reads NYC taxi CSV data from Cloud Storage, extracts each ride's total amount,
 * samples 10 random amounts, and logs them using Apache Beam.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Pipeline holds the DAG of transforms; PipelineOptions configures the runner and settings.
 * 2. TextIO.read():
 *    A bounded source transform that reads a text or CSV file line-by-line into a PCollection<String>.
 * 3. ParDo & DoFn:
 *    Element-wise parallel processing where a serializable DoFn transforms each input element.
 * 4. Sample & Flatten.iterables():
 *    Sample.fixedSizeGlobally(n) emits one Iterable of n random elements; Flatten unpacks it back into individual elements.
 * 5. Lazy execution:
 *    Transforms only build the pipeline graph; execution begins when pipeline.run().waitUntilFinish() is called.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    /*
     * Entry point that configures the pipeline, reads the CSV file, parses ride costs,
     * takes a random sample of 10 values, logs them, and runs the job.
     */
    public static void main(String[] args) {

        // Create default PipelineOptions (uses DirectRunner locally unless overridden).
        PipelineOptions options = PipelineOptionsFactory.create();

        // Create the Pipeline object with the options we defined above
        Pipeline pipeline = Pipeline.create(options);
        // TextIO.read() creates a PCollection where each element is one line of the CSV file.
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/nyc_taxi/misc/sample1000.csv"));

        // ParDo runs ExtractTaxiRideCostFn in parallel across every CSV line.
        PCollection<Double> rideTolalAmounts = input.apply(ParDo.of(new ExtractTaxiRideCostFn()));
        // Sample.fixedSizeGlobally(10) produces a PCollection containing a single Iterable of up to 10 random elements.
        final PTransform<PCollection<Double>, PCollection<Iterable<Double>>> sample = Sample.fixedSizeGlobally(10);
        // Flatten.iterables() unpacks that Iterable back into individual elements before logging.
        PCollection<Double> rideAmounts = rideTolalAmounts.apply(sample)
                .apply(Flatten.iterables())
                .apply("Log amounts", ParDo.of(new LogDouble()));

        // Triggers lazy execution and blocks until the pipeline completes.
        pipeline.run().waitUntilFinish();

    }

    /*
     * Parses column index 16 (total_amount) from a split CSV row.
     * Input: String[] of CSV columns. Output: Double amount, or 0.0 if missing/unparseable.
     */
    private static Double tryParseTaxiRideCost(String[] inputItems) {
        try {
            return Double.parseDouble(tryParseString(inputItems, 16));
        } catch (NumberFormatException | NullPointerException e) {
            return 0.0;
        }
    }


    /*
     * Safely retrieves the element at the given column index from a CSV row array.
     * Input: String[] and index. Output: column value as String, or null if out of bounds.
     */
    private static String tryParseString(String[] inputItems, int index) {
        return inputItems.length > index ? inputItems[index] : null;
    }

    /*
     * DoFn that splits each CSV line on commas and extracts the ride total amount.
     * Input: String (e.g., "...,15.30"). Output: Double (e.g., 15.30).
     * Declared static so Beam can serialize it without referencing an outer Task instance.
     */
    static class ExtractTaxiRideCostFn extends DoFn<String, Double> {

        // Called once per CSV line; parses column 16 (total_amount) and emits a Double.
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            Double totalAmount = tryParseTaxiRideCost(items);
            c.output(totalAmount);
        }
    }

    /*
     * Pass-through DoFn that logs each Double amount and emits it downstream unchanged.
     * Input: Double (e.g., 15.30). Output: Double (15.30).
     */
    public static class LogDouble extends DoFn<Double, Double> {

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info("Total Amount: {}", c.element());
            c.output(c.element());
        }
    }
}
