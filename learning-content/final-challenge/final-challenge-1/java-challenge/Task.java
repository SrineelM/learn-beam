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
//   name: FinalChallenge1
//   description: Final challenge 1.
//   multifile: true
//   files:
//     - name: input.csv
//   context_line: 50
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam


import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Provides a starter template for Final Challenge 1: parsing CSV transactions, applying windowing/triggers, and summing prices.
 * Beginners learn how to combine TextIO, JavaFieldSchema-annotated POJOs, custom Coders, FixedWindows, and Partition.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures runner options and builds the directed acyclic graph (DAG) of transforms.
 * 2. TextIO.read():
 *    Reads lines from a local CSV file (`input.csv`) into a bounded PCollection<String>.
 * 3. @DefaultSchema(JavaFieldSchema.class) and @SchemaCreate:
 *    Allows Beam to infer a Schema from public fields and construct Transaction instances from Rows.
 * 4. DoFn and @DoFn.ProcessElement:
 *    Encapsulates per-element logic (used here in LogOutput to log elements).
 * 5. Windowing, Triggers, and Allowed Lateness (Challenge TODO):
 *    Timing constants prepare FixedWindows, AfterProcessingTime triggers, and allowed lateness settings.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);
    // Timing constants for windowing (seconds), processing-time trigger delay (seconds), and allowed lateness (minutes).
    private static final Integer WINDOW_TIME = 30;
    private static final Integer TIME_OUTPUT_AFTER_FIRST_ELEMENT = 5;
    private static final Integer ALLOWED_LATENESS_TIME = 1;

    // Splits CSV lines on commas outside of double-quoted fields.
    private static final String REGEX_FOR_CSV = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    /*
     * Entry point for the challenge template: reads input.csv and outlines the steps to implement.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read raw CSV lines from input.csv
        PCollection<String> input = pipeline.apply(TextIO.read().from("input.csv"));

        // TODO (Challenge goal):
        // 1. Parse each CSV line (skipping the header) into a Transaction object and attach a custom Coder.
        // 2. Apply FixedWindows of WINDOW_TIME seconds with a repeatedly firing processing-time trigger
        //    (TIME_OUTPUT_AFTER_FIRST_ELEMENT seconds delay), ALLOWED_LATENESS_TIME minutes lateness,
        //    and discarding fired panes.
        // 3. Filter transactions by quantity and partition them into two PCollections based on price threshold.
        // 4. Sum prices per productId for each partition using a Combine transform and write each result to a text file.
        pipeline.run().waitUntilFinish();
    }

    /*
     * Helper DoFn that logs each element with a configurable prefix via SLF4J.
     */
    static class LogOutput<T> extends DoFn<T, T> {
        private final String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @DoFn.ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }

    /*
     * POJO representing a single CSV transaction row, annotated so Beam can infer its Schema.
     */
    // @DefaultSchema(JavaFieldSchema.class) lets Beam infer a Schema from the public fields.
    // @SchemaCreate identifies the constructor Beam uses to instantiate Transaction from a Row.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Transaction {
        public Long id;
        public String date;
        public String productId;
        public String productName;
        public Double price;
        public Integer quantity;
        public Long customerId;
        public String country;

        public Transaction() {
        }

        @SchemaCreate
        public Transaction(Long id, String date, String productId, String productName, Double price, Integer quantity, Long customerId, String country) {
            this.id = id;
            this.date = date;
            this.productId = productId;
            this.productName = productName;
            this.price = price;
            this.quantity = quantity;
            this.customerId = customerId;
            this.country = country;
        }

        @Override
        public String toString() {
            return "Transaction{" +
                    "id=" + id +
                    ", date='" + date + '\'' +
                    ", productId='" + productId + '\'' +
                    ", productName='" + productName + '\'' +
                    ", price='" + price + '\'' +
                    ", quantity=" + quantity +
                    ", customerId=" + customerId +
                    ", country='" + country + '\'' +
                    '}';
        }
    }
}