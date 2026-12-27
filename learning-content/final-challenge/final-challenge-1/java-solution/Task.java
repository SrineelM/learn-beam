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
//   name: FinalSolution1
//   description: Final challenge solution 1.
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
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Partition;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Trigger;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.transforms.windowing.Repeatedly;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;

import java.io.*;
import java.util.List;
import java.util.stream.Collectors;

/*
 * Purpose:
 * Shows the complete solution to Final Challenge 1: parsing CSV transactions, windowing with triggers, partitioning, and summing prices.
 * Beginners learn custom Coders, FixedWindows with processing-time triggers, composite Partition PTransforms, and Combine.perKey.
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read() and TextIO.write():
 *    Reads CSV lines from input.csv and writes summed totals to single output text files (withoutSharding()).
 * 2. Custom Coder<T>:
 *    TransactionSerializableCoder defines how Transaction objects are encoded/decoded across workers.
 * 3. FixedWindows, AfterProcessingTime Trigger, Repeatedly.forever, and Allowed Lateness:
 *    Groups elements into 30-second windows, emits panes repeatedly 5s after the first element, and discards fired panes.
 * 4. Filter and Partition (Composite PTransform):
 *    Filters to quantity >= 20 and splits transactions into price > 10 and price <= 10 branches.
 * 5. Combine.perKey and Combine.BinaryCombineFn:
 *    Sums Double prices per productId incrementally across workers.
 * 6. @DefaultSchema(JavaFieldSchema.class) and @SchemaCreate:
 *    Annotates Transaction so Beam can infer a Schema if used with schema-aware transforms.
 */
public class Task {
    // Fixed window duration (s), processing-time trigger delay (s), and allowed lateness (min).
    private static final Integer WINDOW_TIME = 30;
    private static final Integer TIME_OUTPUT_AFTER_FIRST_ELEMENT = 5;
    private static final Integer ALLOWED_LATENESS_TIME = 1;

    // Regex splits on commas that are not inside double-quoted CSV fields.
    private static final String REGEX_FOR_CSV = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    /*
     * Builds and runs the solution pipeline: reads transactions, applies FixedWindows and triggers,
     * filters by quantity, partitions by price, sums prices per productId, and writes two output files.
     */
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Assign elements to non-overlapping 30-second FixedWindows.
        Window<Transaction> window = Window.into(FixedWindows.of(Duration.standardSeconds(WINDOW_TIME)));

        // Processing-time trigger: fires 5 seconds after the first element arrives in each pane.
        Trigger trigger = AfterProcessingTime.pastFirstElementInPane().plusDelayOf(Duration.standardSeconds(TIME_OUTPUT_AFTER_FIRST_ELEMENT));

        // Read CSV lines, parse into Transaction objects, and attach our custom Coder for serialization.
        PCollection<Transaction> input = pipeline.apply(TextIO.read().from("input.csv"))
                .apply("Data", ParDo.of(new ExtractDataFn()))
                .setCoder(TransactionSerializableCoder.of());

        // Apply windowing with Repeatedly.forever so the trigger keeps firing for every new batch
        // within the window + allowed lateness period; discardingFiredPanes() clears state after each emission.
        // Then filter to quantity >= 20 and split into two partitions by price (> 10 vs <= 10).
        PCollectionList<Transaction> parts = input
                .apply(window.triggering(Repeatedly.forever(trigger)).withAllowedLateness(Duration.standardMinutes(ALLOWED_LATENESS_TIME)).discardingFiredPanes())
                .apply(Filter.by(it -> it.quantity >= 20))
                .apply(new TransactionPartitionFn());

        // Partition 0 (price > 10): sum prices per productId and write to a single output file.
        parts.get(0)
                .apply(MapElements.into(TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.doubles())).via(it -> KV.of(it.productId, it.price)))
                .apply(Combine.perKey(new SumDoubleBinaryCombineFn()))
                .apply(MapElements.into(TypeDescriptor.of(String.class)).via(it -> it.toString()))
                .apply("WriteToFile", TextIO.write().withoutSharding().to("price_more_than_10").withSuffix(".txt"));

        // Partition 1 (price <= 10): sum prices per productId and write to a single output file.
        parts.get(1)
                .apply(MapElements.into(TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.doubles())).via(it -> KV.of(it.productId, it.price)))
                .apply(Combine.perKey(new SumDoubleBinaryCombineFn()))
                .apply(MapElements.into(TypeDescriptor.of(String.class)).via(it -> it.toString()))
                .apply("WriteToFile", TextIO.write().withoutSharding().to("price_less_than_10").withSuffix(".txt"));

        pipeline.run().waitUntilFinish();
    }

    /*
     * Sums two Double prices in an associative and commutative way for Combine.perKey.
     */
    // Associative/commutative BinaryCombineFn lets Beam sum Doubles in parallel (combiner lifting).
    static class SumDoubleBinaryCombineFn extends Combine.BinaryCombineFn<Double> {
        @Override
        public Double apply(Double left, Double right) {
            return left + right;
        }

    }

    /*
     * Composite PTransform that partitions transactions into index 0 (price > 10) and index 1 (price <= 10).
     */
    // Composite PTransform wrapping Partition.of to split transactions into 2 output PCollections.
    static class TransactionPartitionFn extends PTransform<PCollection<Transaction>, PCollectionList<Transaction>> {
        @Override
        public PCollectionList<Transaction> expand(PCollection<Transaction> input) {
            return input.apply(Partition.of(2,
                    (Partition.PartitionFn<Transaction>) (transaction, numPartitions) -> {
                        if (transaction.price > 10) {
                            return 0;
                        } else {
                            return 1;
                        }
                    }));
        }
    }

    /*
     * Custom Coder that serializes and deserializes Transaction objects as underscore-delimited bytes.
     */
    // Custom Coder<Transaction> using underscore-delimited text encoding.
    static class TransactionSerializableCoder extends Coder<Transaction> {
        private static final TransactionSerializableCoder INSTANCE = new TransactionSerializableCoder();

        public static TransactionSerializableCoder of() {
            return INSTANCE;
        }

        private static final String NAMES_SEPARATOR = "_";

        @Override
        public void encode(Transaction transaction, OutputStream outStream) throws IOException {
            String serializableRecord = transaction.id + NAMES_SEPARATOR + transaction.date + NAMES_SEPARATOR + transaction.productId +
                    NAMES_SEPARATOR + transaction.productName + NAMES_SEPARATOR + transaction.price + NAMES_SEPARATOR + transaction.quantity +
                    NAMES_SEPARATOR + transaction.customerId + NAMES_SEPARATOR + transaction.country;
            outStream.write(serializableRecord.getBytes());
        }

        @Override
        public Transaction decode(InputStream inStream) {
            String serializedRecord = new BufferedReader(new InputStreamReader(inStream)).lines()
                    .parallel().collect(Collectors.joining("\n"));
            String[] items = serializedRecord.split(NAMES_SEPARATOR);
            return new Transaction(Long.valueOf(items[0]), items[1], items[2], items[3], Double.valueOf(items[4]), Integer.parseInt(items[5]), Long.valueOf(items[6]), items[7]);
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            return null;
        }

        @Override
        public void verifyDeterministic() {
        }
    }


    /*
     * Parses each CSV line into a Transaction object, skipping the header or malformed rows.
     */
    static class ExtractDataFn extends DoFn<String, Transaction> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(REGEX_FOR_CSV);
            try {
                c.output(new Transaction(Long.valueOf(items[0]), items[1], items[2], items[3], Double.valueOf(items[4]), Integer.parseInt(items[5]), Long.valueOf(items[6]), items[7]));
            } catch (Exception e) {
                System.out.println("Skip header");
            }
        }
    }

    /*
     * POJO representing a single CSV transaction record, annotated with Beam's JavaFieldSchema.
     */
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