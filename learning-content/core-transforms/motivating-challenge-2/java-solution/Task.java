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

//   beam-playground:
//     name: CoreTransformsSolution2
//     description: Core Transforms second motivating challenge.
//     multifile: false
//     context_line: 46
//     categories:
//       - Quickstart
//     complexity: BASIC
//     tags:
//       - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.Flatten;

/*
 * Purpose:
 * Shows the complete solution to Core Transforms Challenge 2, summing gaming scores per team from a CSV file.
 * Beginners learn how to parse CSV rows in a DoFn and aggregate values efficiently with Combine.perKey.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures runner options and builds the directed acyclic graph (DAG) of transforms.
 * 2. TextIO.read():
 *    A bounded source transform that reads lines from a CSV file on Google Cloud Storage.
 * 3. ParDo and DoFn:
 *    Runs per-element parsing logic (ExtractDataFn) and logging (LogOutput) in parallel across workers.
 * 4. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Selects a sample of 100 parsed KV elements globally and flattens the Iterable back into individual elements.
 * 5. Combine.perKey and Combine.BinaryCombineFn:
 *    Performs incremental, associative/commutative aggregation per key before shuffling to reduce network traffic.
 * 6. KV:
 *    Key-value pair representing (teamName, score) records for keyed combining.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);
    private static final String REGEX_FOR_CSV = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    /*
     * Builds and runs the solution pipeline: reads gaming CSV data, parses KV<teamName, score>,
     * samples 100 records, sums scores per key, and logs the aggregated totals.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read CSV lines from GCS and parse valid rows into KV<teamName, score>
        PCollection<KV<String, Integer>> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"))
                .apply("Data", ParDo.of(new ExtractDataFn()));

        // Sample 100 elements globally to keep output small and readable
        final PTransform<PCollection<KV<String, Integer>>, PCollection<Iterable<KV<String, Integer>>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the single Iterable<KV<...>> back into a PCollection<KV<String, Integer>>
        PCollection<KV<String,Integer>> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Sum scores per key and log the totals
        combine(limitedPCollection).apply("Log score", ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Sums integer scores for each key using Combine.perKey with SumScoreCombineFn.
     * Input:  PCollection<KV<String, Integer>> (e.g., KV("teamA", 10), KV("teamA", 5))
     * Output: PCollection<KV<String, Integer>> (e.g., KV("teamA", 15))
     */
    // Combine.perKey sums scores per key incrementally on workers before shuffling
    static PCollection<KV<String, Integer>> combine(PCollection<KV<String, Integer>> input) {
        return input.apply(Combine.perKey(new SumScoreCombineFn()));
    }

    /*
     * Pairwise combine function that sums two Integer scores.
     */
    // BinaryCombineFn defines an associative/commutative pairwise sum of two Integer scores
    static class SumScoreCombineFn extends Combine.BinaryCombineFn<Integer> {
        @Override
        public Integer apply(Integer left, Integer right) {
            return left + right;
        }
    }

    /*
     * Parses each CSV line into KV<teamName, score> using columns 1 and 2; skips header or malformed rows.
     * Input:  String CSV line (e.g., "user1,teamA,10,...")
     * Output: KV<String, Integer> (e.g., KV("teamA", 10))
     */
    // DoFn parses each CSV row into KV<teamName, score>, catching exceptions to skip the header line
    static class ExtractDataFn extends DoFn<String, KV<String, Integer>> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(REGEX_FOR_CSV);
            try {
                c.output(KV.of(items[1], Integer.valueOf(items[2])));
            } catch (Exception e) {
                System.out.println("Skip header");
            }
        }
    }

    /*
     * Helper DoFn that logs each element it receives via SLF4J.
     */
    static class LogOutput<T> extends DoFn<T, T> {
        private final String prefix;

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
