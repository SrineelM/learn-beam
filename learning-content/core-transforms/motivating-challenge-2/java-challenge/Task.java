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
//     name: CoreTransformsChallenge2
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
 * Provides a starter challenge for parsing CSV gaming data and summing scores per key using Combine.perKey.
 * Beginners practice implementing a CSV-parsing DoFn and wiring a BinaryCombineFn into Combine.perKey.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures runner options and builds the directed acyclic graph (DAG) of transforms.
 * 2. TextIO.read():
 *    A bounded source transform that reads lines from a CSV file on Google Cloud Storage.
 * 3. ParDo and DoFn:
 *    Applies a custom DoFn element-by-element to parse each CSV line into a KV pair (and to log results).
 * 4. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Samples 100 parsed KV records globally and flattens the resulting Iterable back into individual elements.
 * 5. Combine.BinaryCombineFn:
 *    Defines an associative and commutative pairwise operation (here integer addition) for combining values.
 * 6. KV:
 *    Key-value pair type used to represent (team/user, score) records for keyed aggregation.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);
    private static final String REGEX_FOR_CSV = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)";

    /*
     * Builds and runs the gaming score challenge pipeline: reads CSV lines, parses KV<key, score>,
     * samples 100 records, combines scores per key, and logs the totals.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read CSV lines from GCS and parse each line into KV<key, score> using ExtractDataFn
        PCollection<KV<String, Integer>> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"))
                .apply("Data", ParDo.of(new ExtractDataFn()));

        // Sample 100 records globally to keep the challenge output concise
        final PTransform<PCollection<KV<String, Integer>>, PCollection<Iterable<KV<String, Integer>>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the sampled Iterable back into a PCollection of KV<String, Integer>
        PCollection<KV<String,Integer>> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Aggregate scores per key and log the resulting totals
        combine(limitedPCollection).apply("Log score", ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Placeholder for summing Integer scores for each key using Combine.perKey.
     * Input:  PCollection<KV<String, Integer>> (e.g., KV("teamA", 10), KV("teamA", 5))
     * Output: PCollection<KV<String, Integer>> (e.g., KV("teamA", 15))
     */
    // TODO: Sum the integer scores for each key (team/user) using Combine.perKey and SumScoreCombineFn
    static PCollection<KV<String, Integer>> combine(PCollection<KV<String, Integer>> input) {
        return input;
    }

    /*
     * Pairwise combine function that adds two Integer scores together.
     */
    // BinaryCombineFn defines how two Integer scores are combined pairwise
    static class SumScoreCombineFn extends Combine.BinaryCombineFn<Integer> {
        @Override
        public Integer apply(Integer left, Integer right) {
            return left + right;
        }
    }

    /*
     * Placeholder DoFn that will parse each CSV line into KV<teamName, score>.
     * Input:  String CSV line (e.g., "user1,teamA,10,...")
     * Output: KV<String, Integer> (e.g., KV("teamA", 10))
     */
    // TODO: Split each CSV line using REGEX_FOR_CSV and emit KV<key, score> from columns 1 and 2, skipping headers/invalid rows
    static class ExtractDataFn extends DoFn<String, KV<String, Integer>> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            c.output(KV.of("",0));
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
