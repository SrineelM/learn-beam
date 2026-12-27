/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

// beam-playground:
//   name: combine-per-key
//   description: Combine per key example.
//   multifile: false
//   context_line: 52
//   categories:
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - hellobeam

import org.apache.beam.learning.katas.util.Log;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Combine.BinaryCombineFn;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;

/*
 * Purpose:
 * Sums per-player scores in a PCollection<KV<String, Integer>> using Combine.perKey() and a BinaryCombineFn.
 * Beginners learn how to aggregate values per key efficiently without shuffling all raw elements like GroupByKey.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates an immutable, bounded PCollection of player score KV pairs in memory.
 *
 * 3. KV<K, V>:
 *    Beam's immutable key-value pair type used for keyed aggregations.
 *
 * 4. Combine.perKey():
 *    Aggregates values that share the same key. Beam performs partial combining
 *    on workers before shuffling, reducing network transfer compared to GroupByKey.
 *
 * 5. BinaryCombineFn<Integer>:
 *    Defines an associative, commutative pairwise addition for Integer scores.
 *
 * 6. ParDo, DoFn, @ProcessElement & ProcessContext:
 *    Logs each player's total score KV pair.
 *
 * 7. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    static final String PLAYER_1 = "Player 1";
    static final String PLAYER_2 = "Player 2";
    static final String PLAYER_3 = "Player 3";

    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create a bounded PCollection of (player, score) KV pairs in memory.
        PCollection<KV<String, Integer>> input =
                pipeline.apply(
                        Create.of(
                                KV.of(PLAYER_1, 15), KV.of(PLAYER_2, 10), KV.of(PLAYER_1, 100),
                                KV.of(PLAYER_3, 25), KV.of(PLAYER_2, 75)
                        ));

        // Sum scores separately for each player key.
        PCollection<KV<String, Integer>> output = applyTransform(input);

        // ParDo logs each player's summed KV<String, Integer> pair.
        output.apply(ParDo.of(new LogOutput<>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Aggregates scores per player key using Combine.perKey().
     *
     * Input: [KV("Player 1", 15), KV("Player 2", 10), KV("Player 1", 100), KV("Player 3", 25), KV("Player 2", 75)]
     * Output: [KV("Player 1", 115), KV("Player 2", 85), KV("Player 3", 25)]
     */
    static PCollection<KV<String, Integer>> applyTransform(PCollection<KV<String, Integer>> input) {
        // Combine.perKey groups by key and combines values incrementally on workers before shuffling (more efficient than GroupByKey)
        return input.apply(Combine.perKey(new SumIntBinaryCombineFn()));
    }

    /*
     * Pairwise integer addition extending BinaryCombineFn<Integer>.
     *
     * Used by Combine.perKey() to merge two scores for the same player key.
     */
    static class SumIntBinaryCombineFn extends BinaryCombineFn<Integer> {

        @Override
        public Integer apply(Integer left, Integer right) {
            return left + right;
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