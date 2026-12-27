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
//   name: CoreTransformsChallenge4
//   description: Core Transforms fourth motivating challenge.
//   multifile: false
//   context_line: 48
//   categories:
//     - Quickstart
//   complexity: BASIC
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.Flatten;

import java.io.Serializable;
import java.util.*;

/*
 * Purpose:
 * Provides a starter challenge for implementing a custom CombineFn that groups King Lear words by their first letter.
 * Beginners practice the four-method accumulator lifecycle: createAccumulator, addInput, mergeAccumulators, and extractOutput.
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read(), FlatMapElements, and Filter:
 *    Reads lines from a file, splits each line into words, and removes empty tokens.
 * 2. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Samples 100 words globally and flattens the resulting Iterable back into individual elements.
 * 3. Combine.globally:
 *    Aggregates all elements of a PCollection into a single output element using a CombineFn.
 * 4. Combine.CombineFn<InputT, AccumT, OutputT>:
 *    Defines a custom distributed aggregation using a serializable intermediate accumulator type.
 * 5. ParDo and DoFn:
 *    Runs the LogOutput helper DoFn to print the resulting Map.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the challenge pipeline: reads and samples 100 words from King Lear,
     * groups them by first letter via Combine.globally, and logs the resulting map.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");

        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read lines from GCS, split into Unicode-letter words, and discard empty tokens
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(FlatMapElements.into(TypeDescriptors.strings()).via((String line) -> Arrays.asList(line.split("[^\\p{L}]+"))))
                .apply(Filter.by((String word) -> !word.isEmpty()));

        // Sample 100 words globally to keep the output map compact
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the sampled Iterable<String> back into individual word elements
        PCollection<String> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Reduce all words globally into a single Map<firstLetter, List<words>> and log it
        groupWordsByFirstLetter(limitedPCollection).apply(ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }


    /*
     * Applies Combine.globally with the custom GroupWordByFirstLetterFn to group words by first letter.
     * Input:  PCollection<String> (e.g., "King", "keep", "Lear")
     * Output: PCollection<Map<String, List<String>>> (e.g., {"K": ["King"], "k": ["keep"], "L": ["Lear"]})
     */
    // Combine.globally reduces all words into a single Map<firstLetter, List<words>>
    static PCollection<Map<String, List<String>>> groupWordsByFirstLetter(PCollection<String> input) {
        return input.apply(Combine.globally(new GroupWordByFirstLetterFn()));
    }

    /*
     * Custom CombineFn skeleton that accumulates words and merges them into a map keyed by first letter.
     */
    // Custom CombineFn<InputT, AccumT, OutputT> using the accumulator pattern
    static class GroupWordByFirstLetterFn extends Combine.CombineFn<String, GroupWordByFirstLetterFn.WordAccum, Map<String, List<String>>> {

        // Must implement Serializable so Beam can transfer partial accumulators across workers
        static class WordAccum implements Serializable {
            List<Map<String, String>> current = new ArrayList<>();
            Map<String, List<String>> result = new HashMap<>();
        }

        // Initialize an empty accumulator per worker
        @Override
        public WordAccum createAccumulator() {
            return new WordAccum();
        }

        // TODO: Record each incoming word mapped to its first letter in mutableAccumulator.current
        @Override
        public WordAccum addInput(WordAccum mutableAccumulator, String input) {
            return mutableAccumulator;
        }

        // TODO: Merge all partial accumulators into a single WordAccum whose `result` maps each first letter to its words
        @Override
        public WordAccum mergeAccumulators(Iterable<WordAccum> accumulators) {
            return new WordAccum();
        }

        // Return the final grouped map from the merged accumulator
        @Override
        public Map<String, List<String>> extractOutput(WordAccum accumulator) {
            return accumulator.result;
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