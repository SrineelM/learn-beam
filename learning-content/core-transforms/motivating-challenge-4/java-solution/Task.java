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
//   name: CoreTransformsSolution4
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
 * Shows the complete solution to Core Transforms Challenge 4, grouping King Lear words by first letter with a custom CombineFn.
 * Beginners learn the four accumulator methods (createAccumulator, addInput, mergeAccumulators, extractOutput) for distributed reduction.
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read(), FlatMapElements, and Filter:
 *    Reads lines from a file, splits each line into words, and removes empty tokens.
 * 2. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Selects a 100-word global sample and flattens the resulting Iterable back into individual elements.
 * 3. Combine.globally:
 *    Combines all elements across the entire PCollection into a single output element.
 * 4. Combine.CombineFn<InputT, AccumT, OutputT>:
 *    Separates input, intermediate serializable accumulator, and final output types for parallel combining.
 * 5. ParDo and DoFn:
 *    Runs LogOutput to print the resulting Map<String, List<String>>.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the solution pipeline: reads and samples 100 words from King Lear,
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

        // Sample 100 words globally to keep the output compact
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the sampled Iterable<String> back into individual word elements
        PCollection<String> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Reduce all words globally into a single Map<firstLetter, List<words>> and log it
        groupWordsByFirstLetter(limitedPCollection).apply(ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }


    /*
     * Groups all words in the input PCollection by their first letter using Combine.globally.
     * Input:  PCollection<String> (e.g., "King", "keep", "Lear")
     * Output: PCollection<Map<String, List<String>>> (e.g., {"K": ["King"], "k": ["keep"], "L": ["Lear"]})
     */
    // Combine.globally applies GroupWordByFirstLetterFn across all words to emit a single Map
    static PCollection<Map<String, List<String>>> groupWordsByFirstLetter(PCollection<String> input) {
        return input.apply(Combine.globally(new GroupWordByFirstLetterFn()));
    }

    /*
     * Custom CombineFn that accumulates (firstLetter -> word) pairs and merges them into a single grouped Map.
     */
    // CombineFn<InputT, AccumT, OutputT> lets input, intermediate accumulator, and output types differ
    static class GroupWordByFirstLetterFn extends Combine.CombineFn<String, GroupWordByFirstLetterFn.WordAccum, Map<String, List<String>>> {

        // Must be Serializable so Beam can shuffle partial accumulators between distributed workers
        static class WordAccum implements Serializable {
            List<Map<String, String>> current = new ArrayList<>();
            Map<String, List<String>> result = new HashMap<>();
        }

        // Creates a fresh accumulator on each worker
        @Override
        public WordAccum createAccumulator() {
            return new WordAccum();
        }

        // Adds a word paired with its first letter into the worker's accumulator
        @Override
        public WordAccum addInput(WordAccum mutableAccumulator, String input) {
            mutableAccumulator.current.add(Collections.singletonMap(input.substring(0, 1), input));
            return mutableAccumulator;
        }

        // Combines partial accumulators from all workers into the final grouped map
        @Override
        public WordAccum mergeAccumulators(Iterable<WordAccum> accumulators) {
            WordAccum resultWordAccum = new WordAccum();
            Map<String, List<String>> map = new HashMap<>();
            for (WordAccum item : accumulators) {
                item.current.forEach(letterWordsMap -> letterWordsMap.forEach((letter, word) -> {
                    List<String> listWithWords = map.getOrDefault(letter, new ArrayList<>());
                    listWithWords.add(word);
                    map.put(letter, listWithWords);
                }));
            }

            resultWordAccum.result = map;
            return resultWordAccum;
        }

        // Extracts the final Map<String, List<String>> from the merged accumulator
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