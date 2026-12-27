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
//     name: CoreTransformsChallenge1
//     description: Core Transforms first motivating challenge.
//     multifile: false
//     context_line: 50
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
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.Flatten;

import java.util.Arrays;

/*
 * Purpose:
 * Provides a starter challenge for combining multiple core Beam transforms on words read from King Lear.
 * Beginners practice implementing Partition, Count, MapElements, Flatten, and GroupByKey in the TODO stubs.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures execution options and builds the directed acyclic graph (DAG) of transforms.
 * 2. TextIO.read():
 *    A bounded source transform that reads lines from a text file (here on Google Cloud Storage).
 * 3. FlatMapElements and Filter:
 *    FlatMapElements splits each line into words (1-to-many); Filter drops empty strings.
 * 4. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Takes a fixed sample of 100 words globally as an Iterable, then flattens it back into individual word elements.
 * 5. PCollectionList and KV:
 *    PCollectionList holds multiple PCollections of the same type; KV represents key-value pairs for counting and grouping.
 * 6. Create, ParDo, and DoFn:
 *    Create supplies placeholder bounded PCollections in the TODO stubs; ParDo runs LogOutput to print results.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Orchestrates the word-case challenge pipeline: reads King Lear, samples 100 words, partitions by case,
     * counts words per partition, normalizes keys to lowercase, merges partitions, groups by key, and logs results.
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

        // Define a global sample of 100 elements to keep output small and readable
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);

        // Sample returns a single Iterable<String>; Flatten.iterables() expands it back to PCollection<String>
        PCollection<String> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Partition words into 3 groups by letter case: all-uppercase (0), capitalized (1), all-lowercase (2)
        PCollectionList<String> pCollectionList = partitionPCollectionByCase(limitedPCollection);

        // Count occurrences of each word within each partition
        PCollection<KV<String, Long>> allLetterUpperCase = countPerElement(pCollectionList.get(0));
        PCollection<KV<String, Long>> firstLetterUpperCase = countPerElement(pCollectionList.get(1));
        PCollection<KV<String, Long>> allLetterLowerCase = countPerElement(pCollectionList.get(2));

        // Normalize keys from the uppercase and capitalized partitions to lowercase
        PCollection<KV<String, Long>> newFirstPartPCollection = convertPCollectionToLowerCase(allLetterUpperCase);
        PCollection<KV<String, Long>> newSecondPartPCollection = convertPCollectionToLowerCase(firstLetterUpperCase);

        // Merge the 3 normalized PCollections back into one
        PCollection<KV<String, Long>> flattenPCollection = mergePCollections(newFirstPartPCollection, newSecondPartPCollection, allLetterLowerCase);

        // Group all counts sharing the same lowercase word key
        PCollection<KV<String, Iterable<Long>>> groupPCollection = groupByKey(flattenPCollection);

        // Log the grouped word counts
        groupPCollection
                .apply("Log words", ParDo.of(new LogOutput<>()));


        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Placeholder for counting occurrences of each distinct word.
     * Input:  PCollection<String> (e.g., "the", "king", "the")
     * Output: PCollection<KV<String, Long>> (e.g., KV("the", 2), KV("king", 1))
     */
    // TODO: Count how many times each word appears in `input` using a built-in Beam counting transform
    static PCollection<KV<String,Long>> countPerElement(PCollection<String> input) {
        return Pipeline.create().apply(Create.of(KV.of("",0L)));
    }

    /*
     * Placeholder for normalizing KV keys to lowercase.
     * Input:  PCollection<KV<String, Long>> (e.g., KV("KING", 2))
     * Output: PCollection<KV<String, Long>> (e.g., KV("king", 2))
     */
    // TODO: Convert each KV's String key to lowercase (hint: use MapElements with TypeDescriptors.kvs(...))
    static PCollection<KV<String, Long>> convertPCollectionToLowerCase(PCollection<KV<String, Long>> input) {
        return Pipeline.create().apply(Create.of(KV.of("",0L)));
    }

    /*
     * Placeholder for merging three PCollections of KV<String, Long> into a single PCollection.
     */
    // TODO: Combine the 3 PCollections of the same type into one using PCollectionList and Flatten
    static PCollection<KV<String, Long>> mergePCollections(PCollection<KV<String, Long>> input1, PCollection<KV<String, Long>> input2, PCollection<KV<String, Long>> input3) {
        return input1;
    }

    /*
     * Placeholder for splitting a PCollection<String> into 3 case-based partitions.
     * Output: PCollectionList<String> of size 3 (0: all caps, 1: capitalized, 2: all lowercase)
     */
    // TODO: Split `input` into 3 partitions using Partition.of(...):
    //       0 = all uppercase, 1 = first letter uppercase, 2 = all lowercase
    static PCollectionList<String> partitionPCollectionByCase(PCollection<String> input) {
        return PCollectionList.of(input).and(input).and(input);
    }

    /*
     * Placeholder for grouping Long counts by their String word key.
     * Input:  PCollection<KV<String, Long>> (e.g., KV("king", 1), KV("king", 2))
     * Output: PCollection<KV<String, Iterable<Long>>> (e.g., KV("king", [1, 2]))
     */
    // TODO: Group values by their String key using GroupByKey
    static PCollection<KV<String,Iterable<Long>>> groupByKey(PCollection<KV<String, Long>> input) {
        return Pipeline.create().apply(Create.of(KV.of("",Arrays.asList(0L))));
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