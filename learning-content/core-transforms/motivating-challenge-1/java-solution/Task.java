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
//     name: CoreTransformsSolution1
//     description: Core Transforms first motivating challenge.
//     multifile: false
//     context_line: 49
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
 * Shows the complete solution to Core Transforms Challenge 1, grouping King Lear words by lowercase form across case partitions.
 * Beginners learn how to chain Partition, Count, MapElements, Flatten, and GroupByKey into a real Beam pipeline.
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read(), FlatMapElements, and Filter:
 *    Reads lines from a file, splits each line into words (1-to-many), and filters out empty tokens.
 * 2. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Selects a sample of 100 words globally and flattens the resulting Iterable back into individual elements.
 * 3. Partition and PCollectionList:
 *    Splits a PCollection into a fixed number of disjoint PCollections based on a partitioning function.
 * 4. Count.perElement():
 *    Counts occurrences of each distinct element and outputs KV<Element, Long> pairs.
 * 5. MapElements and TypeDescriptors:
 *    Transforms each KV key to lowercase while providing explicit runtime generic types lost to Java type erasure.
 * 6. Flatten.pCollections():
 *    Merges multiple same-type PCollections bundled in a PCollectionList back into a single PCollection.
 * 7. GroupByKey:
 *    Shuffles and groups all values sharing the same key into KV<Key, Iterable<Value>>.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the solution pipeline: reads King Lear, samples 100 words, partitions by case,
     * counts words per partition, normalizes keys to lowercase, merges partitions, groups by key, and logs results.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");
        // Parse command-line arguments and construct the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read lines from GCS, split into Unicode-letter words, and remove empty strings
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(FlatMapElements.into(TypeDescriptors.strings()).via((String line) -> Arrays.asList(line.split("[^\\p{L}]+"))))
                .apply(Filter.by((String word) -> !word.isEmpty()));

        // Limit the dataset to a global sample of 100 words
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the sampled Iterable<String> back into a PCollection<String>
        PCollection<String> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Step 1: Partition words into 3 groups (0 = all caps, 1 = capitalized, 2 = lowercase)
        PCollectionList<String> pCollectionList = partitionPCollectionByCase(limitedPCollection);

        // Step 2: Count word occurrences separately inside each partition
        PCollection<KV<String, Long>> allLetterUpperCase = countPerElement(pCollectionList.get(0));
        PCollection<KV<String, Long>> firstLetterUpperCase = countPerElement(pCollectionList.get(1));
        PCollection<KV<String, Long>> allLetterLowerCase = countPerElement(pCollectionList.get(2));

        // Step 3: Normalize uppercase and capitalized keys to lowercase
        PCollection<KV<String, Long>> newFirstPartPCollection = convertPCollectionToLowerCase(allLetterUpperCase);
        PCollection<KV<String, Long>> newSecondPartPCollection = convertPCollectionToLowerCase(firstLetterUpperCase);

        // Step 4: Merge the 3 normalized PCollections back into one PCollection
        PCollection<KV<String, Long>> flattenPCollection = mergePCollections(newFirstPartPCollection, newSecondPartPCollection, allLetterLowerCase);

        // Step 5: Shuffle and group all counts that share the same lowercase word key
        PCollection<KV<String,Iterable<Long>>> groupPCollection = groupByKey(flattenPCollection);

        // Log each grouped KV<word, Iterable<count>>
        groupPCollection
                .apply("Log words", ParDo.of(new LogOutput<>()));


        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Merges three PCollections of KV<String, Long> into a single PCollection using PCollectionList and Flatten.
     */
    // PCollectionList bundles same-type PCollections so Flatten can merge them into one
    static PCollection<KV<String, Long>> mergePCollections(PCollection<KV<String, Long>> input1, PCollection<KV<String, Long>> input2, PCollection<KV<String, Long>> input3) {
        return PCollectionList.of(input1).and(input2).and(input3).apply(Flatten.pCollections());
    }

    /*
     * Counts how many times each distinct word appears in the input PCollection.
     * Input:  PCollection<String> (e.g., "the", "king", "the")
     * Output: PCollection<KV<String, Long>> (e.g., KV("the", 2), KV("king", 1))
     */
    // Count.perElement() counts occurrences of each distinct element and outputs KV<Element, Long>
    static PCollection<KV<String,Long>> countPerElement(PCollection<String> input) {
        return input.apply(Count.perElement());
    }

    /*
     * Converts each KV's String key to lowercase while keeping its Long count unchanged.
     * Input:  PCollection<KV<String, Long>> (e.g., KV("KING", 2))
     * Output: PCollection<KV<String, Long>> (e.g., KV("king", 2))
     */
    // TypeDescriptors.kvs(...) supplies runtime generic types lost to Java type erasure for lambda expressions
    static PCollection<KV<String, Long>> convertPCollectionToLowerCase(PCollection<KV<String, Long>> input) {
        return input.apply(MapElements.into(TypeDescriptors.kvs(TypeDescriptors.strings(), TypeDescriptors.longs()))
                .via(word -> KV.of(word.getKey().toLowerCase(), word.getValue())));
    }


    /*
     * Splits a PCollection of words into 3 partitions by letter case.
     * Output index: 0 = all uppercase, 1 = first letter uppercase, 2 = all lowercase.
     */
    // Partition splits one PCollection into a fixed number of PCollections (0 = all caps, 1 = capitalized, 2 = lowercase)
    static PCollectionList<String> partitionPCollectionByCase(PCollection<String> input) {
        return input
                .apply(Partition.of(3,
                        (word, numPartitions) -> {
                            if (word.equals(word.toUpperCase())) {
                                return 0;
                            } else if (Character.isUpperCase(word.charAt(0))) {
                                return 1;
                            } else {
                                return 2;
                            }
                        }));
    }

    /*
     * Groups all Long counts sharing the same lowercase String word key.
     * Input:  PCollection<KV<String, Long>> (e.g., KV("king", 1), KV("king", 2))
     * Output: PCollection<KV<String, Iterable<Long>>> (e.g., KV("king", [1, 2]))
     */
    // GroupByKey collects all Long counts that share the same lowercase word key into an Iterable
    static PCollection<KV<String,Iterable<Long>>> groupByKey(PCollection<KV<String, Long>> input) {
        return input.apply(GroupByKey.create());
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