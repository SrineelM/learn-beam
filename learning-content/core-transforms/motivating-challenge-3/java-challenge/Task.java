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
//   name: CoreTransformsChallenge3
//   description: Core Transforms third motivating challenge.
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
import org.apache.beam.sdk.values.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.transforms.Flatten;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/*
 * Purpose:
 * Provides a starter challenge for finding uppercase "I*" words in King Lear that also appear in lowercase.
 * Beginners practice composite PTransforms, TupleTag/PCollectionTuple multi-outputs, and side inputs via PCollectionView.
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read(), FlatMapElements, and Filter:
 *    Reads lines from a file, splits each line into words, and removes empty tokens.
 * 2. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Samples 100 words globally and flattens the resulting Iterable back into individual elements.
 * 3. PTransform (Composite Transform):
 *    CountWords subclasses PTransform<PCollection<String>, PCollection<String>> to encapsulate reusable logic.
 * 4. TupleTag and PCollectionTuple:
 *    Tags and groups multiple output PCollections produced from a single ParDo transform.
 * 5. PCollectionView (Side Input):
 *    Represents a read-only materialized view (here List<String>) passed alongside the main input of a ParDo.
 * 6. ParDo and DoFn:
 *    Executes custom element-wise logic for filtering, branching, and logging.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the challenge pipeline: reads and samples King Lear words, extracts distinct "i*" words,
     * splits uppercase vs lowercase via PCollectionTuple, builds a side input view, checks overlap, and logs matches.
     */
    public static void main(String[] args) {

        // Parse command-line arguments and create the Pipeline graph
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Read lines from GCS, split into Unicode-letter words, and drop empty strings
        PCollection<String> input = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/shakespeare/kinglear.txt"))
                .apply(FlatMapElements.into(TypeDescriptors.strings()).via((String line) -> Arrays.asList(line.split("[^\\p{L}]+"))))
                .apply(Filter.by((String word) -> !word.isEmpty()));

        // Sample 100 words globally to keep execution fast and output readable
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);

        // Flatten the sampled Iterable<String> back into individual String elements
        PCollection<String> limitedPCollection = input.apply(sample).apply(Flatten.iterables());

        // Apply the composite PTransform to keep distinct words starting with "i" (case-insensitive)
        PCollection<String> countWords = limitedPCollection.apply(new CountWords());

        // Anonymous subclasses ({}) preserve generic type info at runtime despite Java type erasure
        TupleTag<String> wordWithUpperCase = new TupleTag<String>() {
        };
        TupleTag<String> wordWithLowerCase = new TupleTag<String>() {
        };

        // Branch the words into two tagged output PCollections: uppercase "I*" vs lowercase "i*"
        PCollectionTuple pCollectionTuple = createPCollectionTuple(countWords, wordWithUpperCase, wordWithLowerCase);

        // Retrieve the uppercase words PCollection by its TupleTag
        PCollection<String> upperCaseWords = pCollectionTuple.get(wordWithUpperCase);

        // Materialize the lowercase words as a side input view
        PCollectionView<List<String>> lowerCaseWordsView = createView(pCollectionTuple.get(wordWithLowerCase));

        // Emit uppercase words whose lowercase form appears in the side input, then log them
        checkExistUpperWordsInLowerCaseView(upperCaseWords, lowerCaseWordsView).apply(ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Placeholder composite PTransform to keep distinct words starting with "i" (case-insensitive).
     */
    // TODO: Implement expand() as a composite PTransform that keeps distinct words starting with "i" (case-insensitive)
    //       using WordsStartWith, Count.perElement(), and MapElements to extract each KV key
    static class CountWords extends PTransform<PCollection<String>, PCollection<String>> {
        @Override
        public PCollection<String> expand(PCollection<String> input) {
            return input;
        }
    }

    /*
     * Placeholder DoFn that filters words starting with a given letter (case-insensitive).
     */
    // TODO: Emit the word if it starts with `letter` (case-insensitive)
    static class WordsStartWith extends DoFn<String, String> {
        String letter;

        WordsStartWith(String letter) {
            this.letter = letter;
        }

        @ProcessElement
        public void processElement(ProcessContext c) {

        }
    }

    /*
     * Placeholder for checking each uppercase word against the lowercase side input List.
     */
    // TODO: Attach `lowerCaseWordsView` as a side input via .withSideInputs(...) and output each uppercase word
    //       whose lowercase form exists in the side input list
    static PCollection<String> checkExistUpperWordsInLowerCaseView(PCollection<String> upperCaseWords, PCollectionView<List<String>> lowerCaseWordsView) {
        return upperCaseWords;
    }

    /*
     * Placeholder for materializing a PCollection<String> as a PCollectionView<List<String>> side input.
     */
    // TODO: Materialize `input` as a List PCollectionView using View.asList()
    static PCollectionView<List<String>> createView(PCollection<String> input) {
        return null;
    }

    /*
     * Placeholder for splitting words into two tagged output PCollections using MultiOutputReceiver.
     */
    // TODO: Use ParDo with MultiOutputReceiver and .withOutputTags(...) to split words starting with "I"
    //       into wordWithUpperCase and the rest into wordWithLowerCase
    static PCollectionTuple createPCollectionTuple(PCollection<String> wordsWithStartS, TupleTag<String> wordWithUpperCase, TupleTag<String> wordWithLowerCase) {
        return PCollectionTuple.of(wordWithUpperCase, wordsWithStartS).and(wordWithLowerCase, wordsWithStartS);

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