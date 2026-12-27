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
//   name: CoreTransformsSolution3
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
 * Shows the complete solution to Core Transforms Challenge 3, finding uppercase "I*" words that also exist in lowercase.
 * Beginners learn composite PTransforms, multi-output ParDo with TupleTag/PCollectionTuple, and side inputs via View.asList().
 *
 * Apache Beam concepts used in this example:
 * 1. TextIO.read(), FlatMapElements, and Filter:
 *    Reads lines from a file, splits each line into words, and removes empty tokens.
 * 2. Sample.fixedSizeGlobally and Flatten.iterables():
 *    Selects a 100-word global sample and flattens the resulting Iterable back into individual elements.
 * 3. Composite PTransform (CountWords):
 *    Bundles WordsStartWith, Count.perElement(), and MapElements into a reusable transform.
 * 4. TupleTag, PCollectionTuple, and MultiOutputReceiver:
 *    Splits a single ParDo input into two distinct tagged output PCollections in one pass.
 * 5. Side Input (View.asList() and PCollectionView):
 *    Materializes the lowercase words as an immutable List broadcast to workers for lookup in processElement().
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Builds and runs the solution pipeline: reads and samples King Lear words, deduplicates "i*" words,
     * branches by case via PCollectionTuple, builds a side input List, outputs matches, and logs them.
     */
    public static void main(String[] args) {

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

        // Filter to words starting with "i"/"I" and deduplicate using the composite PTransform
        PCollection<String> countWords = limitedPCollection.apply(new CountWords());

        // Anonymous subclasses ({}) preserve generic type info at runtime despite Java type erasure
        TupleTag<String> wordWithUpperCase = new TupleTag<String>() {
        };
        TupleTag<String> wordWithLowerCase = new TupleTag<String>() {
        };

        // Route words starting with "I" to wordWithUpperCase and others to wordWithLowerCase
        PCollectionTuple pCollectionTuple = createPCollectionTuple(countWords, wordWithUpperCase, wordWithLowerCase);

        // Extract the uppercase branch from the PCollectionTuple
        PCollection<String> upperCaseWords = pCollectionTuple.get(wordWithUpperCase);

        // Convert the lowercase branch into a side input view readable by all workers
        PCollectionView<List<String>> lowerCaseWordsView = createView(pCollectionTuple.get(wordWithLowerCase));

        // Emit uppercase words that also appear in lowercase, then log them
        checkExistUpperWordsInLowerCaseView(upperCaseWords,lowerCaseWordsView).apply(ParDo.of(new LogOutput<>()));

        // Execute the pipeline graph (lazy evaluation runs here)
        pipeline.run();
    }

    /*
     * Composite PTransform that filters words starting with "i" (case-insensitive) and deduplicates them.
     * Input:  PCollection<String> (e.g., "In", "is", "in", "king")
     * Output: PCollection<String> (e.g., "In", "is", "in")
     */
    // Composite PTransform encapsulating filtering and deduplicating words that start with "i"
    static class CountWords extends PTransform<PCollection<String>, PCollection<String>> {
        @Override
        public PCollection<String> expand(PCollection<String> input) {
            PCollection<String> wordsStartWithS = input.apply(
                    ParDo.of(new WordsStartWith("i")));

            // Count.perElement() deduplicates words; MapElements extracts just the key (word)
            return wordsStartWithS.apply(Count.perElement())
                    .apply(MapElements.into(TypeDescriptors.strings()).via(KV::getKey));
        }
    }

    /*
     * DoFn that emits only words beginning with the configured letter (case-insensitive).
     */
    // DoFn that filters elements by case-insensitive starting letter
    static class WordsStartWith extends DoFn<String, String> {
        String letter;

        WordsStartWith(String letter) {
            this.letter = letter;
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            if (c.element().toLowerCase().startsWith(letter)) {
                c.output(c.element());
            }
        }
    }

    /*
     * Emits each uppercase word whose lowercase form is present in the side input list.
     */
    // Reads the side input list inside processElement() to check if each uppercase word also exists in lowercase
    static PCollection<String> checkExistUpperWordsInLowerCaseView(PCollection<String> upperCaseWords, PCollectionView<List<String>> lowerCaseWordsView) {
        return upperCaseWords.apply(ParDo.of(new DoFn<String, String>() {
            @ProcessElement
            public void processElement(@Element String word, OutputReceiver<String> out, ProcessContext context) {
                List<String> upperCaseWords = context.sideInput(lowerCaseWordsView);
                if (upperCaseWords.contains(word.toLowerCase())) {
                    out.output(word);
                }
            }
        }).withSideInputs(lowerCaseWordsView));
    }

    /*
     * Materializes a PCollection<String> as a List side input using View.asList().
     */
    // View.asList() materializes a PCollection into an immutable List side input
    static PCollectionView<List<String>> createView(PCollection<String> input) {
        return input.apply(View.asList());
    }

    /*
     * Splits input words into two tagged output PCollections: uppercase "I*" vs lowercase "i*".
     */
    // MultiOutputReceiver routes each word to either the main tag (uppercase "I") or additional tag (lowercase)
    static PCollectionTuple createPCollectionTuple(PCollection<String> wordsWithStartS, TupleTag<String> wordWithUpperCase, TupleTag<String> wordWithLowerCase) {
        return wordsWithStartS.apply(ParDo.of(new DoFn<String, String>() {
            @ProcessElement
            public void processElement(@Element String word, MultiOutputReceiver out) {
                if (word.startsWith("I")) {
                    out.get(wordWithUpperCase).output(word);
                } else {
                    out.get(wordWithLowerCase).output(word);
                }
            }

        }).withOutputTags(wordWithUpperCase, TupleTagList.of(wordWithLowerCase)));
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