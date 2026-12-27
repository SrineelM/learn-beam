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
//   name: co-group-by-key
//   description: CoGroupByKey example.
//   multifile: false
//   context_line: 52
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam
import static org.apache.beam.sdk.values.TypeDescriptors.kvs;
import static org.apache.beam.sdk.values.TypeDescriptors.strings;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TupleTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Joins two PCollections (fruits and countries) by their starting letter using CoGroupByKey and logs the combined records.
 * Beginners learn how to perform relational-style joins across multiple keyed PCollections in Apache Beam.
 *
 * Apache Beam concepts used in this example:
 *
 * 1. Pipeline, PipelineOptions & PipelineOptionsFactory:
 *    Builds the pipeline execution graph and parses command-line options.
 *
 * 2. PCollection & Create:
 *    Creates two bounded in-memory PCollections of Strings.
 *
 * 3. MapElements, KV<K, V> & TypeDescriptors.kvs():
 *    Keys each word by its first letter while providing runtime type metadata
 *    lost to Java lambda type erasure.
 *
 * 4. TupleTag & KeyedPCollectionTuple:
 *    Bundles multiple keyed PCollections that share the same key type, tagging
 *    each input so its values can be retrieved unambiguously after joining.
 *
 * 5. CoGroupByKey & CoGbkResult:
 *    Performs a shuffle-based join grouping all values for the same key across
 *    every input PCollection into a CoGbkResult.
 *
 * 6. ParDo, DoFn, @Element & OutputReceiver:
 *    Unpacks each joined CoGbkResult into a formatted WordsAlphabet string.
 *
 * 7. Pipeline.run():
 *    Triggers lazy execution of the pipeline graph.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);


    public static void main(String[] args) {
        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create two bounded PCollections to join by their starting letter.
        PCollection<String> fruits =
                pipeline.apply("Fruits",
                        Create.of("apple", "banana", "cherry")
                );

        PCollection<String> countries =
                pipeline.apply("Countries",
                        Create.of("australia", "brazil", "canada")
                );

        // Join fruits and countries by first letter and format each combined result.
        PCollection<String> output = applyTransform(fruits, countries);

        // ParDo logs each formatted WordsAlphabet string.
        output.apply(ParDo.of(new LogOutput<>()));

        // Lazy execution: nothing runs until pipeline.run() is invoked.
        pipeline.run();
    }

    /*
     * Joins fruits and countries by their first character using CoGroupByKey.
     *
     * Input: fruits = ["apple", "banana", "cherry"], countries = ["australia", "brazil", "canada"]
     * Output: ["WordsAlphabet{alphabet='a', fruit='apple', country='australia'}", ...]
     */
    static PCollection<String> applyTransform(
            PCollection<String> fruits, PCollection<String> countries) {

        // TupleTags uniquely identify each input PCollection inside the joined CoGbkResult
        TupleTag<String> fruitsTag = new TupleTag<>();
        TupleTag<String> countriesTag = new TupleTag<>();

        // Convert each word into KV<firstLetter, word>; kvs(...) provides runtime types for Java type erasure
        MapElements<String, KV<String, String>> mapToAlphabetKv =
                MapElements.into(kvs(strings(), strings()))
                        .via(word -> KV.of(word.substring(0, 1), word));

        PCollection<KV<String, String>> fruitsPColl = fruits.apply("Fruit to KV", mapToAlphabetKv);
        PCollection<KV<String, String>> countriesPColl = countries
                .apply("Country to KV", mapToAlphabetKv);

        // Bundle keyed PCollections sharing the same key type (String) for relational-style join
        return KeyedPCollectionTuple
                .of(fruitsTag, fruitsPColl)
                .and(countriesTag, countriesPColl)

                // CoGroupByKey joins both inputs by key into KV<String, CoGbkResult>
                .apply(CoGroupByKey.create())

                // ParDo unpacks each joined key's values using the same TupleTags
                .apply(ParDo.of(new DoFn<KV<String, CoGbkResult>, String>() {

                    @ProcessElement
                    public void processElement(
                            @Element KV<String, CoGbkResult> element, OutputReceiver<String> out) {

                        String alphabet = element.getKey();
                        CoGbkResult coGbkResult = element.getValue();

                        // getOnly() expects exactly one value per tag; use getAll() if multiple values can share a key
                        String fruit = coGbkResult.getOnly(fruitsTag);
                        String country = coGbkResult.getOnly(countriesTag);

                        out.output(new WordsAlphabet(alphabet, fruit, country).toString());
                    }

                }));
    }

    /*
     * Simple holder class representing a joined (alphabet, fruit, country) triple for logging.
     */
    static class WordsAlphabet {

        private String alphabet;
        private String fruit;
        private String country;

        public WordsAlphabet(String alphabet, String fruit, String country) {
            this.alphabet = alphabet;
            this.fruit = fruit;
            this.country = country;
        }

        @Override
        public String toString() {
            return "WordsAlphabet{" +
                    "alphabet='" + alphabet + '\'' +
                    ", fruit='" + fruit + '\'' +
                    ", country='" + country + '\'' +
                    '}';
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