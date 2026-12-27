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
package org.apache.beam.examples;

// beam-playground:
//   name: kafka-read
//   description: Kafka read example
//   multifile: false
//   context_line: 66
//   categories:
//     - Filtering
//     - Options
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - filter
//     - strings
//     - emulator
//   emulators:
//      - type: kafka
//        topic:
//          id: dataset
//          source_dataset: CountWordsJson
//   datasets:
//     CountWordsJson:
//       location: local
//       format: json

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/*
 * Purpose: Reads 5 JSON/text records from a Kafka topic partition, splits them into words,
 * counts occurrences per word, prints each count, and writes results to text files.
 *
 * Apache Beam concepts used in this example:
 * 1. KafkaIO.read():
 *    Reads KV<key, value> records from a Kafka topic partition; withMaxNumRecords(5) bounds the stream.
 * 2. Values.create():
 *    Extracts only the message values from a PCollection<KV<Long, String>>, discarding keys.
 * 3. ParDo & DoFn:
 *    Tokenizes each message string into zero or more non-empty word elements.
 * 4. Count.perElement():
 *    Groups identical words across the PCollection and counts occurrences into KV<String, Long>.
 * 5. MapElements & SimpleFunction:
 *    Formats each KV<String, Long> into a "word: count" String (1-to-1 transform).
 * 6. TextIO.write():
 *    Writes the formatted word counts to sharded output files prefixed with "word-counts".
 */
public class KafkaWordCountJson {
    static final String TOKENIZER_PATTERN = "[^\\p{L}]+"; // Java pattern for letters

    /*
     * Configures KafkaIO to read up to 5 records from partition 0 of "dataset", counts words,
     * formats the counts as "word: count" lines, writes them via TextIO, and waits for completion.
     */
    public static void main(String[] args) {
        // Create default PipelineOptions and construct the Pipeline execution graph.
        final PipelineOptions options = PipelineOptionsFactory.create();
        final Pipeline p = Pipeline.create(options);

        // Start reading from the earliest offset when no committed consumer offset exists.
        final Map<String, Object> consumerConfig = new HashMap<>();
        consumerConfig.put("auto.offset.reset", "earliest");

        // KafkaIO.read() creates a source of KV<Long, String> records from the specified Kafka topic partition.
        p.apply(
                        KafkaIO.<Long, String>read()
                                .withBootstrapServers(
                                        "kafka_server:9092") // The argument is hardcoded to a predefined value. Do not
                                // change it manually. It's replaced to the correct Kafka cluster address when code
                                // starts in backend.
                                .withTopicPartitions(
                                        Collections.singletonList(
                                                new TopicPartition(
                                                        "dataset",
                                                        0))) // The argument is hardcoded to a predefined value. Do not
                                // change it manually. It's replaced to the correct topic name when code starts in
                                // backend.
                                .withKeyDeserializer(LongDeserializer.class)
                                .withValueDeserializer(StringDeserializer.class)
                                .withConsumerConfigUpdates(consumerConfig)
                                // Bound the stream to 5 records so this batch-style example finishes on its own.
                                .withMaxNumRecords(5)
                                // Drop KafkaRecord metadata wrappers so downstream receives plain KV<Long, String>.
                                .withoutMetadata())
                // Values.create() discards the Kafka key and keeps only the String message values.
                .apply(Values.create())
                // ParDo splits each message into non-empty words (0, 1, or many outputs per input element).
                .apply(
                        "ExtractWords",
                        ParDo.of(
                                new DoFn<String, String>() {
                                    @ProcessElement
                                    public void processElement(ProcessContext c) {
                                        for (String word : c.element().split(TOKENIZER_PATTERN, 0)) {
                                            if (!word.isEmpty()) {
                                                c.output(word);
                                            }
                                        }
                                    }
                                }))
                // Count.perElement() groups identical words and outputs KV<word, count>.
                .apply(Count.perElement())
                // MapElements applies a 1-to-1 transformation to format each KV pair as a display string.
                .apply(
                        "FormatResults",
                        MapElements.via(
                                new SimpleFunction<KV<String, Long>, String>() {
                                    @Override
                                    public String apply(KV<String, Long> input) {
                                        System.out.printf("key: %s, value: %d%n", input.getKey(), input.getValue());
                                        return input.getKey() + ": " + input.getValue();
                                    }
                                }))
                // TextIO.write() saves the formatted counts to sharded files prefixed with "word-counts".
                .apply(TextIO.write().to("word-counts"));

        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until done.
        p.run().waitUntilFinish();
    }
}