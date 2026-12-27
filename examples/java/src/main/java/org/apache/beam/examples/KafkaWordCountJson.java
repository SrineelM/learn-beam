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
//   name: KafkaWordCountJson
//   description: Read CountWords dataset (CountWords.json) from Kafka to count words
//   multifile: false
//   context_line: 67
//   categories:
//     - Emulated Data Source
//     - IO
//     - Quickstart
//   complexity: MEDIUM
//   tags:
//     - strings
//     - emulator
//   emulators:
//      - type: kafka
//        topic:
//          id: CountWords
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
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Count;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.LongDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/*
 * Purpose: Reads 5 records from a Kafka topic backed by a JSON dataset, splits lines into words,
 * counts occurrences of each word, and writes formatted counts to text files. Beginners learn how
 * KafkaIO integrates with Values, ParDo, Count.perElement(), MapElements, and TextIO.
 *
 * Apache Beam concepts used in this example:
 * 1. KafkaIO.read() (Bounded via withMaxNumRecords):
 *    Consumes KV<Long, String> records from a Kafka partition starting at the earliest offset and
 *    strips metadata via withoutMetadata().
 * 2. Values.create():
 *    Discards Kafka keys and extracts only the text value strings.
 * 3. DoFn & ParDo:
 *    Tokenizes each text line into individual non-empty words using a Unicode letter regex.
 * 4. Count.perElement():
 *    Aggregates word occurrences into KV<String, Long> pairs.
 * 5. MapElements & SimpleFunction:
 *    Prints and formats each KV<word, count> pair into a "word: count" String.
 * 6. TextIO.write():
 *    Writes the formatted results to sharded output files prefixed "word-counts".
 */
public class KafkaWordCountJson {
  static final String TOKENIZER_PATTERN = "[^\\p{L}]+"; // Java pattern for letters

  /* CLI options interface allowing override of the Kafka bootstrap server host. */
  public interface KafkaStreamingOptions extends PipelineOptions {
    /**
     * By default, this example uses Playground's Kafka server. Set this option to different value
     * to use your own Kafka server.
     */
    @Description("Kafka server host")
    @Default.String("kafka_server:9092")
    String getKafkaHost();

    void setKafkaHost(String value);
  }

  /* Entry point: reads Kafka records, tokenizes words, counts them, prints and writes output. */
  public static void main(String[] args) {
    // Parse CLI flags and validate against KafkaStreamingOptions (e.g. --kafkaHost=...).
    KafkaStreamingOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(KafkaStreamingOptions.class);
    final Pipeline p = Pipeline.create(options);

    // Start consuming from the earliest offset when no consumer group offset is committed.
    final Map<String, Object> consumerConfig = new HashMap<>();
    consumerConfig.put("auto.offset.reset", "earliest");

    // KafkaIO.read() produces KV<Long, String> records; withMaxNumRecords(5) makes it bounded.
    p.apply(
            KafkaIO.<Long, String>read()
                .withBootstrapServers(
                    options.getKafkaHost()) // Set KafkaHost pipeline option to redefine
                // default value (valid for Playground environment)
                .withTopicPartitions(
                    Collections.singletonList(
                        new TopicPartition(
                            "CountWords", 0))) // Kafka topic is preloaded in Playground environment
                .withKeyDeserializer(LongDeserializer.class)
                .withValueDeserializer(StringDeserializer.class)
                .withConsumerConfigUpdates(consumerConfig)
                .withMaxNumRecords(5)
                // Strip Kafka metadata so the output is plain KV<Long, String>.
                .withoutMetadata())
        // Keep only the message values (lines of text), discarding the Long keys.
        .apply(Values.create())
        .apply(
            "ExtractWords",
            ParDo.of(
                new DoFn<String, String>() {
                  @ProcessElement
                  public void processElement(
                      @Element String element, OutputReceiver<String> receiver) {
                    // Split each line into non-empty words and emit one word per output call.
                    for (String word : element.split(TOKENIZER_PATTERN, 0)) {
                      if (!word.isEmpty()) {
                        receiver.output(word);
                      }
                    }
                  }
                }))
        // Count occurrences of each distinct word, producing PCollection<KV<String, Long>>.
        .apply(Count.perElement())
        .apply(
            "FormatResults",
            // SimpleFunction preserves generic types so MapElements doesn't need explicit TypeDescriptors.
            MapElements.via(
                new SimpleFunction<KV<String, Long>, String>() {
                  @Override
                  public String apply(KV<String, Long> input) {
                    System.out.printf("key: %s, value: %d%n", input.getKey(), input.getValue());
                    return input.getKey() + ": " + input.getValue();
                  }
                }))
        // Write formatted "word: count" lines to sharded output files prefixed "word-counts".
        .apply(TextIO.write().to("word-counts"));

    // Block until the pipeline finishes executing.
    p.run().waitUntilFinish();
  }
}
