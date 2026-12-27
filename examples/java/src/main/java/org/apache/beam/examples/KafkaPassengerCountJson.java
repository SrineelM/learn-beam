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
//   name: KafkaPassengerCountJson
//   description: Read NYC Taxi dataset from Kafka server to count passengers for each vendor
//   multifile: false
//   default_example: false
//   context_line: 81
//   categories:
//     - Emulated Data Source
//     - IO
//   complexity: BASIC
//   tags:
//     - strings
//     - emulator
//   emulators:
//      - type: kafka
//        topic:
//          id: NYCTaxi1000_simple
//          source_dataset: NYCTaxi1000_simpleJson
//   datasets:
//      NYCTaxi1000_simpleJson:
//          location: local
//          format: json

import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/*
 * Purpose: Reads a bounded subset of NYC Taxi JSON messages from Kafka, parses VendorID and
 * passenger_count, and sums total passengers per vendor. Beginners learn how to read Kafka topics
 * with KafkaIO, deserialize JSON payloads in a DoFn, and aggregate per key using Combine.perKey.
 *
 * Apache Beam concepts used in this example:
 * 1. KafkaIO.read() (Bounded via withMaxNumRecords):
 *    Reads Kafka topic partitions as KV<String, String>, strips metadata via withoutMetadata(),
 *    and stops after 998 records so the pipeline terminates as a batch job.
 * 2. Values.create():
 *    Extracts only the JSON value strings from KV<key, value> pairs.
 * 3. DoFn & ParDo:
 *    Parses JSON payloads with Jackson into a DTO and emits KV<vendorId, passengerCount>.
 * 4. Combine.perKey(Sum.ofIntegers()):
 *    Sums passenger counts efficiently for each distinct VendorID key.
 * 5. PipelineOptions:
 *    Defines --kafkaHost so callers can override the default Kafka bootstrap server.
 */
public class KafkaPassengerCountJson {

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

  /* Entry point: reads JSON messages from Kafka, sums passengers per vendor, and prints totals. */
  public static void main(String[] args) {
    // Parse CLI flags and validate against KafkaStreamingOptions (e.g. --kafkaHost=...).
    KafkaStreamingOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(KafkaStreamingOptions.class);
    final Pipeline p = Pipeline.create(options);

    // Tell Kafka consumers to start from the earliest available offset when no offset is committed.
    Map<String, Object> consumerConfig = new HashMap<>();
    consumerConfig.put("auto.offset.reset", "earliest");
    ObjectMapper om = new ObjectMapper();

    // KafkaIO.read() creates an unbounded source unless bounded with withMaxNumRecords(...).
    p.apply(
            "ReadFromKafka",
            KafkaIO.<String, String>read()
                .withBootstrapServers(
                    options.getKafkaHost()) // Set KafkaHost pipeline option to redefine
                // default value (valid for Playground environment)
                // NYCTaxi1000_simple is a small subset of NYC Taxi dataset with VendorID and
                // passenger_count fields
                .withTopicPartitions(
                    Collections.singletonList(
                        new TopicPartition(
                            "NYCTaxi1000_simple",
                            0))) // Kafka topic is preloaded in Playground environment
                .withKeyDeserializer(StringDeserializer.class)
                .withValueDeserializer(StringDeserializer.class)
                .withConsumerConfigUpdates(consumerConfig)
                // Stops reading after 998 records so this pipeline runs as a bounded batch job.
                .withMaxNumRecords(998)
                // Drops Kafka metadata (headers/offset/partition), returning plain KV<key, value>.
                .withoutMetadata())
        // Extract only the JSON value strings from KV<String, String>.
        .apply("CreateValues", Values.create())
        .apply(
            "ExtractData",
            ParDo.of(
                new DoFn<String, KV<Integer, Integer>>() {
                  @ProcessElement
                  public void processElement(
                      @Element String element, OutputReceiver<KV<Integer, Integer>> receiver)
                      throws JsonProcessingException {
                    // Deserialize each JSON message into a DTO and emit KV<VendorID, passenger_count>.
                    final VendorToPassengerDTO result =
                        om.readValue(element, new TypeReference<VendorToPassengerDTO>() {});
                    receiver.output(
                        KV.of(result.getVendorIdField(), result.getPassengerCountField()));
                  }
                }))
        // Sum passenger counts for each VendorID key across all records.
        .apply(
            "Sum passengers per vendor",
            Combine.<Integer, Integer, Integer>perKey(Sum.ofIntegers()))
        .apply(
            "FormatResults",
            ParDo.of(
                new DoFn<KV<Integer, Integer>, KV<Integer, Integer>>() {
                  @ProcessElement
                  public void processElement(
                      OutputReceiver<KV<Integer, Integer>> out,
                      @Element KV<Integer, Integer> element) {
                    System.out.printf(
                        "Vendor: %s, Passengers: %s%n", element.getKey(), element.getValue());
                    out.output(element);
                  }
                }));
    // Wait until the bounded Kafka read and all downstream transforms finish.
    p.run().waitUntilFinish();
  }
}

/* Data transfer object mapping JSON keys ("VendorID", "passenger_count") via Jackson @JsonSetter. */
class VendorToPassengerDTO {
  private Integer passengerCountField;
  private Integer vendorIdField;

  public VendorToPassengerDTO(Integer passengerCount, Integer vendorId) {

    this.passengerCountField = passengerCount;
    this.vendorIdField = vendorId;
  }

  public VendorToPassengerDTO() {

    super();
    this.passengerCountField = 0;
    this.vendorIdField = 0;
  }

  public Integer getVendorIdField() {

    return this.vendorIdField;
  }

  public Integer getPassengerCountField() {

    return this.passengerCountField;
  }

  @JsonSetter("VendorID")
  public void setVendorIdField(Integer vendorId) {
    this.vendorIdField = vendorId;
  }

  @JsonSetter("passenger_count")
  public void setPassengerCountField(Integer passengerCount) {
    this.passengerCountField = passengerCount;
  }
}
