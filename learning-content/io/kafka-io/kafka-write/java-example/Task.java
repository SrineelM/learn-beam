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
//   name: kafka-write
//   description: KafkaIO write example
//   multifile: false
//   default_example: false
//   context_line: 45
//   categories:
//     - IO
//   complexity: ADVANCED

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/*
 * Purpose: Creates a small in-memory PCollection of strings and writes those values
 * directly to a Kafka topic using KafkaIO.write().values().
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineOptions:
 *    Builds the execution graph and configures the runner from CLI arguments.
 * 2. Create.of():
 *    Creates a bounded PCollection<String> from hardcoded values ("Hello", "KafkaIO").
 * 3. KafkaIO.write().values():
 *    Publishes value-only elements to a Kafka topic using the specified Kafka serializers.
 * 4. Lazy execution:
 *    pipeline.run().waitUntilFinish() executes the DAG and blocks until all messages are written.
 */
public class Task {
    /*
     * Builds a bounded PCollection of two strings, configures KafkaIO.write() with String serializers
     * targeting "my-topic" on "kafka_server:9092", and runs the pipeline.
     */
    public static void main(String[] args) {

        // Build PipelineOptions from CLI args and initialize the Pipeline DAG.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Create.of() creates an immutable, bounded PCollection from in-memory Strings.
        PCollection<String> input = pipeline.apply(Create.of("Hello", "KafkaIO"));

        Properties producerProps = new Properties();
        producerProps.setProperty("bootstrap.servers", "kafka_server:9092");
        producerProps.setProperty("key.serializer", StringSerializer.class.getName());
        producerProps.setProperty("value.serializer", ByteArraySerializer.class.getName());

        // This pipeline is an example of how you can use Apache Beam's KafkaIO to write data to a Kafka topic.
        // Make sure your Kafka server is accessible and running, and the topic exists.
        // .values() adapts the KafkaIO sink to accept PCollection<String> (values only) instead of KV<String, String>.
        input.apply(KafkaIO.<String, String>write()
                .withBootstrapServers("kafka_server:9092")
                .withTopic("my-topic")
                .withKeySerializer(StringSerializer.class)
                .withValueSerializer(StringSerializer.class)
                .withProducerConfigUpdates(new HashMap<>()).values());

        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until done.
        pipeline.run().waitUntilFinish();
    }
}