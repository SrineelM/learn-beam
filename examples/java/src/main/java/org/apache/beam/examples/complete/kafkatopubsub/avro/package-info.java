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

/*
 * Purpose:
 * Package containing the sample Avro POJO and Confluent Kafka Avro deserializer for KafkaToPubsub.
 * Beginners learn how typed Avro schemas and custom deserializers are organized for KafkaIO pipelines.
 *
 * concepts used in this file:
 * 1. AvroCoder and @DefaultCoder:
 *    Used by AvroDataClass to serialize typed records across Beam workers and into Pub/Sub.
 * 2. Kafka Deserializer:
 *    Used by AvroDataClassKafkaAvroDeserializer to decode incoming Kafka message bytes.
 */
/** Kafka to Pubsub template. */
package org.apache.beam.examples.complete.kafkatopubsub.avro;
// Sample Avro schema POJO (with AvroCoder) and Confluent Kafka Avro deserializer for typed streaming reads.
