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
 * Root package for the Kafka-to-Pub/Sub streaming pipeline template and its supporting subpackages.
 * Beginners learn how a production-style Beam template separates options, transforms, schemas, and I/O helpers.
 *
 * concepts used in this file:
 * 1. KafkaIO and PubsubIO:
 *    Unbounded streaming source and sink connectors bridged by this template package.
 */
/** Kafka to Pubsub template. */
package org.apache.beam.examples.complete.kafkatopubsub;
// Streams records from Apache Kafka (via KafkaIO) and publishes them to Google Cloud Pub/Sub (via PubsubIO).
