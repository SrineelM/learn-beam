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
package org.apache.beam.examples.complete.kafkatopubsub;

/** Constant variables that are used across the template's parts. */
/*
 * Purpose:
 * Centralizes string keys used to extract Kafka credentials and SSL settings from HashiCorp Vault responses.
 * Beginners learn how pipeline templates keep shared configuration constants in a dedicated class.
 *
 * concepts used in this file:
 * 1. Externalized configuration constants:
 *    Shared keys keep Vault parsing and KafkaIO setup consistent across pipeline packages.
 */
public class KafkaPubsubConstants {

  /* Config keywords */
  // Keys used when reading Kafka SASL/SCRAM credentials and SSL settings from Vault responses.
  public static final String KAFKA_CREDENTIALS = "kafka";
  public static final String SSL_CREDENTIALS = "ssl";
  public static final String USERNAME = "username";
  public static final String PASSWORD = "password";
  public static final String BUCKET = "bucket";
}
