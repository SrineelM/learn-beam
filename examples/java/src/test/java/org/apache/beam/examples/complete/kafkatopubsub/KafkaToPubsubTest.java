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

import static org.apache.beam.examples.complete.kafkatopubsub.KafkaPubsubConstants.PASSWORD;
import static org.apache.beam.examples.complete.kafkatopubsub.KafkaPubsubConstants.USERNAME;
import static org.apache.beam.examples.complete.kafkatopubsub.kafka.consumer.Utils.getKafkaCredentialsFromVault;

import java.util.HashMap;
import java.util.Map;
import org.apache.beam.examples.complete.kafkatopubsub.kafka.consumer.Utils;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.security.scram.internals.ScramMechanism;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test of KafkaToPubsub. */
/*
 * Purpose: Unit tests Kafka SASL/SCRAM configuration and Vault credential error handling.
 * Beginners learn that pure helper logic in Beam projects is tested with standard JUnit assertions.
 *
 * Apache Beam concepts used in this file:
 * 1. Decoupled Helper Testing:
 *    Tests KafkaToPubsub's utility methods (configureKafka, getKafkaCredentialsFromVault) without a Pipeline.
 * 2. Safe Error Handling:
 *    Verifies missing credentials or invalid Vault URLs return empty maps instead of crashing.
 */
@RunWith(JUnit4.class)
public class KafkaToPubsubTest {

  /** Tests configureKafka() with a null input properties. */
  @Test
  public void testConfigureKafkaNullProps() {
    // Pure unit test: no TestPipeline needed when validating helper configuration logic.
    Map<String, Object> config = Utils.configureKafka(null);
    Assert.assertEquals(new HashMap<>(), config);
  }

  /** Tests configureKafka() without a Password in input properties. */
  @Test
  public void testConfigureKafkaNoPassword() {
    Map<String, String> props = new HashMap<>();
    props.put(USERNAME, "username");
    Map<String, Object> config = Utils.configureKafka(props);
    Assert.assertEquals(new HashMap<>(), config);
  }

  /** Tests configureKafka() without a Username in input properties. */
  @Test
  public void testConfigureKafkaNoUsername() {
    Map<String, String> props = new HashMap<>();
    props.put(PASSWORD, "password");
    Map<String, Object> config = Utils.configureKafka(props);
    Assert.assertEquals(new HashMap<>(), config);
  }

  /** Tests configureKafka() with an appropriate input properties. */
  @Test
  public void testConfigureKafka() {
    Map<String, String> props = new HashMap<>();
    props.put(USERNAME, "username");
    props.put(PASSWORD, "password");

    Map<String, Object> expectedConfig = new HashMap<>();
    expectedConfig.put(SaslConfigs.SASL_MECHANISM, ScramMechanism.SCRAM_SHA_512.mechanismName());
    expectedConfig.put(
        SaslConfigs.SASL_JAAS_CONFIG,
        String.format(
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
                + "username=\"%s\" password=\"%s\";",
            props.get(USERNAME), props.get(PASSWORD)));

    // Verify SCRAM-SHA-512 JAAS config is built correctly when both username and password exist.
    Map<String, Object> config = Utils.configureKafka(props);
    Assert.assertEquals(expectedConfig, config);
  }

  /** Tests getKafkaCredentialsFromVault() with an invalid url. */
  @Test
  public void testGetKafkaCredentialsFromVaultInvalidUrl() {
    // Confirm Vault lookup fails gracefully by returning an empty map for unreachable/invalid URLs.
    Map<String, Map<String, String>> credentials =
        getKafkaCredentialsFromVault("some-url", "some-token");
    Assert.assertEquals(new HashMap<>(), credentials);
  }
}
