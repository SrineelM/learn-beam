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
package org.apache.beam.examples.complete.cdap.hubspot.transforms;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.plugin.hubspot.sink.batch.HubspotBatchSink;
import io.cdap.plugin.hubspot.sink.batch.SinkHubspotConfig;
import java.util.Map;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.hadoop.io.NullWritable;

/** Different output transformations over the processed data in the pipeline. */
/*
 * Purpose:
 * Factory helper that builds a reusable CdapIO.Write PTransform for CDAP's HubspotBatchSink.
 * Beginners learn how ConfigWrapper and locksDirPath configure a distributed Beam sink transform.
 *
 * Apache Beam concepts used in this file:
 * 1. CdapIO.Write (bounded batch sink):
 *    Wraps HubspotBatchSink as a PTransform consuming KV<NullWritable, String> records.
 * 2. ConfigWrapper:
 *    Populates CDAP's SinkHubspotConfig from a raw parameter map.
 * 3. External synchronization (locksDirPath):
 *    Coordinates parallel Hadoop-style sink tasks via lock files in a shared directory.
 */
public class FormatOutputTransform {

  /**
   * Configures Cdap Hubspot Write transform.
   *
   * @param pluginConfigParams Cdap Hubspot plugin config parameters
   * @return configured Write transform to Cdap Hubspot
   */
  /*
   * Builds a bounded CdapIO.Write PTransform for HubspotBatchSink.
   * Input: plugin config parameter map and shared locksDirPath string.
   * Output: configured CdapIO.Write<NullWritable, String> PTransform.
   */
  public static CdapIO.Write<NullWritable, String> writeToCdapHubspot(
      Map<String, Object> pluginConfigParams, String locksDirPath) {
    // Build CDAP's SinkHubspotConfig from the parameter map via ConfigWrapper.
    final PluginConfig pluginConfig =
        new ConfigWrapper<>(SinkHubspotConfig.class).withParams(pluginConfigParams).build();

    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Build a bounded (batch) CdapIO.Write PTransform wrapping HubspotBatchSink.
    // locksDirPath enables Hadoop External Synchronization across parallel workers.
    return CdapIO.<NullWritable, String>write()
        .withCdapPluginClass(HubspotBatchSink.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(NullWritable.class)
        .withValueClass(String.class)
        .withLocksDirPath(locksDirPath);
  }
}
