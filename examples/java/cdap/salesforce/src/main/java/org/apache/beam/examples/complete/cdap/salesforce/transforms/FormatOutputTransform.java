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
package org.apache.beam.examples.complete.cdap.salesforce.transforms;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.plugin.salesforce.plugin.sink.batch.CSVRecord;
import io.cdap.plugin.salesforce.plugin.sink.batch.SalesforceBatchSink;
import io.cdap.plugin.salesforce.plugin.sink.batch.SalesforceSinkConfig;
import java.util.Map;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.hadoop.io.NullWritable;

/*
 * Purpose:
 * Builds a reusable CdapIO.Write transform for batch writing CSVRecord elements to Salesforce.
 * Beginners learn how Beam wraps a CDAP sink plugin into a write PTransform with worker coordination.
 *
 * Apache Beam concepts used in this file:
 * 1. CdapIO.Write:
 *    A Beam I/O sink transform that delegates writing PCollection elements to a CDAP batch sink plugin.
 * 2. ConfigWrapper:
 *    Reflectively constructs CDAP's SalesforceSinkConfig from a generic Map<String, Object>.
 * 3. External Synchronization (locksDirPath):
 *    Coordinates parallel Beam workers writing through Hadoop-based CDAP sinks so output does not conflict.
 */
/** Different output transformations over the processed data in the pipeline. */
public class FormatOutputTransform {

  /*
   * Configures a bounded CdapIO.Write<NullWritable, CSVRecord> targeting SalesforceBatchSink.
   * Input: pluginConfigParams (Salesforce auth and sObject sink settings) and locksDirPath for worker locking.
   * Output: immutable CdapIO.Write transform accepting KV<NullWritable, CSVRecord> elements.
   */
  /**
   * Configures Cdap Salesforce Write transform.
   *
   * @param pluginConfigParams Cdap Salesforce plugin config parameters
   * @return configured Write transform to Cdap Salesforce
   */
  public static CdapIO.Write<NullWritable, CSVRecord> writeToCdapSalesforce(
      Map<String, Object> pluginConfigParams, String locksDirPath) {
    // Build CDAP's SalesforceSinkConfig from the parameter map via ConfigWrapper.
    final PluginConfig pluginConfig =
        new ConfigWrapper<>(SalesforceSinkConfig.class).withParams(pluginConfigParams).build();

    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Build a bounded (batch) CdapIO.Write PTransform wrapping SalesforceBatchSink.
    // locksDirPath enables Hadoop External Synchronization across parallel workers.
    return CdapIO.<NullWritable, CSVRecord>write()
        .withCdapPluginClass(SalesforceBatchSink.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(NullWritable.class)
        .withValueClass(CSVRecord.class)
        .withLocksDirPath(locksDirPath);
  }
}
