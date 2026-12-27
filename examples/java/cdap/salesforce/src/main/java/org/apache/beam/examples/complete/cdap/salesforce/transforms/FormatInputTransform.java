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

import io.cdap.cdap.api.data.schema.Schema;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceBatchSource;
import io.cdap.plugin.salesforce.plugin.source.batch.SalesforceSourceConfig;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceReceiver;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceStreamingSource;
import io.cdap.plugin.salesforce.plugin.source.streaming.SalesforceStreamingSourceConfig;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.salesforce.utils.GetOffsetUtils;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.beam.sdk.io.cdap.Plugin;
import org.apache.hadoop.io.NullWritable;

/*
 * Purpose:
 * Builds reusable CdapIO.Read transforms for both batch and streaming reads from Salesforce.
 * Beginners learn how Beam wraps third-party CDAP source plugins into bounded and unbounded PTransforms.
 *
 * Apache Beam concepts used in this file:
 * 1. CdapIO.Read:
 *    A Beam I/O connector that adapts CDAP batch and streaming source plugins into Beam read transforms.
 * 2. Bounded vs. Unbounded Sources:
 *    readFromCdapSalesforce produces a bounded batch read, while readFromCdapSalesforceStreaming reads an unbounded event stream.
 * 3. ConfigWrapper & Plugin Factory:
 *    ConfigWrapper builds CDAP plugin configs from a parameter map; Plugin.createStreaming attaches offset extraction and a receiver factory.
 * 4. Immutable PTransform Configuration:
 *    Builder methods like withPullFrequencySec return a new configured read transform rather than mutating in place.
 */
/** Different input transformations over the processed data in the pipeline. */
public class FormatInputTransform {

  /*
   * Creates a bounded (batch) CdapIO.Read<Schema, LinkedHashMap> for SalesforceBatchSource.
   * Input: map of Salesforce connection/query parameters (e.g., auth credentials, sObject name).
   * Output: immutable CdapIO.Read emitting key=Schema and value=LinkedHashMap<fieldName, fieldValue>.
   */
  /**
   * Configures Cdap Salesforce Read transform.
   *
   * @param pluginConfigParams Cdap Salesforce plugin config parameters
   * @return configured Read transform
   */
  @SuppressWarnings("rawtypes")
  public static CdapIO.Read<Schema, LinkedHashMap> readFromCdapSalesforce(
      Map<String, Object> pluginConfigParams) {

    // Use Beam's ConfigWrapper to reflectively populate CDAP's SalesforceSourceConfig from a map.
    final SalesforceSourceConfig pluginConfig =
        new ConfigWrapper<>(SalesforceSourceConfig.class).withParams(pluginConfigParams).build();

    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Build a bounded (batch) CdapIO.Read PTransform wrapping SalesforceBatchSource.
    return CdapIO.<Schema, LinkedHashMap>read()
        .withCdapPluginClass(SalesforceBatchSource.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(Schema.class)
        .withValueClass(LinkedHashMap.class);
  }

  /*
   * Creates an unbounded (streaming) CdapIO.Read<NullWritable, String> for SalesforceStreamingSource.
   * Input: parameter map plus optional pullFrequencySec (e.g., 5L) and startOffset/replayId (e.g., 1L).
   * Output: immutable CdapIO.Read emitting key=NullWritable (unused) and value=JSON event String.
   */
  /**
   * Configures Cdap Salesforce Streaming Read transform.
   *
   * @param pluginConfigParams Cdap Hubspot plugin config parameters
   * @param pullFrequencySec Delay in seconds between polling for new records updates
   * @param startOffset Inclusive start offset from which the reading should be started
   * @return configured Read transform
   */
  public static CdapIO.Read<NullWritable, String> readFromCdapSalesforceStreaming(
      Map<String, Object> pluginConfigParams, Long pullFrequencySec, Long startOffset) {

    // Build CDAP's streaming source config object from the converted PipelineOptions map.
    final SalesforceStreamingSourceConfig pluginConfig =
        new ConfigWrapper<>(SalesforceStreamingSourceConfig.class)
            .withParams(pluginConfigParams)
            .build();
    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Verify the Salesforce PushTopic exists and exposes the expected fields before starting the stream.
    pluginConfig.ensurePushTopicExistAndWithCorrectFields();

    // Wrap SalesforceStreamingSource as an unbounded CdapIO.Read PTransform, providing:
    //  1) the offset extractor function (for replayId tracking),
    //  2) the Spark-style Receiver class, and
    //  3) a factory lambda supplying constructor arguments to SalesforceReceiver.
    CdapIO.Read<NullWritable, String> read =
        CdapIO.<NullWritable, String>read()
            .withCdapPlugin(
                Plugin.createStreaming(
                    SalesforceStreamingSource.class,
                    GetOffsetUtils.getOffsetFnForCdapPlugin(SalesforceStreamingSource.class),
                    SalesforceReceiver.class,
                    config -> {
                      SalesforceStreamingSourceConfig salesforceConfig =
                          (SalesforceStreamingSourceConfig) config;
                      return new Object[] {
                        salesforceConfig.getAuthenticatorCredentials(),
                        salesforceConfig.getPushTopicName()
                      };
                    }))
            .withPluginConfig(pluginConfig)
            .withKeyClass(NullWritable.class)
            .withValueClass(String.class);
    // Apply optional polling interval and initial offset overrides (CdapIO transforms are immutable).
    if (pullFrequencySec != null) {
      read = read.withPullFrequencySec(pullFrequencySec);
    }
    if (startOffset != null) {
      read = read.withStartOffset(startOffset);
    }
    return read;
  }
}
