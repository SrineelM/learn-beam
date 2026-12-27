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

import com.google.gson.JsonElement;
import io.cdap.plugin.hubspot.common.SourceHubspotConfig;
import io.cdap.plugin.hubspot.source.batch.HubspotBatchSource;
import io.cdap.plugin.hubspot.source.streaming.HubspotReceiver;
import io.cdap.plugin.hubspot.source.streaming.HubspotStreamingSource;
import io.cdap.plugin.hubspot.source.streaming.HubspotStreamingSourceConfig;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.hubspot.utils.GetOffsetUtils;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.beam.sdk.io.cdap.Plugin;
import org.apache.hadoop.io.NullWritable;

/** Different input transformations over the processed data in the pipeline. */
/*
 * Purpose:
 * Factory helper that builds reusable CdapIO.Read PTransforms for batch and streaming HubSpot sources.
 * Beginners learn how ConfigWrapper and Plugin.createStreaming adapt CDAP plugins into Beam sources.
 *
 * Apache Beam concepts used in this file:
 * 1. CdapIO.Read (batch and streaming):
 *    Wraps CDAP's HubspotBatchSource (bounded) and HubspotStreamingSource (unbounded) as Beam PTransforms.
 * 2. ConfigWrapper:
 *    Reflectively constructs CDAP PluginConfig objects from a plain Map<String, Object>.
 * 3. Plugin.createStreaming:
 *    Connects a streaming CDAP plugin class with its offset extractor function and Receiver class.
 * 4. Immutable PTransform builders:
 *    Chained builder calls like withPullFrequencySec return a new configured CdapIO.Read instance.
 */
public class FormatInputTransform {

  /**
   * Configures Cdap Hubspot Read transform.
   *
   * @param pluginConfigParams Cdap Hubspot plugin config parameters
   * @return configured Read transform
   */
  /*
   * Builds a bounded CdapIO.Read PTransform for HubspotBatchSource.
   * Input: map of CDAP plugin configuration parameters.
   * Output: CdapIO.Read<NullWritable, JsonElement> producing key-value JSON records.
   */
  public static CdapIO.Read<NullWritable, JsonElement> readFromCdapHubspot(
      Map<String, Object> pluginConfigParams) {

    // Use Beam's ConfigWrapper to reflectively populate CDAP's SourceHubspotConfig from a map.
    final SourceHubspotConfig pluginConfig =
        new ConfigWrapper<>(SourceHubspotConfig.class).withParams(pluginConfigParams).build();

    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Build a bounded (batch) CdapIO.Read PTransform wrapping HubspotBatchSource.
    return CdapIO.<NullWritable, JsonElement>read()
        .withCdapPluginClass(HubspotBatchSource.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(NullWritable.class)
        .withValueClass(JsonElement.class);
  }

  /**
   * Configures Cdap Hubspot Streaming Read transform.
   *
   * @param pluginConfigParams Cdap Hubspot plugin config parameters
   * @param pullFrequencySec Delay in seconds between polling for new records updates
   * @param startOffset Inclusive start offset from which the reading should be started
   * @return configured Read transform
   */
  /*
   * Builds an unbounded CdapIO.Read PTransform for HubspotStreamingSource.
   * Input: plugin config map plus optional pullFrequencySec and startOffset overrides.
   * Output: CdapIO.Read<NullWritable, String> streaming JSON payloads with offset tracking.
   */
  public static CdapIO.Read<NullWritable, String> readFromCdapHubspotStreaming(
      Map<String, Object> pluginConfigParams, Long pullFrequencySec, Long startOffset) {

    // Build CDAP's streaming source config object from the converted PipelineOptions map.
    final HubspotStreamingSourceConfig pluginConfig =
        new ConfigWrapper<>(HubspotStreamingSourceConfig.class)
            .withParams(pluginConfigParams)
            .build();
    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // Wrap HubspotStreamingSource as an unbounded CdapIO.Read PTransform, providing:
    //  1) the offset extractor function (for tracking progress/deduplication), and
    //  2) the Spark-style Receiver class that CDAP uses to fetch incoming records.
    CdapIO.Read<NullWritable, String> read =
        CdapIO.<NullWritable, String>read()
            .withCdapPlugin(
                Plugin.createStreaming(
                    HubspotStreamingSource.class,
                    GetOffsetUtils.getOffsetFnForCdapPlugin(HubspotStreamingSource.class),
                    HubspotReceiver.class))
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
