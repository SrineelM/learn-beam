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
package org.apache.beam.examples.complete.cdap.zendesk.transforms;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.plugin.zendesk.source.batch.ZendeskBatchSource;
import io.cdap.plugin.zendesk.source.batch.ZendeskBatchSourceConfig;
import java.util.Map;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.hadoop.io.NullWritable;

/** Different input transformations over the processed data in the pipeline. */
/*
 * Purpose:
 *   Builds a configured CdapIO.Read transform that pulls batch records from Zendesk via CDAP.
 *   Beginners learn how Beam wraps third-party CDAP source plugins using ConfigWrapper and CdapIO.
 *
 * concepts used in this file:
 * 1. CdapIO.Read:
 *    A Beam PTransform that reads KV<K, V> records from a CDAP batch source plugin.
 * 2. ConfigWrapper:
 *    Adapts a flat Map<String, Object> of parameters into a CDAP PluginConfig instance.
 * 3. Preconditions.checkStateNotNull:
 *    Fails fast with a clear error during graph construction if required config is null.
 */
public class FormatInputTransform {

  /* Builds and returns a CdapIO.Read<NullWritable, StructuredRecord> configured for ZendeskBatchSource. */
  /**
   * Configures Cdap Zendesk Read transform.
   *
   * @param pluginConfigParams Cdap Zendesk plugin config parameters
   * @return configured Read transform
   */
  public static CdapIO.Read<NullWritable, StructuredRecord> readFromCdapZendesk(
      Map<String, Object> pluginConfigParams) {

    // ConfigWrapper populates a CDAP ZendeskBatchSourceConfig instance from the flat parameter map.
    final PluginConfig pluginConfig =
        new ConfigWrapper<>(ZendeskBatchSourceConfig.class).withParams(pluginConfigParams).build();

    // Fail fast before constructing the Beam transform if plugin configuration could not be built.
    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // CdapIO.read() is a Beam PTransform that wraps a CDAP batch source plugin (here ZendeskBatchSource).
    // Zendesk emits records with no meaningful key, so Hadoop's NullWritable is used as the key type.
    return CdapIO.<NullWritable, StructuredRecord>read()
        .withCdapPluginClass(ZendeskBatchSource.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(NullWritable.class)
        .withValueClass(StructuredRecord.class);
  }
}
