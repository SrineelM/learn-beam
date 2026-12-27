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
package org.apache.beam.examples.complete.cdap.servicenow.transforms;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import io.cdap.cdap.api.data.format.StructuredRecord;
import io.cdap.cdap.api.plugin.PluginConfig;
import io.cdap.plugin.servicenow.source.ServiceNowSource;
import io.cdap.plugin.servicenow.source.ServiceNowSourceConfig;
import java.util.Map;
import org.apache.beam.sdk.io.cdap.CdapIO;
import org.apache.beam.sdk.io.cdap.ConfigWrapper;
import org.apache.hadoop.io.NullWritable;

/*
 * Purpose:
 * Builds a reusable CdapIO.Read transform for batch reading records from ServiceNow.
 * Beginners learn how Beam wraps a CDAP source plugin into a typed bounded read PTransform.
 *
 * Apache Beam concepts used in this file:
 * 1. CdapIO.Read:
 *    A Beam I/O transform that adapts a CDAP batch source plugin (ServiceNowSource) into a PCollection source.
 * 2. ConfigWrapper:
 *    Reflectively constructs CDAP's ServiceNowSourceConfig from a Map<String, Object> of options.
 * 3. Typed Key/Value Output (NullWritable, StructuredRecord):
 *    Declaring key and value classes lets CdapIO bind the plugin output into KV<NullWritable, StructuredRecord>.
 */
/** Different input transformations over the processed data in the pipeline. */
public class FormatInputTransform {

  /*
   * Configures a bounded CdapIO.Read<NullWritable, StructuredRecord> wrapping ServiceNowSource.
   * Input: pluginConfigParams containing OAuth credentials, endpoint, query mode, table name, and value type.
   * Output: immutable CdapIO.Read emitting dummy NullWritable keys and StructuredRecord values.
   */
  /**
   * Configures Cdap ServiceNow Read transform.
   *
   * @param pluginConfigParams Cdap ServiceNow plugin config parameters
   * @return configured Read transform
   */
  public static CdapIO.Read<NullWritable, StructuredRecord> readFromCdapServiceNow(
      Map<String, Object> pluginConfigParams) {

    // ConfigWrapper populates a CDAP ServiceNowSourceConfig instance from the flat parameter map.
    final PluginConfig pluginConfig =
        new ConfigWrapper<>(ServiceNowSourceConfig.class).withParams(pluginConfigParams).build();

    // Fail fast before constructing the Beam transform if plugin configuration could not be built.
    checkStateNotNull(pluginConfig, "Plugin config can't be null.");

    // CdapIO.read() is a Beam PTransform that wraps a CDAP batch plugin (here ServiceNowSource).
    // ServiceNow emits records with no meaningful key, so Hadoop's NullWritable is used as the key type.
    return CdapIO.<NullWritable, StructuredRecord>read()
        .withCdapPluginClass(ServiceNowSource.class)
        .withPluginConfig(pluginConfig)
        .withKeyClass(NullWritable.class)
        .withValueClass(StructuredRecord.class);
  }
}
