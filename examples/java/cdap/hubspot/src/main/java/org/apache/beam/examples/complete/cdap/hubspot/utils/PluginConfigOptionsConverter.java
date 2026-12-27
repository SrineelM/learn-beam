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
package org.apache.beam.examples.complete.cdap.hubspot.utils;

import com.google.common.collect.ImmutableMap;
import io.cdap.plugin.common.Constants;
import io.cdap.plugin.hubspot.common.BaseHubspotConfig;
import io.cdap.plugin.hubspot.source.streaming.HubspotStreamingSourceConfig;
import io.cdap.plugin.hubspot.source.streaming.PullFrequency;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.hubspot.options.CdapHubspotOptions;
import org.apache.beam.examples.complete.cdap.hubspot.options.CdapHubspotStreamingSourceOptions;

/**
 * Class for converting CDAP {@link org.apache.beam.sdk.options.PipelineOptions} to map for {@link
 * org.apache.beam.sdk.io.cdap.ConfigWrapper}.
 */
/*
 * Purpose:
 * Converts Beam CdapHubspotOptions into the raw property map expected by CDAP's ConfigWrapper.
 * Beginners learn how to bridge typed Beam PipelineOptions with external plugin configuration maps.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    Reads typed CLI getters such as getApiServerUrl(), getAuthToken(), getObjectType(), and getReferenceName().
 * 2. ConfigWrapper integration:
 *    Builds an immutable Map<String, Object> keyed by CDAP plugin property constants (plus streaming defaults).
 */
public class PluginConfigOptionsConverter {

  /** Returns map of parameters for Cdap Hubspot plugins. */
  /*
   * Maps typed HubSpot PipelineOptions into an immutable CDAP plugin parameter map.
   * Adds a placeholder PullFrequency when options is a CdapHubspotStreamingSourceOptions instance.
   */
  public static Map<String, Object> hubspotOptionsToParamsMap(CdapHubspotOptions options) {
    // Map Beam PipelineOptions getters to CDAP plugin property name constants.
    String apiServerUrl = options.getApiServerUrl();
    ImmutableMap.Builder<String, Object> builder =
        ImmutableMap.<String, Object>builder()
            .put(
                BaseHubspotConfig.API_SERVER_URL,
                apiServerUrl != null ? apiServerUrl : BaseHubspotConfig.DEFAULT_API_SERVER_URL)
            .put(BaseHubspotConfig.AUTHORIZATION_TOKEN, options.getAuthToken())
            .put(BaseHubspotConfig.OBJECT_TYPE, options.getObjectType())
            .put(Constants.Reference.REFERENCE_NAME, options.getReferenceName());
    if (options instanceof CdapHubspotStreamingSourceOptions) {
      // Hubspot PullFrequency value will be ignored as pull frequency is implemented differently in
      // CdapIO, but it still needs to be passed for the plugin to work correctly.
      builder.put(HubspotStreamingSourceConfig.PULL_FREQUENCY, PullFrequency.MINUTES_15.getName());
    }
    return builder.build();
  }
}
