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
package org.apache.beam.examples.complete.cdap.zendesk.utils;

import com.google.common.collect.ImmutableMap;
import io.cdap.plugin.common.Constants;
import io.cdap.plugin.zendesk.source.batch.ZendeskBatchSourceConfig;
import io.cdap.plugin.zendesk.source.common.config.BaseZendeskSourceConfig;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.zendesk.options.CdapZendeskOptions;

/**
 * Class for converting CDAP {@link org.apache.beam.sdk.options.PipelineOptions} to map for {@link
 * org.apache.beam.sdk.io.cdap.ConfigWrapper}.
 */
/*
 * Purpose:
 *   Converts a typed CdapZendeskOptions object into an immutable parameter map for CDAP ConfigWrapper.
 *   Beginners learn how to bridge Beam's PipelineOptions cleanly to a third-party plugin configuration map.
 *
 * concepts used in this file:
 * 1. PipelineOptions:
 *    Beam's typed CLI configuration interface passed into pipeline helpers.
 * 2. ConfigWrapper Input Map:
 *    A Map<String, Object> keyed by CDAP plugin property constants to configure CdapIO sources.
 */
public class PluginConfigOptionsConverter {

  /* Translates CdapZendeskOptions getters into an ImmutableMap keyed by ZendeskBatchSourceConfig constants. */
  /** Returns map of parameters for Cdap Zendesk plugin. */
  public static Map<String, Object> zendeskOptionsToParamsMap(CdapZendeskOptions zendeskOptions) {
    // Map each Beam PipelineOptions getter to the exact property name constant expected by CDAP's ZendeskBatchSourceConfig.
    return ImmutableMap.<String, Object>builder()
        .put(Constants.Reference.REFERENCE_NAME, zendeskOptions.getReferenceName())
        .put(BaseZendeskSourceConfig.PROPERTY_ADMIN_EMAIL, zendeskOptions.getAdminEmail())
        .put(BaseZendeskSourceConfig.PROPERTY_API_TOKEN, zendeskOptions.getApiToken())
        .put(ZendeskBatchSourceConfig.PROPERTY_URL, zendeskOptions.getZendeskBaseUrl())
        .put(ZendeskBatchSourceConfig.PROPERTY_SUBDOMAINS, zendeskOptions.getSubdomains())
        .put(ZendeskBatchSourceConfig.PROPERTY_MAX_RETRY_COUNT, zendeskOptions.getMaxRetryCount())
        .put(ZendeskBatchSourceConfig.PROPERTY_MAX_RETRY_WAIT, zendeskOptions.getMaxRetryWait())
        .put(
            ZendeskBatchSourceConfig.PROPERTY_MAX_RETRY_JITTER_WAIT,
            zendeskOptions.getMaxRetryJitterWait())
        .put(ZendeskBatchSourceConfig.PROPERTY_CONNECT_TIMEOUT, zendeskOptions.getConnectTimeout())
        .put(ZendeskBatchSourceConfig.PROPERTY_READ_TIMEOUT, zendeskOptions.getReadTimeout())
        .put(BaseZendeskSourceConfig.PROPERTY_OBJECTS_TO_PULL, zendeskOptions.getObjectsToPull())
        .build();
  }
}
