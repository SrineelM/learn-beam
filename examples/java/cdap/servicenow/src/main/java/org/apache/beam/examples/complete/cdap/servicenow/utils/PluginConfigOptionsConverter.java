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
package org.apache.beam.examples.complete.cdap.servicenow.utils;

import com.google.common.collect.ImmutableMap;
import io.cdap.plugin.common.Constants;
import io.cdap.plugin.servicenow.source.util.ServiceNowConstants;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.servicenow.options.CdapServiceNowOptions;

/*
 * Purpose:
 * Converts typed CdapServiceNowOptions into the property map expected by CDAP's ConfigWrapper.
 * Beginners learn how Beam CLI flags are bridged to the string keys required by a CDAP plugin config.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    Reads strongly typed option values parsed from CLI flags via CdapServiceNowOptions getters.
 * 2. ConfigWrapper Input Mapping:
 *    Builds an immutable Map<String, Object> passed to ConfigWrapper.withParams(...) for ServiceNowSourceConfig.
 */
/**
 * Class for converting CDAP {@link org.apache.beam.sdk.options.PipelineOptions} to map for {@link
 * org.apache.beam.sdk.io.cdap.ConfigWrapper}.
 */
public class PluginConfigOptionsConverter {

  /*
   * Maps each CdapServiceNowOptions getter (OAuth credentials, REST endpoint, query mode, table name,
   * value type, and reference name) to the corresponding ServiceNowConstants key.
   */
  /** Returns map of parameters for Cdap ServiceNow plugin. */
  public static Map<String, Object> serviceNowOptionsToParamsMap(CdapServiceNowOptions options) {
    // Map each Beam PipelineOptions getter to the exact property name constant expected by CDAP's ServiceNowSourceConfig.
    return ImmutableMap.<String, Object>builder()
        .put(ServiceNowConstants.PROPERTY_CLIENT_ID, options.getClientId())
        .put(ServiceNowConstants.PROPERTY_CLIENT_SECRET, options.getClientSecret())
        .put(ServiceNowConstants.PROPERTY_USER, options.getUser())
        .put(ServiceNowConstants.PROPERTY_PASSWORD, options.getPassword())
        .put(ServiceNowConstants.PROPERTY_API_ENDPOINT, options.getRestApiEndpoint())
        .put(ServiceNowConstants.PROPERTY_QUERY_MODE, options.getQueryMode())
        .put(ServiceNowConstants.PROPERTY_TABLE_NAME, options.getTableName())
        .put(ServiceNowConstants.PROPERTY_VALUE_TYPE, options.getValueType())
        .put(Constants.Reference.REFERENCE_NAME, options.getReferenceName())
        .build();
  }
}
