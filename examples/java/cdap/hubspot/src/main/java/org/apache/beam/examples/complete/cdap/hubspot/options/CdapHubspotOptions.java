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
package org.apache.beam.examples.complete.cdap.hubspot.options;

import org.apache.beam.examples.complete.cdap.options.BaseCdapOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/**
 * The {@link CdapHubspotOptions} interface provides the custom execution options passed by the
 * executor at the command-line for examples with Cdap Hubspot plugins.
 */
/*
 * Purpose:
 * Defines shared command-line PipelineOptions for all CDAP HubSpot example pipelines.
 * Beginners learn how Beam turns interface getter/setter pairs and annotations into validated CLI flags.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Extends BaseCdapOptions so HubSpot pipelines share common CDAP flags like --referenceName.
 * 2. @Description annotation:
 *    Documents each flag in the generated CLI help output.
 * 3. @Validation.Required annotation:
 *    Makes PipelineOptionsFactory.withValidation() reject runs that omit mandatory flags.
 */
// Shared Beam PipelineOptions interface for all HubSpot CDAP pipelines; extends BaseCdapOptions
// so Beam automatically exposes getter/setter pairs as --flag CLI arguments.
public interface CdapHubspotOptions extends BaseCdapOptions {

  /* Returns the optional HubSpot API server URL (--apiServerUrl). */
  // Optional override for the HubSpot API endpoint; defaults to BaseHubspotConfig.DEFAULT_API_SERVER_URL.
  @Description("Hubspot api server url. If not specified then the default url will be used.")
  String getApiServerUrl();

  void setApiServerUrl(String apiServerUrl);

  /* Returns the required HubSpot Private Application access token (--authToken). */
  // @Validation.Required causes PipelineOptionsFactory.withValidation() to fail if omitted.
  @Validation.Required
  @Description("Hubspot Private Application Access Token.")
  String getAuthToken();

  void setAuthToken(String authToken);

  /* Returns the required HubSpot object type name, e.g. "Contacts" (--objectType). */
  @Validation.Required
  @Description("Name of object to pull from Hubspot (e.g. Contacts).")
  String getObjectType();

  void setObjectType(String objectType);
}
