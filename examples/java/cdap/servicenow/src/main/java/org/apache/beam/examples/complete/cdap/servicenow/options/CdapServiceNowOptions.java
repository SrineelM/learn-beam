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
package org.apache.beam.examples.complete.cdap.servicenow.options;

import org.apache.beam.examples.complete.cdap.options.BaseCdapOptions;
import org.apache.beam.examples.complete.cdap.servicenow.CdapServiceNowToTxt;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/*
 * Purpose:
 * Defines command-line options for authenticating and querying ServiceNow in CdapServiceNowToTxt.
 * Beginners learn how Beam PipelineOptions interfaces use inheritance, @Validation.Required, and @Description.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    Typed Java interface whose getter/setter pairs automatically map to CLI flags.
 * 2. Interface Inheritance:
 *    Extending BaseCdapOptions inherits the shared --referenceName option across CDAP examples.
 * 3. Option Validation and Metadata:
 *    @Validation.Required rejects missing flags at startup; @Description documents each flag.
 */
/**
 * The {@link CdapServiceNowOptions} interface provides the custom execution options passed by the
 * executor at the command-line for {@link CdapServiceNowToTxt} example.
 */
// Inherits --referenceName from BaseCdapOptions and adds ServiceNow-specific CLI flags.
public interface CdapServiceNowOptions extends BaseCdapOptions {

  /*
   * OAuth client credentials, username/password, and REST endpoint URL
   * (e.g., "https://instance.service-now.com") required to authenticate with ServiceNow.
   */
  // OAuth credentials and REST endpoint for authenticating against the ServiceNow instance.
  @Validation.Required
  @Description("The Client ID for ServiceNow Instance.")
  String getClientId();

  void setClientId(String clientId);

  @Validation.Required
  @Description("The Client Secret for ServiceNow Instance.")
  String getClientSecret();

  void setClientSecret(String clientSecret);

  @Validation.Required
  @Description("The user name for ServiceNow Instance.")
  String getUser();

  void setUser(String user);

  @Validation.Required
  @Description("The password for ServiceNow Instance.")
  String getPassword();

  void setPassword(String password);

  @Validation.Required
  @Description(
      "The REST API Endpoint for ServiceNow Instance. For example, https://instance.service-now.com")
  String getRestApiEndpoint();

  void setRestApiEndpoint(String restApiEndpoint);

  /*
   * Controls how ServiceNow data is queried: "Table" reads one named table, while
   * "Reporting" reads all tables for a chosen application.
   */
  // Batch query config: choose either "Reporting" (all tables for an app) or "Table" (single table).
  @Validation.Required
  @Description(
      "Mode of query. The mode can be one of two values: "
          + "`Reporting` - will allow user to choose application for which data will be fetched for all tables, "
          + "`Table` - will allow user to enter table name for which data will be fetched.")
  String getQueryMode();

  void setQueryMode(String queryMode);

  /*
   * Target ServiceNow table name (e.g., "incident") used when queryMode is "Table".
   * Ignored by the CDAP plugin when queryMode is "Reporting".
   */
  @Validation.Required
  @Description(
      "The name of the ServiceNow table from which data to be fetched. Note, the Table name value "
          + "will be ignored if the Mode is set to `Reporting`.")
  String getTableName();

  void setTableName(String tableName);

  /*
   * Selects whether ServiceNow returns raw stored values ("Actual") or human-readable
   * UI labels ("Display").
   */
  @Validation.Required
  @Description(
      "The type of values to be returned."
          + "`Actual` -  will fetch the actual values from the ServiceNow tables"
          + "`Display` - will fetch the display values from the ServiceNow tables."
          + "Default is Actual.")
  String getValueType();

  void setValueType(String valueType);

  /*
   * Output directory and filename prefix passed to TextIO.write(), which appends shard suffixes
   * such as "-00000-of-00001".
   */
  // Output location prefix for Beam's TextIO.write(), which appends shard suffixes like -00000-of-00001.
  @Validation.Required
  @Description(
      "Path to output folder with filename prefix."
          + "It will write a set of .txt files with names like {prefix}-###.")
  String getOutputTxtFilePathPrefix();

  void setOutputTxtFilePathPrefix(String outputTxtFilePathPrefix);
}
