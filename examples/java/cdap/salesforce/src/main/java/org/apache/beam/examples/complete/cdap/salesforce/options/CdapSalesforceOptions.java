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
package org.apache.beam.examples.complete.cdap.salesforce.options;

import io.cdap.plugin.salesforce.SalesforceConstants;
import org.apache.beam.examples.complete.cdap.options.BaseCdapOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/**
 * The {@link CdapSalesforceOptions} interface provides the custom execution options passed by the
 * executor at the command-line for example with Cdap Salesfroce plugins.
 */
/*
 * Purpose:
 * Defines shared authentication PipelineOptions for all CDAP Salesforce example pipelines.
 * Beginners learn how Beam converts interface getter/setter pairs into validated --flag CLI options.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Extends BaseCdapOptions to inherit common CDAP flags like --referenceName.
 * 2. @Description annotation:
 *    Documents each Salesforce credential flag using SalesforceConstants property descriptions.
 * 3. @Validation.Required annotation:
 *    Causes PipelineOptionsFactory.withValidation() to fail fast if any required flag is missing.
 */
// Shared Beam PipelineOptions interface for all Salesforce CDAP pipelines; extends BaseCdapOptions
// so Beam automatically exposes getter/setter pairs as --flag CLI arguments.
public interface CdapSalesforceOptions extends BaseCdapOptions {

  /* Returns the required Salesforce username (--username). */
  // @Validation.Required causes PipelineOptionsFactory.withValidation() to fail if omitted.
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_USERNAME)
  String getUsername();

  void setUsername(String username);

  /* Returns the required Salesforce password (--password). */
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_PASSWORD)
  String getPassword();

  void setPassword(String password);

  /* Returns the required Salesforce security token (--securityToken). */
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_SECURITY_TOKEN)
  String getSecurityToken();

  void setSecurityToken(String securityToken);

  /* Returns the required Salesforce OAuth consumer key (--consumerKey). */
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_CONSUMER_KEY)
  String getConsumerKey();

  void setConsumerKey(String consumerKey);

  /* Returns the required Salesforce OAuth consumer secret (--consumerSecret). */
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_CONSUMER_SECRET)
  String getConsumerSecret();

  void setConsumerSecret(String consumerSecret);

  /* Returns the required Salesforce login endpoint URL (--loginUrl). */
  @Validation.Required
  @Description(SalesforceConstants.PROPERTY_LOGIN_URL)
  String getLoginUrl();

  void setLoginUrl(String loginUrl);
}
