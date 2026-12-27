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

import io.cdap.plugin.salesforce.plugin.source.batch.util.SalesforceSourceConstants;
import org.apache.beam.examples.complete.cdap.salesforce.CdapSalesforceToTxt;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/**
 * The {@link CdapSalesforceSourceOptions} interface provides the custom execution options passed by
 * the executor at the command-line for {@link CdapSalesforceToTxt} example.
 */
/*
 * Purpose:
 * Extends CdapSalesforceOptions with sObject name and output file prefix flags for CdapSalesforceToTxt.
 * Beginners learn how PipelineOptions inheritance keeps batch source CLI definitions minimal and clear.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Inherits authentication options from CdapSalesforceOptions and adds batch source flags.
 * 2. @Description and @Validation.Required:
 *    Documents and enforces --sObjectName and --outputTxtFilePathPrefix at startup.
 */
// Beam PipelineOptions interface for batch Salesforce source pipelines; adds sObject and output prefix flags.
public interface CdapSalesforceSourceOptions extends CdapSalesforceOptions {

  /* Returns the required Salesforce sObject name to query (--sObjectName). */
  @Validation.Required
  @Description(SalesforceSourceConstants.PROPERTY_SOBJECT_NAME)
  String getSObjectName();

  void setSObjectName(String sObjectName);

  /* Returns the required output file path prefix used by TextIO.write() (--outputTxtFilePathPrefix). */
  @Validation.Required
  @Description(
      "Path to output folder with filename prefix."
          + "It will write a set of .txt files with names like {prefix}-###.")
  String getOutputTxtFilePathPrefix();

  void setOutputTxtFilePathPrefix(String outputTxtFilePathPrefix);
}
