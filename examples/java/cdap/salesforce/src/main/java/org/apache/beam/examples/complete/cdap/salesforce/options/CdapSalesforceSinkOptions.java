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

import org.apache.beam.examples.complete.cdap.salesforce.TxtToCdapSalesforce;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/**
 * The {@link CdapSalesforceSinkOptions} interface provides the custom execution options passed by
 * the executor at the command-line for {@link TxtToCdapSalesforce} example.
 */
/*
 * Purpose:
 * Extends CdapSalesforceOptions with batch-write, error-handling, input file, and lock flags for TxtToCdapSalesforce.
 * Beginners learn how to specialize PipelineOptions interfaces for a configurable sink pipeline.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Reuses authentication options from CdapSalesforceOptions while adding sink-specific flags.
 * 2. @Description and @Validation.Required:
 *    Documents and enforces all mandatory sink settings before pipeline execution begins.
 */
// Beam PipelineOptions interface for writing records to Salesforce; inherits auth flags from CdapSalesforceOptions.
public interface CdapSalesforceSinkOptions extends CdapSalesforceOptions {

  /* Returns the required error-handling strategy: SKIP or STOP (--errorHandling). */
  @Validation.Required
  @Description(
      "Strategy used to handle erroneous records.\n"
          + "SKIP - Ignores erroneous records.\n"
          + "STOP - Fails pipeline due to erroneous record.")
  String getErrorHandling();

  void setErrorHandling(String errorHandling);

  /* Returns the required maximum batch size in bytes, up to 10,000,000 (--maxBytesPerBatch). */
  @Validation.Required
  @Description(
      "Maximum size in bytes of a batch of records when writing to Salesforce. "
          + "This value cannot be greater than 10,000,000.")
  String getMaxBytesPerBatch();

  void setMaxBytesPerBatch(String maxBytesPerBatch);

  /* Returns the required maximum records per batch, up to 10,000 (--maxRecordsPerBatch). */
  @Validation.Required
  @Description(
      "Maximum number of records to include in a batch when writing to Salesforce."
          + "This value cannot be greater than 10,000.")
  String getMaxRecordsPerBatch();

  void setMaxRecordsPerBatch(String maxRecordsPerBatch);

  /* Returns the required Salesforce write operation: Insert, Upsert, or Update (--operation). */
  @Validation.Required
  @Description(
      "Operation used for sinking data into Salesforce.\n"
          + "Insert - adds records.\n"
          + "Upsert - upserts the records. Salesforce will decide if sObjects "
          + "are the same using external id field.\n"
          + "Update - updates existing records based on Id field.")
  String getOperation();

  void setOperation(String operation);

  /* Returns the required target Salesforce sObject name (--sObject). */
  @Validation.Required
  @Description("Salesforce object name to insert records into.")
  String getsObject();

  void setsObject(String sObject);

  /* Returns the required lock directory path for Hadoop External Synchronization (--locksDirPath). */
  // Directory where Hadoop External Synchronization writes lock files to coordinate sink tasks.
  @Validation.Required
  @Description(
      "Locks directory path where locks will be stored."
          + "This parameter is needed for Hadoop External Synchronization"
          + "(mechanism for acquiring locks related to the write job).")
  String getLocksDirPath();

  void setLocksDirPath(String locksDirPath);

  /* Returns the required path to the input .txt file with Salesforce records (--inputTxtFilePath). */
  @Validation.Required
  @Description("Input .txt file path with Salesforce records.")
  String getInputTxtFilePath();

  void setInputTxtFilePath(String inputTxtFilePath);
}
