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

import org.apache.beam.examples.complete.cdap.salesforce.CdapSalesforceStreamingToTxt;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/*
 * Purpose:
 * Defines command-line options for streaming records from a Salesforce PushTopic using CdapIO.
 * Beginners learn how to extend a base PipelineOptions interface with streaming-specific settings.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    Typed Java interface whose getter/setter pairs become CLI flags parsed by PipelineOptionsFactory.
 * 2. Interface Inheritance:
 *    Extending CdapSalesforceSourceOptions reuses common auth and connection flags without duplication.
 * 3. Option Validation and Metadata:
 *    @Validation.Required enforces mandatory flags at startup, and @Description documents CLI usage.
 */
/**
 * The {@link CdapSalesforceStreamingSourceOptions} interface provides the custom execution options
 * passed by the executor at the command-line for {@link CdapSalesforceStreamingToTxt} example.
 */
// Beam PipelineOptions interface for streaming Salesforce reads; adds PushTopic and polling controls.
public interface CdapSalesforceStreamingSourceOptions extends CdapSalesforceSourceOptions {

  /*
   * Required name of the Salesforce PushTopic to subscribe to for real-time change events
   * (e.g., "AccountUpdates"). The pipeline fails fast at startup if omitted.
   */
  @Validation.Required
  @Description("Salesforce push topic name. Plugin will track updates from this topic.")
  String getPushTopicName();

  void setPushTopicName(String pushTopicName);

  /*
   * Optional polling delay in seconds between checks for new Salesforce streaming records
   * (e.g., 5L). Passed to CdapIO.Read.withPullFrequencySec(...) when non-null.
   */
  // Optional interval between polls in CdapIO's unbounded read loop.
  @Description("Delay in seconds between polling for new records updates.")
  Long getPullFrequencySec();

  void setPullFrequencySec(Long pullFrequencySec);

  /*
   * Optional inclusive replay offset (Salesforce event replayId, e.g., 42L) telling CdapIO
   * where to begin or resume reading from the PushTopic stream.
   */
  // Optional starting offset (Salesforce event replayId) passed to CdapIO for resuming reads.
  @Description("Inclusive start offset from which the reading should be started.")
  Long getStartOffset();

  void setStartOffset(Long startOffset);
}
