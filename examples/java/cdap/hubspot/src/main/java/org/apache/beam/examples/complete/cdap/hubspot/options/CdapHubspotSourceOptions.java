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

import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.Validation;

/**
 * The {@link CdapHubspotSourceOptions} interface provides the custom execution options passed by
 * the executor at the command-line for Cdap Hubspot Source examples.
 */
/*
 * Purpose:
 * Extends CdapHubspotOptions with the output file path prefix required by HubSpot source pipelines.
 * Beginners learn how to layer PipelineOptions interfaces for batch and streaming source reuse.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Extends CdapHubspotOptions so source pipelines reuse authentication and objectType flags.
 * 2. @Description and @Validation.Required:
 *    Documents and enforces --outputTxtFilePathPrefix when validating CLI arguments.
 */
// Beam PipelineOptions interface for batch HubSpot source pipelines; adds the output text prefix flag.
public interface CdapHubspotSourceOptions extends CdapHubspotOptions {

  /* Returns the required output file path prefix used by TextIO.write() (--outputTxtFilePathPrefix). */
  @Validation.Required
  @Description(
      "Output .txt file path with file name prefix."
          + "It will write a set of files with names like {prefix}-###.")
  String getOutputTxtFilePathPrefix();

  void setOutputTxtFilePathPrefix(String outputTxtFilePathPrefix);
}
