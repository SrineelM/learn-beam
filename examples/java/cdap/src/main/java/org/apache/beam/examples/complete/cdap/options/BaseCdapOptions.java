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
package org.apache.beam.examples.complete.cdap.options;

import io.cdap.plugin.common.Constants;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.Validation;

/*
 * Purpose:
 * Defines the shared base PipelineOptions interface inherited by all CDAP Beam examples.
 * Beginners learn how to factor common CLI flags like --referenceName into a reusable options interface.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    Typed Java interface whose getter/setter pairs become CLI flags via dynamic proxies at runtime.
 * 2. Option Validation and Metadata:
 *    @Validation.Required enforces mandatory flags at startup, and @Description documents CLI usage.
 */
/**
 * The {@link BaseCdapOptions} interface provides the custom execution options passed by the
 * executor at the command-line for examples with Cdap plugins.
 */
// Extending PipelineOptions lets Beam automatically map CLI flags (e.g., --referenceName=...)
// to getters/setters via dynamic proxies at runtime.
public interface BaseCdapOptions extends PipelineOptions {

  /*
   * Required CDAP reference name uniquely identifying the source or sink for lineage tracking
   * (e.g., "servicenow_incidents"). Matching setter is required by Beam's PipelineOptions contract.
   */
  // Shared required flag across CDAP examples; CDAP uses referenceName to uniquely identify a source/sink for lineage.
  @Validation.Required
  @Description(Constants.Reference.REFERENCE_NAME_DESCRIPTION)
  String getReferenceName();

  // Beam requires a matching setter for every option getter on a PipelineOptions interface.
  void setReferenceName(String referenceName);
}
