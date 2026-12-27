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

import org.apache.beam.examples.complete.cdap.hubspot.CdapHubspotStreamingToTxt;
import org.apache.beam.sdk.options.Description;

/**
 * The {@link CdapHubspotSourceOptions} interface provides the custom execution options passed by
 * the executor at the command-line for {@link CdapHubspotStreamingToTxt} example.
 */
/*
 * Purpose:
 * Extends CdapHubspotSourceOptions with optional polling interval and starting offset flags for streaming reads.
 * Beginners learn how optional PipelineOptions omit @Validation.Required to stay nullable when unset.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions inheritance:
 *    Inherits auth, object, and output prefix flags from CdapHubspotSourceOptions.
 * 2. Optional @Description flags:
 *    Omitting @Validation.Required makes --pullFrequencySec and --startOffset optional at runtime.
 */
// Beam PipelineOptions interface for streaming HubSpot reads; extends source options with polling controls.
public interface CdapHubspotStreamingSourceOptions extends CdapHubspotSourceOptions {

  /* Returns the optional polling delay in seconds for CdapIO streaming reads (--pullFrequencySec). */
  // Optional interval between polls in CdapIO's SDF/unbounded read loop.
  @Description("Delay in seconds between polling for new records updates.")
  Long getPullFrequencySec();

  void setPullFrequencySec(Long pullFrequencySec);

  /* Returns the optional inclusive starting record ID offset for streaming reads (--startOffset). */
  // Optional starting offset (HubSpot record id / "vid") passed to CdapIO for resuming reads.
  @Description("Inclusive start offset from which the reading should be started.")
  Long getStartOffset();

  void setStartOffset(Long startOffset);
}
