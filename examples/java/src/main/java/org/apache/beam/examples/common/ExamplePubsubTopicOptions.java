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
package org.apache.beam.examples.common;

import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.DefaultValueFactory;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

/*
 * Purpose:
 * Defines a reusable PipelineOptions interface specifying a Google Cloud Pub/Sub topic path.
 * Beginners learn how to extend GcpOptions and compute a default GCP resource name with DefaultValueFactory.
 *
 * Apache Beam concepts used in this file:
 * 1. GcpOptions / PipelineOptions:
 *    Provides standard GCP flags like --project alongside the custom --pubsubTopic flag.
 * 2. @Description and @Default.InstanceFactory:
 *    Documents the flag and delegates default value creation to PubsubTopicFactory.
 * 3. DefaultValueFactory and options.as():
 *    Builds "projects/<project>/topics/<jobName>" by casting PipelineOptions to GcpOptions.
 */
/** Options that can be used to configure Pub/Sub topic in Beam examples. */
// Extends GcpOptions so --project is available for building the full Pub/Sub topic path.
public interface ExamplePubsubTopicOptions extends GcpOptions {
  // @Default.InstanceFactory builds a default topic name when --pubsubTopic is omitted.
  /*
   * Returns the full Pub/Sub topic resource path (CLI flag: --pubsubTopic);
   * defaults to "projects/<project>/topics/<jobName>".
   */
  @Description("Pub/Sub topic")
  @Default.InstanceFactory(PubsubTopicFactory.class)
  String getPubsubTopic();

  void setPubsubTopic(String topic);

  /** Returns a default Pub/Sub topic based on the project and the job names. */
  class PubsubTopicFactory implements DefaultValueFactory<String> {
    @Override
    public String create(PipelineOptions options) {
      // options.as(GcpOptions.class) accesses the GCP project from the shared PipelineOptions object.
      return "projects/"
          + options.as(GcpOptions.class).getProject()
          + "/topics/"
          + options.getJobName();
    }
  }
}
