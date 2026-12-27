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

import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

/*
 * Purpose:
 * Defines general-purpose PipelineOptions shared across multiple Apache Beam example pipelines.
 * Beginners learn how Beam turns Java interface getter/setter pairs into typed command-line flags.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions:
 *    The base interface for configuring runners and custom pipeline parameters via CLI flags or code.
 * 2. @Description:
 *    Attaches help text displayed when running a pipeline with --help.
 * 3. @Default.Boolean and @Default.Integer:
 *    Supply compile-time default values when the corresponding CLI flag is omitted.
 */
/** Options that can be used to configure the Beam examples. */
// Extending PipelineOptions lets Beam automatically expose getter/setter pairs as CLI flags.
public interface ExampleOptions extends PipelineOptions {
  // Maps to --keepJobsRunning (default: false); @Description documents the flag in --help.
  /*
   * Controls whether streaming example jobs remain running after the driver process exits (default: false).
   */
  @Description("Whether to keep jobs running after local process exit")
  @Default.Boolean(false)
  boolean getKeepJobsRunning();

  void setKeepJobsRunning(boolean keepJobsRunning);

  // Maps to --injectorNumWorkers (default: 1) for examples that launch a data injector job.
  /*
   * Sets the worker count for helper data-injector pipelines used by streaming examples (default: 1).
   */
  @Description("Number of workers to use when executing the injector pipeline")
  @Default.Integer(1)
  int getInjectorNumWorkers();

  void setInjectorNumWorkers(int numWorkers);
}
