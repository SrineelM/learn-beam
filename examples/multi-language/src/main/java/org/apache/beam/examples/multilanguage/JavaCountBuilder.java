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
package org.apache.beam.examples.multilanguage;

import org.apache.beam.sdk.transforms.ExternalTransformBuilder;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/*
 * Purpose:
 * Implements ExternalTransformBuilder so Beam's expansion service can instantiate JavaCount
 * for cross-language callers. Beginners learn how configuration POJOs map to Java PTransforms
 * in multi-language pipelines.
 *
 * Apache Beam concepts used in this file:
 * 1. ExternalTransformBuilder:
 *    Factory interface that receives a configuration object from another SDK (e.g., Python)
 *    and returns the configured Java PTransform to insert into the pipeline graph.
 * 2. PTransform:
 *    The Java transform (JavaCount) produced by buildExternal().
 */
// ExternalTransformBuilder bridges a cross-language configuration POJO to a Java PTransform.
public class JavaCountBuilder
    implements ExternalTransformBuilder<
        JavaCountConfiguration, PCollection<String>, PCollection<KV<String, Long>>> {

  /*
   * Builds and returns a new JavaCount transform using the provided cross-language configuration.
   * Input: JavaCountConfiguration. Output: PTransform<PCollection<String>, PCollection<KV<String, Long>>>.
   */
  // Invoked by Beam's expansion service when another SDK requests this transform by URN.
  @Override
  public PTransform<PCollection<String>, PCollection<KV<String, Long>>> buildExternal(
      JavaCountConfiguration configuration) {
    return new JavaCount();
  }
}
