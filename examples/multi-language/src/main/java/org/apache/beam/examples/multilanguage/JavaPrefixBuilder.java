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
import org.apache.beam.sdk.values.PCollection;

/*
 * Purpose:
 * Implements ExternalTransformBuilder to construct JavaPrefix from a cross-language configuration.
 * Beginners learn how parameters passed from another SDK (like Python) are forwarded into a
 * Java PTransform constructor during pipeline expansion.
 *
 * Apache Beam concepts used in this file:
 * 1. ExternalTransformBuilder:
 *    Factory interface invoked by Beam's expansion service to convert a configuration POJO
 *    into a concrete Java PTransform.
 * 2. PTransform:
 *    The JavaPrefix transform returned to run on input PCollection<String> elements.
 */
// Bridges cross-language configuration to the JavaPrefix PTransform during expansion.
public class JavaPrefixBuilder
    implements ExternalTransformBuilder<
        JavaPrefixConfiguration, PCollection<String>, PCollection<String>> {

  /*
   * Constructs a JavaPrefix transform configured with the prefix value from the caller SDK.
   * Input: JavaPrefixConfiguration. Output: PTransform<PCollection<String>, PCollection<String>>.
   */
  // Called by the expansion service with the deserialized config from the caller SDK.
  @Override
  public PTransform<PCollection<String>, PCollection<String>> buildExternal(
      JavaPrefixConfiguration configuration) {
    return new JavaPrefix(configuration.prefix);
  }
}
