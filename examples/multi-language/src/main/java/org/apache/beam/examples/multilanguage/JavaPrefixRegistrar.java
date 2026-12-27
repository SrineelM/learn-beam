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

import com.google.auto.service.AutoService;
import com.google.common.collect.ImmutableMap;
import java.util.Map;
import org.apache.beam.sdk.expansion.ExternalTransformRegistrar;
import org.apache.beam.sdk.transforms.ExternalTransformBuilder;

/*
 * Purpose:
 * Registers JavaPrefix with Beam's expansion service under a unique URN for cross-language use.
 * Beginners learn how ExternalTransformRegistrar and @AutoService advertise Java PTransforms
 * so SDKs like Python can invoke them via ExternalTransform.
 *
 * Apache Beam concepts used in this file:
 * 1. ExternalTransformRegistrar:
 *    Service provider interface returning a map of URN strings to ExternalTransformBuilder
 *    instances discovered by Beam's expansion service.
 * 2. @AutoService:
 *    Generates META-INF/services metadata at compile time for automatic ServiceLoader discovery.
 * 3. ExternalTransformBuilder:
 *    Constructs JavaPrefix from its deserialized JavaPrefixConfiguration.
 */
// @AutoService registers this class via Java ServiceLoader so expansion services find it automatically.
@AutoService(ExternalTransformRegistrar.class)
public class JavaPrefixRegistrar implements ExternalTransformRegistrar {

  // Unique URN used by external SDKs to reference the JavaPrefix transform.
  static final String URN = "beam:transform:org.apache.beam:javaprefix:v1";

  /*
   * Returns a map from JavaPrefix's URN to its ExternalTransformBuilder.
   * Output: Map with a single entry URN -> new JavaPrefixBuilder().
   */
  // Returns the mapping from URN to ExternalTransformBuilder instance.
  @Override
  public Map<String, ExternalTransformBuilder<?, ?, ?>> knownBuilderInstances() {
    return ImmutableMap.of(URN, new JavaPrefixBuilder());
  }
}
