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
 * Registers JavaCount with Beam's expansion service under a unique URN so other SDKs can call it.
 * Beginners learn how ExternalTransformRegistrar and @AutoService expose Java PTransforms
 * for cross-language (multi-language) pipelines.
 *
 * Apache Beam concepts used in this file:
 * 1. ExternalTransformRegistrar:
 *    Service provider interface that maps unique URNs to ExternalTransformBuilder instances
 *    so Beam's expansion service can discover and instantiate them dynamically.
 * 2. @AutoService:
 *    Generates META-INF/services registration files at compile time for Java ServiceLoader.
 * 3. ExternalTransformBuilder:
 *    Constructs the actual Java PTransform (JavaCount) when requested by another SDK.
 */
// @AutoService generates META-INF/services metadata so the expansion service discovers this registrar.
@AutoService(ExternalTransformRegistrar.class)
public class JavaCountRegistrar implements ExternalTransformRegistrar {

  // Unique URN that other SDKs (e.g., Python's JavaExternalTransform) use to invoke JavaCount.
  static final String URN = "beam:transform:org.apache.beam:javacount:v1";

  /*
   * Returns a map from transform URN to the builder instance that creates JavaCount.
   * Output: Map containing a single entry mapping URN -> new JavaCountBuilder().
   */
  // Maps each exported URN to the builder that constructs the Java PTransform.
  @Override
  public Map<String, ExternalTransformBuilder<?, ?, ?>> knownBuilderInstances() {
    return ImmutableMap.of(URN, new JavaCountBuilder());
  }
}
