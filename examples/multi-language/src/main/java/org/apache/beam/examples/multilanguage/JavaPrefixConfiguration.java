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

import org.checkerframework.checker.nullness.qual.NonNull;

/*
 * Purpose:
 * Holds the prefix configuration passed from external SDKs when instantiating JavaPrefix.
 * Beginners learn how a JavaBean-style POJO with a no-arg constructor and setter allows Beam's
 * expansion service to populate transform parameters automatically.
 *
 * Apache Beam concepts used in this file:
 * 1. Cross-language Configuration POJO:
 *    A plain Java object whose getter/setter names match the named configuration arguments
 *    supplied by a caller in another SDK (such as Python).
 */
// JavaBean-style config populated by Beam's expansion service from cross-language arguments.
public class JavaPrefixConfiguration {
  String prefix;

  // No-arg constructor is required so the expansion service can instantiate and populate it.
  public JavaPrefixConfiguration() {
    this.prefix = "";
  }

  // Setter name matches the configuration field ("prefix") passed by external SDKs.
  public void setPrefix(@NonNull String prefix) {
    this.prefix = prefix;
  }
}
