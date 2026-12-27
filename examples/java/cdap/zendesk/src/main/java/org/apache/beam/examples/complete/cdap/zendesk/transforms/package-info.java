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

/** Cdap Plugins template. */
/*
 * Purpose:
 *   Documents the transforms package containing PTransform builders for the CDAP Zendesk example.
 *   Beginners learn to isolate reusable source/transform construction into dedicated packages.
 *
 * concepts used in this file:
 * 1. package-info.java:
 *    A special Java file that attaches Javadoc and annotations to an entire package.
 * 2. PTransform:
 *    Beam's reusable data-processing abstraction (such as CdapIO.Read) composed inside a Pipeline.
 */
// package-info.java documents the PTransform builders used to read from CDAP Zendesk.
package org.apache.beam.examples.complete.cdap.zendesk.transforms;
