/*
 * Copyright (C) 2020 Google Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

/*
 * Purpose:
 * Package declaration for DataTokenization's pluggable I/O connector helpers (BigQuery, Bigtable, FileSystem).
 * Beginners learn how Beam pipelines isolate sink/source wiring into dedicated I/O helper classes.
 *
 * Apache Beam concepts used in this file:
 * 1. Modular I/O connectors:
 *    Encapsulates BigQueryIO, BigtableIO, and TextIO configuration outside the core tokenization DAG.
 */
/** Protegrity Data Tokenization template for Google Cloud Teleport. */
// I/O connector helpers for BigQuery, Bigtable, and filesystem (CSV/JSON) reads and writes.
package org.apache.beam.examples.complete.datatokenization.transforms.io;
