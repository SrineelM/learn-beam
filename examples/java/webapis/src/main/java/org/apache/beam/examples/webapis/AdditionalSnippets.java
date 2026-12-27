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
package org.apache.beam.examples.webapis;

import com.google.api.services.bigquery.model.TableReference;
import org.apache.beam.io.requestresponse.ApiIOError;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.values.PCollection;

/*
 * Purpose:
 * Snippet showing how to persist API failure records (`ApiIOError`) from RequestResponseIO to a
 * BigQuery dead-letter table. Beginners learn how `.useBeamSchema()` automatically maps Beam
 * schemas to BigQuery table columns.
 *
 * Apache Beam concepts used in this example:
 * 1. ApiIOError:
 *    Structured failure record emitted by `RequestResponseIO` containing error metadata for dead-lettering.
 * 2. BigQueryIO.write():
 *    Built-in sink transform that writes a `PCollection` to a BigQuery `TableReference`.
 * 3. `useBeamSchema()`:
 *    Infers the BigQuery table schema directly from the element's registered Beam `Schema`.
 * 4. CreateDisposition and WriteDisposition:
 *    Control table creation if missing and whether rows are appended, truncated, or written only if empty.
 */
/** A place for additional snippets to be included in the Beam website. */
class AdditionalSnippets {

  /** An example showing how to write {@link ApiIOError}s to BigQuery using {@link BigQueryIO}. */
  // [START webapis_java_write_failures_bigquery]
  static void writeFailuresToBigQuery(
      PCollection<ApiIOError> failures,
      TableReference tableReference,
      BigQueryIO.Write.CreateDisposition createDisposition,
      BigQueryIO.Write.WriteDisposition writeDisposition) {

    // PCollection<ApiIOError> failures = ...
    // TableReference tableReference = ...
    // BigQueryIO.Write.CreateDisposition createDisposition = ...
    // BigQueryIO.Write.WriteDisposition writeDisposition = ...

    // Write failed API requests to BigQuery as a dead-letter table for debugging or replay.
    failures.apply(
        "Dead letter",
        BigQueryIO.<ApiIOError>write()
            // Automatically derives the BigQuery table schema from ApiIOError's Beam schema.
            .useBeamSchema()
            .to(tableReference)
            // Controls whether to create the table if missing and whether to append or overwrite rows.
            .withCreateDisposition(createDisposition)
            .withWriteDisposition(writeDisposition));
  }
  // [END webapis_java_write_failures_bigquery]
}
