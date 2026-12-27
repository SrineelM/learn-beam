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
package org.apache.beam.examples.snippets.transforms.io.gcp.bigquery;

// [START bigquery_read_from_query_with_bigquery_storage_api]

import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyData;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead.Method;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

/*
 * Purpose:
 * Demonstrates how to read BigQuery SQL query results using the BigQuery Storage Read API.
 * Beginners learn to configure BigQueryIO with Standard SQL, DIRECT_READ, and POJO mapping.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline:
 *    The top-level graph object that owns all transforms and data collections.
 * 2. PCollection:
 *    An immutable, potentially distributed dataset passed between transforms.
 * 3. BigQueryIO.readTableRows():
 *    A built-in source transform that reads rows from BigQuery as TableRow objects.
 * 4. Method.DIRECT_READ (BigQuery Storage Read API):
 *    Reads query results directly over gRPC streams for faster parallel throughput.
 * 5. MapElements and TypeDescriptor:
 *    Transforms each element one-to-one while preserving Java generic type info for coders.
 */
class BigQueryReadFromQueryWithBigQueryStorageAPI {
  /*
   * Executes a Standard SQL query in BigQuery via the Storage Read API and converts each
   * TableRow into a typed MyData POJO.
   *
   * Input:  project, dataset, table names, SQL query string, and an existing Pipeline.
   * Output: PCollection<MyData> containing the mapped query result rows.
   */
  public static PCollection<MyData> readFromQueryWithBigQueryStorageAPI(
      String project, String dataset, String table, String query, Pipeline pipeline) {

    // String project = "my-project-id";
    // String dataset = "my_bigquery_dataset_id";
    // String table = "my_bigquery_table_id";

    // Pipeline pipeline = Pipeline.create();

    /*
    String query = String.format("SELECT\n" +
        "  string_field,\n" +
        "  int64_field,\n" +
        "  float64_field,\n" +
        "  numeric_field,\n" +
        "  bool_field,\n" +
        "  bytes_field,\n" +
        "  date_field,\n" +
        "  datetime_field,\n" +
        "  time_field,\n" +
        "  timestamp_field,\n" +
        "  geography_field,\n" +
        "  array_field,\n" +
        "  struct_field\n" +
        "FROM\n" +
        "  `%s:%s.%s`", project, dataset, table)
    */

    // Build the lazy read-and-map graph; BigQuery is not queried until pipeline.run() is called.
    PCollection<MyData> rows =
        pipeline
            .apply(
                "Read from BigQuery table",
                BigQueryIO.readTableRows()
                    .fromQuery(query)
                    // Use BigQuery Standard SQL syntax instead of legacy SQL.
                    .usingStandardSql()
                    // DIRECT_READ streams query results via the BigQuery Storage Read API.
                    .withMethod(Method.DIRECT_READ))
            .apply(
                "TableRows to MyData",
                // Map generic TableRow objects into a strongly typed MyData POJO.
                MapElements.into(TypeDescriptor.of(MyData.class)).via(MyData::fromTableRow));

    return rows;
  }
}
// [END bigquery_read_from_query_with_bigquery_storage_api]
