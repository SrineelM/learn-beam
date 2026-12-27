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

// [START bigquery_read_from_table_with_bigquery_storage_api]

import java.util.Arrays;
import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyData;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead.Method;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

/*
 * Purpose:
 * Demonstrates reading selected columns from a BigQuery table via the BigQuery Storage Read API.
 * Beginners learn to combine DIRECT_READ with column projection to reduce I/O and read faster.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline:
 *    The top-level graph object that owns all transforms and data collections.
 * 2. PCollection:
 *    An immutable, potentially distributed dataset passed between transforms.
 * 3. BigQueryIO.readTableRows():
 *    A built-in source transform that reads rows from BigQuery as TableRow objects.
 * 4. Method.DIRECT_READ and withSelectedFields():
 *    Streams only the requested columns in parallel through the BigQuery Storage Read API.
 * 5. MapElements and TypeDescriptor:
 *    Converts each TableRow into a typed MyData POJO with explicit output type information.
 */
class BigQueryReadFromTableWithBigQueryStorageAPI {
  /*
   * Reads a subset of columns from a BigQuery table using DIRECT_READ and converts each
   * TableRow into a MyData POJO.
   *
   * Input:  project, dataset, table identifiers, and an existing Pipeline.
   * Output: PCollection<MyData> containing only the projected fields for each row.
   */
  public static PCollection<MyData> readFromTableWithBigQueryStorageAPI(
      String project, String dataset, String table, Pipeline pipeline) {

    // String project = "my-project-id";
    // String dataset = "my_bigquery_dataset_id";
    // String table = "my_bigquery_table_id";

    // Pipeline pipeline = Pipeline.create();

    // Define the read and conversion transforms lazily; nothing executes until pipeline.run().
    PCollection<MyData> rows =
        pipeline
            .apply(
                "Read from BigQuery table",
                BigQueryIO.readTableRows()
                    .from(String.format("%s:%s.%s", project, dataset, table))
                    // DIRECT_READ uses the Storage Read API for faster, parallelized column reads.
                    .withMethod(Method.DIRECT_READ)
                    // Project only needed columns to minimize bytes read and serialized.
                    .withSelectedFields(
                        Arrays.asList(
                            "string_field",
                            "int64_field",
                            "float64_field",
                            "numeric_field",
                            "bool_field",
                            "bytes_field",
                            "date_field",
                            "datetime_field",
                            "time_field",
                            "timestamp_field",
                            "geography_field",
                            "array_field",
                            "struct_field")))
            .apply(
                "TableRows to MyData",
                // Convert each generic TableRow into a typed MyData POJO.
                MapElements.into(TypeDescriptor.of(MyData.class)).via(MyData::fromTableRow));

    return rows;
  }
}
// [END bigquery_read_from_table_with_bigquery_storage_api]
