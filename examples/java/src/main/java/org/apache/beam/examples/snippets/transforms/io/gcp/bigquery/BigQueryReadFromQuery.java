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

// [START bigquery_read_from_query]

import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyData;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

/*
 * Purpose:
 * Demonstrates how to query a BigQuery table using Standard SQL and map results into a typed POJO.
 * Beginners learn how to combine BigQueryIO.readTableRows() with MapElements and TypeDescriptor.
 *
 * Apache Beam concepts used in this example:
 * 1. BigQueryIO.readTableRows():
 *    Executes a Standard SQL query against BigQuery and emits a PCollection<TableRow>.
 * 2. MapElements and TypeDescriptor:
 *    Transforms each TableRow into a MyData instance while preserving output type information for coders.
 */
class BigQueryReadFromQuery {
  /*
   * Adds a BigQuery query read and TableRow-to-MyData mapping to the supplied Pipeline,
   * returning the resulting PCollection<MyData>.
   */
  public static PCollection<MyData> readFromQuery(
      String project, String dataset, String table, Pipeline pipeline) {

    // String project = "my-project-id";
    // String dataset = "my_bigquery_dataset_id";
    // String table = "my_bigquery_table_id";

    // Pipeline pipeline = Pipeline.create();

    PCollection<MyData> rows =
        pipeline
            .apply(
                "Read from BigQuery query",
                BigQueryIO.readTableRows()
                    // Execute a SQL query and materialize results into a PCollection<TableRow>.
                    .fromQuery(String.format("SELECT * FROM `%s.%s.%s`", project, dataset, table))
                    // Standard SQL supports backtick-quoted table names and full SQL syntax.
                    .usingStandardSql())
            .apply(
                "TableRows to MyData",
                // TypeDescriptor preserves the output type for Beam's coder inference.
                MapElements.into(TypeDescriptor.of(MyData.class)).via(MyData::fromTableRow));

    return rows;
  }
}
// [END bigquery_read_from_query]
