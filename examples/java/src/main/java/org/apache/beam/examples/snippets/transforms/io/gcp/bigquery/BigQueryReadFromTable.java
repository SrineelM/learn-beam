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

// [START bigquery_read_from_table]

import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyData;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;

/*
 * Purpose:
 * Demonstrates how to read an entire BigQuery table directly using BigQueryIO.readTableRows().
 * Beginners learn how to reference a table spec and map generic TableRow records to a POJO.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline:
 *    The top-level graph object that owns all transforms and data collections.
 * 2. PCollection:
 *    An immutable, potentially distributed dataset passed between transforms.
 * 3. BigQueryIO.readTableRows():
 *    A built-in source transform that reads rows from a BigQuery table as TableRow objects.
 * 4. MapElements and TypeDescriptor:
 *    Applies a 1-to-1 conversion function while telling Beam the exact output Java type.
 */
class BigQueryReadFromTable {
  /*
   * Reads all rows from a specified BigQuery table and converts each TableRow into a MyData POJO.
   *
   * Input:  project, dataset, table identifiers, and an existing Pipeline.
   * Output: PCollection<MyData> representing every row read from the table.
   */
  public static PCollection<MyData> readFromTable(
      String project, String dataset, String table, Pipeline pipeline) {

    // String project = "my-project-id";
    // String dataset = "my_bigquery_dataset_id";
    // String table = "my_bigquery_table_id";

    // Pipeline pipeline = Pipeline.create();

    // Register the read and map steps lazily; execution happens only when pipeline.run() is called.
    PCollection<MyData> rows =
        pipeline
            .apply(
                "Read from BigQuery query",
                // BigQuery table specs use "project:dataset.table" (or "project.dataset.table").
                BigQueryIO.readTableRows().from(String.format("%s:%s.%s", project, dataset, table)))
            .apply(
                "TableRows to MyData",
                // Convert generic BigQuery TableRow objects into a typed POJO with AvroCoder.
                MapElements.into(TypeDescriptor.of(MyData.class)).via(MyData::fromTableRow));

    return rows;
  }
}
// [END bigquery_read_from_table]
