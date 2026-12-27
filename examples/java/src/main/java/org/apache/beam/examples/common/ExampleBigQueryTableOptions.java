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
package org.apache.beam.examples.common;

import com.google.api.services.bigquery.model.TableSchema;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.DefaultValueFactory;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;

/*
 * Purpose:
 * Defines reusable PipelineOptions for configuring BigQuery dataset, table, and schema in Beam examples.
 * Beginners learn how to extend GcpOptions, declare CLI flags with @Description/@Default, and compute defaults dynamically.
 *
 * Apache Beam concepts used in this file:
 * 1. PipelineOptions and GcpOptions:
 *    Interfaces whose getter/setter pairs become CLI flags; extending GcpOptions inherits --project and GCP settings.
 * 2. @Description and @Default annotations:
 *    Document flags in --help output and assign static default values when the user omits a flag.
 * 3. DefaultValueFactory and @Default.InstanceFactory:
 *    Computes a default option value at runtime from other resolved options (here deriving table name from job name).
 */
/**
 * Options that can be used to configure BigQuery tables in Beam examples. The project defaults to
 * the project being used to run the example.
 */
// Extending GcpOptions inherits GCP settings such as --project.
// Beam generates CLI flags from getter/setter pairs on PipelineOptions interfaces.
public interface ExampleBigQueryTableOptions extends GcpOptions {
  // @Description provides help text for --help; @Default.String sets the default CLI value.
  /*
   * Returns the target BigQuery dataset ID (CLI flag: --bigQueryDataset, default: "beam_examples").
   */
  @Description("BigQuery dataset name")
  @Default.String("beam_examples")
  String getBigQueryDataset();

  void setBigQueryDataset(String dataset);

  // @Default.InstanceFactory computes a default dynamically when no flag is supplied.
  /*
   * Returns the target BigQuery table ID (CLI flag: --bigQueryTable); defaults to the job name with '-' replaced by '_'.
   */
  @Description("BigQuery table name")
  @Default.InstanceFactory(BigQueryTableFactory.class)
  String getBigQueryTable();

  void setBigQueryTable(String table);

  // No @Default here, so the schema defaults to null unless set in code or options.
  /*
   * Returns the BigQuery TableSchema (CLI flag: --bigQuerySchema); null unless provided programmatically or via options.
   */
  @Description("BigQuery table schema")
  TableSchema getBigQuerySchema();

  void setBigQuerySchema(TableSchema schema);

  /** Returns the job name as the default BigQuery table name. */
  // DefaultValueFactory derives a default value from other resolved PipelineOptions.
  class BigQueryTableFactory implements DefaultValueFactory<String> {
    @Override
    public String create(PipelineOptions options) {
      // BigQuery table IDs allow underscores but not hyphens, so replace '-' with '_'.
      return options.getJobName().replace('-', '_');
    }
  }
}
