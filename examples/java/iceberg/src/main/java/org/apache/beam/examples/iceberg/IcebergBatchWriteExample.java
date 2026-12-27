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
package org.apache.beam.examples.iceberg;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import java.io.IOException;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.managed.Managed;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.util.Preconditions;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * This pipeline demonstrates a batch write to an Iceberg table using the BigQuery Metastore
 * catalog.
 *
 * <p>The pipeline reads from a public BigQuery table containing Google Analytics session data,
 * extracts and aggregates the total number of transactions per web browser, and writes the results
 * to a new Iceberg table managed by the BigQuery Metastore.
 *
 * <p>This example is a demonstration of the Iceberg BigQuery Metastore. For more information, see
 * the documentation at https://cloud.google.com/bigquery/docs/blms-use-dataproc.
 */
/*
 * Purpose:
 *   Runs a batch pipeline that reads BigQuery session data, sums transactions per browser, and writes to Iceberg.
 *   Beginners learn how Beam combines Managed I/O, Schemas/Rows, DoFns, Sum.longsPerKey(), and composite PTransforms.
 *
 * Apache Beam concepts used in this example:
 * 1. Managed I/O (BIGQUERY & ICEBERG):
 *    Reads from BigQuery and writes to an Iceberg BigQuery Metastore table using config maps.
 * 2. Schema & Row:
 *    Attach named, typed field definitions (BQ_SCHEMA, AGGREGATED_SCHEMA) to PCollections of Row.
 * 3. DoFn & ParDo:
 *    Element-wise transforms (ExtractBrowserTransactionsFn, FormatCountsFn) converting between Row and KV.
 * 4. Sum.longsPerKey():
 *    A built-in combine transform that shuffles by key (browser) and sums Long transaction counts.
 * 5. Composite PTransform:
 *    CountTransactions encapsulates extract -> sum -> format as a single reusable pipeline stage.
 */
public class IcebergBatchWriteExample {

  // Beam Schema defines named, typed fields for Row objects used across Managed I/O connectors.
  public static final Schema BQ_SCHEMA =
      Schema.builder().addStringField("browser").addInt64Field("transactions").build();

  // Output schema written to the target Iceberg table.
  public static final Schema AGGREGATED_SCHEMA =
      Schema.builder().addStringField("browser").addInt64Field("transaction_count").build();

  public static final String BQ_TABLE =
      "bigquery-public-data.google_analytics_sample.ga_sessions_20170801";

  /* Converts a nested BigQuery analytics Row (device.browser, totals.transactions) into a flat BQ_SCHEMA Row. */
  // Flatten nested BigQuery STRUCT fields (device, totals) into a flat Beam Row matching BQ_SCHEMA.
  private static Row flattenAnalyticsRow(Row row) {
    Row device = Preconditions.checkStateNotNull(row.getRow("device"));
    Row totals = Preconditions.checkStateNotNull(row.getRow("totals"));
    return Row.withSchema(BQ_SCHEMA)
        .withFieldValue("browser", Preconditions.checkStateNotNull(device.getString("browser")))
        .withFieldValue(
            "transactions", Preconditions.checkStateNotNull(totals.getInt64("transactions")))
        .build();
  }

  /*
   * Extracts a KV<String, Long> pair of (browser, transactions) from each input Row so Sum.longsPerKey()
   * can group and total transactions per browser.
   */
  // DoFn converts each Row into a KV<browser, transactions> pair for key-based aggregation.
  static class ExtractBrowserTransactionsFn extends DoFn<Row, KV<String, Long>> {
    @ProcessElement
    public void processElement(@Element Row row, OutputReceiver<KV<String, Long>> receiver) {
      receiver.output(
          KV.of(
              Preconditions.checkStateNotNull(row.getString("browser")),
              Preconditions.checkStateNotNull(row.getInt64("transactions"))));
    }
  }

  /* Wraps each aggregated KV<browser, total> back into a Row matching AGGREGATED_SCHEMA for Iceberg output. */
  // DoFn wraps aggregated KV totals back into schema-typed Row records.
  static class FormatCountsFn extends DoFn<KV<String, Long>, Row> {
    @ProcessElement
    public void processElement(@Element KV<String, Long> element, OutputReceiver<Row> receiver) {
      Row row =
          Row.withSchema(AGGREGATED_SCHEMA)
              .withFieldValue("browser", element.getKey())
              .withFieldValue("transaction_count", element.getValue())
              .build();
      receiver.output(row);
    }
  }

  /*
   * Composite PTransform turning PCollection<Row> (per-session) into PCollection<Row> (per-browser totals)
   * by chaining ExtractBrowserTransactionsFn -> Sum.longsPerKey() -> FormatCountsFn.
   */
  // Composite PTransform groups the extract, sum, and format steps into one reusable stage.
  static class CountTransactions extends PTransform<PCollection<Row>, PCollection<Row>> {
    @Override
    public PCollection<Row> expand(PCollection<Row> rows) {
      PCollection<KV<String, Long>> browserTransactions =
          rows.apply(ParDo.of(new ExtractBrowserTransactionsFn()));
      PCollection<KV<String, Long>> browserCounts = browserTransactions.apply(Sum.longsPerKey());
      return browserCounts.apply(ParDo.of(new FormatCountsFn()));
    }
  }

  /** Pipeline options for this example. */
  // Custom PipelineOptions interface; extends GcpOptions for --project and other GCP flags.
  public interface IcebergPipelineOptions extends GcpOptions {
    @Description(
        "Warehouse location where the table's data will be written to. "
            + "As of 07/14/25 BigLake only supports Single Region buckets")
    @Validation.Required
    @Default.String("gs://analytics_warehouse")
    String getWarehouse();

    void setWarehouse(String warehouse);

    @Description("The Iceberg table to write to, in the format 'dataset.table'.")
    @Validation.Required
    @Default.String("analytics_dataset.transactions_by_browser")
    String getIcebergTable();

    void setIcebergTable(String value);

    @Description("The name of the catalog to use.")
    @Validation.Required
    @Default.String("analytics")
    String getCatalogName();

    void setCatalogName(String catalogName);

    @Description("The implementation of the Iceberg catalog.")
    @Default.String("org.apache.iceberg.gcp.bigquery.BigQueryMetastoreCatalog")
    String getCatalogImpl();

    void setCatalogImpl(String catalogImpl);

    @Description("The GCP location for the BigQuery Metastore.")
    @Default.String("us-central1")
    String getGcpLocation();

    void setGcpLocation(String gcpLocation);

    @Description("The implementation of the Iceberg FileIO.")
    @Default.String("org.apache.iceberg.gcp.gcs.GCSFileIO")
    String getIoImpl();

    void setIoImpl(String ioImpl);
  }

  /**
   * Main entry point for the pipeline.
   *
   * @param args Command line arguments
   * @throws IOException if there's an issue with the pipeline setup
   */
  public static void main(String[] args) throws IOException {
    // Parse and validate command-line flags into typed PipelineOptions.
    IcebergPipelineOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(IcebergPipelineOptions.class);

    final String tableIdentifier = options.getIcebergTable();
    final String warehouseLocation = options.getWarehouse();
    final String catalogName = options.getCatalogName();
    final String projectName = options.getProject();
    final String catalogImpl = options.getCatalogImpl();
    final String gcpLocation = options.getGcpLocation();
    final String ioImpl = options.getIoImpl();

    // Managed I/O configuration maps for the Iceberg catalog and sink table.
    Map<String, String> catalogProps =
        ImmutableMap.<String, String>builder()
            .put("warehouse", warehouseLocation)
            .put("catalog-impl", catalogImpl)
            .put("gcp_project", projectName)
            .put("gcp_location", gcpLocation)
            .put("io-impl", ioImpl)
            .build();

    Map<String, Object> icebergWriteConfig =
        ImmutableMap.<String, Object>builder()
            .put("table", tableIdentifier)
            .put("catalog_properties", catalogProps)
            .put("catalog_name", catalogName)
            .build();

    Map<String, Object> bigQueryReadConfig =
        ImmutableMap.<String, Object>builder()
            .put("table", BQ_TABLE)
            .put("fields", ImmutableList.of("device.browser", "totals.transactions"))
            .put("row_restriction", "totals.transactions is not null")
            .build();

    Pipeline p = Pipeline.create(options);

    // Batch pipeline: Managed BigQuery read -> flatten -> sum per browser -> Managed Iceberg write.
    p.apply("ReadFromBigQuery", Managed.read(Managed.BIGQUERY).withConfig(bigQueryReadConfig))
        // Named output PCollection from BigQuery Managed read.
        .get("output")
        .apply(
            "Flatten",
            MapElements.into(TypeDescriptors.rows())
                .via(IcebergBatchWriteExample::flattenAnalyticsRow))
        // Attach the Beam Schema so downstream transforms know field names and types.
        .setRowSchema(BQ_SCHEMA)
        .apply("CountTransactions", new CountTransactions())
        .setRowSchema(AGGREGATED_SCHEMA)
        .apply("WriteToIceberg", Managed.write(Managed.ICEBERG).withConfig(icebergWriteConfig));

    // Execute the pipeline and block until completion (batch job).
    p.run().waitUntilFinish();
  }
}
