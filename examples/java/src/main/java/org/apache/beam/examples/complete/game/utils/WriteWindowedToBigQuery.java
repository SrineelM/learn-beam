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
package org.apache.beam.examples.complete.game.utils;

import com.google.api.services.bigquery.model.TableRow;
import java.util.Map;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.CreateDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.Write.WriteDisposition;
import org.apache.beam.sdk.io.gcp.bigquery.InsertRetryPolicy;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.DoFn.Timestamp;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;

/**
 * Generate, format, and write BigQuery table row information. Subclasses {@link WriteToBigQuery} to
 * require windowing; so this subclass may be used for writes that require access to the context's
 * window information.
 */
/*
 * Purpose:
 * Converts windowed PCollection elements into BigQuery TableRow objects and writes them to BigQuery.
 * Beginners learn how to extend a reusable sink PTransform to expose window, timestamp, and pane metadata.
 *
 * concepts used in this file:
 * 1. PTransform<PCollection<T>, PDone>:
 *    A terminal sink transform that consumes a PCollection and writes data to an external system.
 * 2. DoFn with @Timestamp, PaneInfo, and BoundedWindow:
 *    Reads event-time and trigger firing context alongside each element when building output rows.
 * 3. BigQueryIO.writeTableRows():
 *    Streams or loads TableRow records into BigQuery with schema, create/write dispositions, and retry policy.
 */
public class WriteWindowedToBigQuery<T> extends WriteToBigQuery<T> {

  public WriteWindowedToBigQuery(
      String projectId, String datasetId, String tableName, Map<String, FieldInfo<T>> fieldInfo) {
    super(projectId, datasetId, tableName, fieldInfo);
  }

  /** Convert each key/score pair into a BigQuery TableRow. */
  protected class BuildRowFn extends DoFn<T, TableRow> {
    // Provides event timestamp, PaneInfo (speculative vs on-time vs late), and window metadata to field functions.
    @ProcessElement
    public void processElement(
        @Element T element,
        @Timestamp org.joda.time.Instant timestamp,
        PaneInfo pane,
        BoundedWindow window,
        OutputReceiver<TableRow> receiver) {

      TableRow row = new TableRow();
      for (Map.Entry<String, FieldInfo<T>> entry : fieldInfo.entrySet()) {
        String key = entry.getKey();
        FieldInfo<T> fcnInfo = entry.getValue();
        row.set(key, fcnInfo.getFieldFn().apply(element, window, timestamp, pane));
      }
      receiver.output(row);
    }
  }

  /*
   * Expands the sink by converting each element (with window context) into a TableRow
   * and appending it to the configured BigQuery table with transient-error retries.
   */
  @Override
  public PDone expand(PCollection<T> teamAndScore) {
    // Terminal PTransform that returns PDone after streaming windowed rows into BigQuery.
    teamAndScore
        .apply("ConvertToRow", ParDo.of(new BuildRowFn()))
        .apply(
            BigQueryIO.writeTableRows()
                .to(getTable(projectId, datasetId, tableName))
                .withSchema(getSchema())
                // CREATE_IF_NEEDED creates the table on first write if it does not yet exist.
                .withCreateDisposition(CreateDisposition.CREATE_IF_NEEDED)
                // WRITE_APPEND preserves rows written by earlier windows.
                .withWriteDisposition(WriteDisposition.WRITE_APPEND)
                .withFailedInsertRetryPolicy(InsertRetryPolicy.retryTransientErrors()));
    return PDone.in(teamAndScore.getPipeline());
  }
}
