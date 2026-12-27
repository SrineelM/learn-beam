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
/*
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// beam-playground:
//   name: read-query
//   description: BigQuery read query example.
//   multifile: false
//   context_line: 56
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import com.google.api.services.bigquery.model.TableRow;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/*
 * Purpose: Shows the structure of a Beam job that queries BigQuery with Standard SQL using
 * BigQueryIO.readTableRows().fromQuery() and logs each returned TableRow.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions & withValidation():
 *    Parses and validates command-line arguments before constructing the Pipeline.
 * 2. Pipeline:
 *    Represents the data processing graph executed by the runner.
 * 3. BigQueryIO.readTableRows().fromQuery() (commented template):
 *    Runs a Standard SQL query and emits results as a PCollection<TableRow>.
 * 4. ParDo & DoFn:
 *    Logs and forwards each element in parallel across the PCollection.
 * 5. Lazy execution:
 *    pipeline.run().waitUntilFinish() submits the DAG and waits for completion.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    private static final String WEATHER_SAMPLES_QUERY =
            "select * from `clouddataflow-readonly.samples.weather_stations`";

    /*
     * Attaches the BigQuery SQL query read and logging transforms to the pipeline.
     * Note: the BigQueryIO block is commented out because it requires valid GCP credentials.
     */
    public static void applyBigQueryTornadoes(Pipeline p) {
        // BigQueryIO.readTableRows().fromQuery(...) executes a SQL query using Standard SQL
        // and emits each result row as a TableRow in a PCollection (commented out because it requires GCP credentials).
        /*TypedRead<TableRow> bigqueryIO =
                BigQueryIO.readTableRows()
                        .fromQuery(WEATHER_SAMPLES_QUERY)
                        .usingStandardSql();


        PCollection<TableRow> rowsFromBigQuery = p.apply(bigqueryIO);

        rowsFromBigQuery
                .apply(ParDo.of(new LogOutput<>("Result: ")));*/
    }

    /*
     * Creates the Pipeline from options, attaches transforms, and waits until it finishes.
     * Input: PipelineOptions. Output: executes the DAG on the configured runner.
     */
    // Create the Pipeline from options, attach transforms, and block until execution completes.
    public static void runBigQueryTornadoes(PipelineOptions options) {
        Pipeline p = Pipeline.create(options);
        applyBigQueryTornadoes(p);
        p.run().waitUntilFinish();
    }

    /*
     * Parses CLI arguments into PipelineOptions and delegates to runBigQueryTornadoes().
     */
    public static void main(String[] args) {
        // Parse and validate CLI arguments into PipelineOptions.
        PipelineOptions options =
                PipelineOptionsFactory.fromArgs(args).withValidation().as(PipelineOptions.class);
        runBigQueryTornadoes(options);
    }

    /*
     * Pass-through DoFn that logs each incoming element with a prefix and emits it downstream.
     * Input: T (e.g., TableRow). Output: T (same element).
     */
    // Static (serializable) DoFn that logs and forwards each element.
    static class LogOutput<T> extends DoFn<T, T> {
        private final String prefix;

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) {
            LOG.info(prefix + c.element());
            c.output(c.element());
        }
    }
}
