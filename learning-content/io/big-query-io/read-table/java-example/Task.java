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
//   name: read-table
//   description: BigQueryIO read table example.
//   multifile: false
//   never_run: true
//   always_run: true
//   context_line: 56
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import com.google.api.services.bigquery.model.TableRow;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryOptions;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Sample;
import org.apache.beam.sdk.values.PCollection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO.TypedRead;


/*
 * Purpose: Reads rows directly from a public BigQuery weather stations table using the
 * Storage Read API, takes a random sample of 5 rows, and logs them.
 *
 * Apache Beam concepts used in this example:
 * 1. BigQueryOptions:
 *    Configures the GCP project ID used to execute BigQuery jobs.
 * 2. BigQueryIO.readTableRows() with DIRECT_READ:
 *    Reads a BigQuery table in parallel via the Storage Read API into a PCollection<TableRow>.
 * 3. Sample.fixedSizeGlobally() & Flatten.iterables():
 *    Limits output to 5 random TableRow elements and unpacks the Iterable back into individual elements.
 * 4. ParDo & DoFn:
 *    Logs each sampled TableRow in parallel.
 * 5. Lazy execution:
 *    pipeline.run() triggers execution of the constructed DAG.
 */
public class Task {

    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Configures BigQueryOptions, reads from apache-beam-testing.samples.weather_stations,
     * samples 5 rows, logs them, and runs the pipeline.
     */
    public static void main(String[] args) {
        LOG.info("Running Task");
        // Parse CLI args into PipelineOptions and set the GCP project via BigQueryOptions.
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        options.as(BigQueryOptions.class).setProject("apache-beam-testing");

        Pipeline pipeline = Pipeline.create(options);

        /*
         * BigQueryIO.readTableRows().from("bucket.project-id.table") reads from the specified BigQuery table, and outputs a
         * PCollection of TableRow objects. Each TableRow represents a row in the BigQuery table.
         * The .apply("Log words", ParDo.of(new LogOutput<>())) line applies a ParDo transform that logs each row. This is done using the LogOutput class, a custom DoFn (element-wise function).
         * LogOutput class: This is a custom DoFn that logs each element in the input PCollection. This is used to inspect the data in the pipeline for debugging or monitoring purposes.
         */

        // TypedRead.Method.DIRECT_READ uses the BigQuery Storage Read API for faster, parallel reads.
        PCollection<TableRow> pCollection = pipeline
                .apply("ReadFromBigQuery", BigQueryIO.readTableRows().from("apache-beam-testing.samples.weather_stations").withMethod(TypedRead.Method.DIRECT_READ));

        // Sample.fixedSizeGlobally(5) limits output to 5 rows as a single Iterable; Flatten.iterables() unpacks them.
        final PTransform<PCollection<TableRow>, PCollection<Iterable<TableRow>>> sample = Sample.fixedSizeGlobally(5);

        PCollection<TableRow> limitedPCollection = pCollection.apply(sample).apply(Flatten.iterables());


        limitedPCollection
                .apply("Log words", ParDo.of(new LogOutput<>()));



        // Lazy execution: the pipeline executes only when run() is called.
        pipeline.run();
    }

    /*
     * Generic static DoFn that logs each element with a configurable prefix.
     * Input: T (e.g., TableRow). Output: none emitted (terminal logging sink).
     */
    // Static (serializable) DoFn that logs each element passing through it.
    static class LogOutput<T> extends DoFn<T, T> {
        private final String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }
}