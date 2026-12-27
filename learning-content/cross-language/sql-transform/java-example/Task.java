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

// beam-playground:
//   name: sql-transform
//   description: Sql transform
//   multifile: false
//   context_line: 33
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to query a schema-typed PCollection<Row> using SQL via Apache Beam's SqlTransform.
 * Beginners learn how to define a Beam Schema, build Row elements, and run a SQL SELECT/WHERE query on PCOLLECTION.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    Configures default execution options and constructs the Pipeline graph.
 * 2. Beam Schema and Row:
 *    Defines named, typed fields (id: INT32, name: STRING) required for SQL querying over PCollections.
 * 3. Create.of(...).withRowSchema():
 *    Builds a bounded in-memory PCollection<Row> with the attached Schema.
 * 4. SqlTransform.query():
 *    Translates a SQL query referencing the special table name PCOLLECTION into Beam transforms.
 * 5. ParDo and DoFn:
 *    Runs LogOutput to print each Row matching the SQL predicate (id > 100).
 */
public class Task {
    /*
     * Builds and runs the SQL pipeline: creates two schema-typed Rows, filters with SQL (id > 100), and logs the result.
     */
    public static void main(String[] args) {
        // Create default PipelineOptions to configure the runner.
        PipelineOptions options = PipelineOptionsFactory.create();

        // Create the Pipeline object with the options we defined above
        Pipeline pipeline = Pipeline.create(options);

        // SqlTransform requires a Beam Schema on the input PCollection so it can map fields to SQL columns.
        Schema schema = Schema.builder()
                .addField("id", Schema.FieldType.INT32)
                .addField("name", Schema.FieldType.STRING)
                .build();

        // Create.of(...).withRowSchema(schema) attaches the Schema to the bounded PCollection<Row>.
        PCollection<Row> input = pipeline.apply(Create.of(
                Row.withSchema(schema).addValues(1, "Josh").build(),
                Row.withSchema(schema).addValues(103, "Anna").build()
        ).withRowSchema(schema));

        // SqlTransform.query() lets you transform a PCollection using SQL; "PCOLLECTION" refers to the input.
        PCollection<Row> result = input
                .apply(SqlTransform.query("SELECT id, name FROM PCOLLECTION where id > 100"));

        // ParDo logs each Row returned by the SQL query.
        result.apply(ParDo.of(new LogOutput<>("Sql result")));

        // Lazy execution: run() executes the DAG and waitUntilFinish() blocks until done.
        pipeline.run().waitUntilFinish();

    }

    /*
     * Helper DoFn that logs each Row with a configurable prefix and passes it downstream unchanged.
     */
    // Static (serializable) DoFn that logs and forwards each element.
    static class LogOutput<T> extends DoFn<T, T> {

        private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);

        private final String prefix;

        public LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
            c.output(c.element());
        }
    }
}