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
package org.apache.beam.examples;

// beam-playground:
//   name: SqlTransform
//   description: Demonstration of SQL transform usage.
//   multifile: false
//   default_example: false
//   context_line: 62
//   categories:
//     - Beam SQL
//     - Combiners
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers

// gradle clean execute -DmainClass=org.apache.beam.examples.SqlTransformExample
// --args="--runner=DirectRunner" -Pdirect-runner

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to run a SQL aggregation query (min, max, sum grouped by key) directly over a
 * Java PCollection using Beam SqlTransform. Beginners learn how to pair a Beam Schema with SQL.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    `PipelineOptionsFactory.create()` builds configuration; `Pipeline.create(options)` creates the execution graph.
 * 2. Schema and Row:
 *    Required by Beam SQL to map `Row` fields (`k`, `n`) to named SQL columns.
 * 3. Create:
 *    Constructs a bounded, in-memory `PCollection<Row>` from literal records.
 * 4. SqlTransform:
 *    Executes a standard SQL query against the input `PCollection`, which is referenced as `PCOLLECTION`.
 * 5. ParDo and DoFn:
 *    Runs per-element user code (`LogOutput`) to log and forward each output Row.
 * 6. Lazy execution (`pipeline.run()`):
 *    Transforms only describe the pipeline graph; execution begins when `run()` is called.
 */
/**
 * An example that uses Beam SQL transformation to apply multiple combiners (Min, Max, Sum) on the
 * input PCollection.
 *
 * <p>Using SQL syntax to define a transform than can be integrated in a Java pipeline.
 *
 * <p>For a detailed documentation of Beam SQL, see <a
 * href="https://beam.apache.org/documentation/dsls/sql/overview/">
 * https://beam.apache.org/documentation/dsls/sql/overview/ </a>
 */
public class SqlTransformExample {
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner unless overridden via CLI flags).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Define the Beam Schema; SqlTransform requires a schema to map fields to SQL columns.
    Schema inputSchema = Schema.builder().addInt32Field("k").addInt32Field("n").build();
    // Create an in-memory PCollection<Row> and attach the schema.
    PCollection<Row> input =
        pipeline
            .apply(
                Create.of(
                    Row.withSchema(inputSchema).addValues(1, 1).build(),
                    Row.withSchema(inputSchema).addValues(1, 5).build(),
                    Row.withSchema(inputSchema).addValues(2, 10).build(),
                    Row.withSchema(inputSchema).addValues(2, 20).build(),
                    Row.withSchema(inputSchema).addValues(3, 1).build()))
            .setRowSchema(inputSchema);

    // SqlTransform runs a SQL query directly against the input PCollection (referenced as PCOLLECTION).
    PCollection<Row> result =
        input.apply(
            SqlTransform.query(
                "select k, min(n) as min_n, max(n) as max_n, sum(n) as sum_n from PCOLLECTION group by k"));
    // [END main_section]
    // Log resulting Rows using a simple pass-through DoFn.
    result.apply(ParDo.of(new LogOutput<>("PCollection values after SQL transform: ")));
    // Execute the pipeline graph.
    pipeline.run();
  }

  /*
   * Pass-through DoFn that logs each incoming element with a prefix and emits it unchanged.
   * Uses `@ProcessElement` with `@Element` and `OutputReceiver<T>` for generic element logging.
   */
  static class LogOutput<T> extends DoFn<T, T> {
    private static final Logger LOG = LoggerFactory.getLogger(LogOutput.class);
    private final String prefix;

    public LogOutput(String prefix) {
      this.prefix = prefix;
    }

    @ProcessElement
    public void processElement(@Element T element, OutputReceiver<T> receiver) throws Exception {
      LOG.info("{}{}", prefix, element);
      receiver.output(element);
    }
  }
}
