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
//   name: Group.ByFields
//   description: Demonstration of Schema transform usage.
//   multifile: false
//   default_example: false
//   context_line: 65
//   categories:
//     - Schemas
//     - Combiners
//   complexity: BASIC
//   tags:
//     - transforms
//     - numbers

// gradle clean execute -DmainClass=org.apache.beam.examples.SchemaTransformExample
// --args="--runner=DirectRunner" -Pdirect-runner

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.Group;
import org.apache.beam.sdk.schemas.transforms.Select;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.Max;
import org.apache.beam.sdk.transforms.Min;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.Sum;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to project fields and compute grouped aggregations (min, max, sum) on Rows
 * using Apache Beam's Schema transforms. Beginners learn how named Schema fields replace manual
 * tuple handling and key/value conversions.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    `PipelineOptionsFactory.create()` builds configuration; `Pipeline.create(options)` creates the execution graph.
 * 2. Schema and Row:
 *    A `Schema` defines typed field names (`k`, `n`), and `Row` holds values conforming to that schema.
 * 3. Create:
 *    Constructs a bounded, in-memory `PCollection<Row>` from literal records.
 * 4. Select and Group:
 *    Schema-aware transforms that reorder/pick fields (`Select.fieldNames`) and group/aggregate by field name (`Group.byFieldNames`).
 * 5. CombineFn built-ins (`Min`, `Max`, `Sum`):
 *    Prebuilt associative/commutative aggregators applied per group to compute `min_n`, `max_n`, and `sum_n`.
 * 6. ParDo and DoFn:
 *    Runs per-element user code (`LogOutput`) to log and forward each resulting Row.
 * 7. Lazy execution (`pipeline.run()`):
 *    Transforms only describe the pipeline graph; execution begins when `run()` is called.
 */
/**
 * An example that uses Schema transforms to apply multiple combiners (Sum, Min, Max) on the input
 * PCollection.
 *
 * <p>For a detailed documentation of Schemas, see <a
 * href="https://beam.apache.org/documentation/programming-guide/#schemas">
 * https://beam.apache.org/documentation/programming-guide/#schemas </a>
 */
public class SchemaTransformExample {
  public static void main(String[] args) {
    // Create default PipelineOptions (uses DirectRunner unless overridden via CLI flags).
    PipelineOptions options = PipelineOptionsFactory.create();
    Pipeline pipeline = Pipeline.create(options);
    // [START main_section]
    // Define the Beam Schema so rows can be referenced by field name instead of tuple index.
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

    // Schema transforms: reorder/project fields with Select, then group and aggregate with Group.
    PCollection<Row> result =
        input
            .apply(Select.fieldNames("n", "k"))
            .apply(
                Group.<Row>byFieldNames("k")
                    .aggregateField("n", Min.ofIntegers(), "min_n")
                    .aggregateField("n", Max.ofIntegers(), "max_n")
                    .aggregateField("n", Sum.ofIntegers(), "sum_n"));
    // [END main_section]
    // Log resulting Rows using a simple pass-through DoFn.
    result.apply(ParDo.of(new LogOutput<>("PCollection values after Schema transform: ")));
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
