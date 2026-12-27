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
package org.apache.beam.examples.cookbook;

import com.google.api.services.bigquery.model.TableRow;
import com.google.common.collect.ImmutableList;
import org.apache.beam.examples.cookbook.BigQueryTornadoes.ExtractTornadoesFn;
import org.apache.beam.examples.cookbook.BigQueryTornadoes.FormatCountsFn;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Test case for {@link BigQueryTornadoes}. */
/*
 * Purpose: Unit tests BigQueryTornadoes' ExtractTornadoesFn and FormatCountsFn DoFns.
 * Beginners learn how to test individual DoFns with Create.of, Create.empty, and PAssert.
 *
 * Apache Beam concepts used in this file:
 * 1. TestPipeline:
 *    JUnit @Rule managing a local DirectRunner pipeline for each unit test.
 * 2. Create.of & Create.empty:
 *    Seeds in-memory TableRow/KV inputs and typed empty PCollections for edge-case testing.
 * 3. ParDo & DoFn Unit Testing:
 *    Tests ExtractTornadoesFn and FormatCountsFn in isolation without connecting to BigQuery.
 * 4. PAssert (containsInAnyOrder & empty):
 *    Checks exact emitted elements as well as boundary cases (0, Long.MAX_VALUE, Long.MIN_VALUE).
 */
@RunWith(JUnit4.class)
public class BigQueryTornadoesTest {
  // JUnit rule that creates a local TestPipeline per test and enforces p.run().
  @Rule public TestPipeline p = TestPipeline.create();

  /*
   * Verifies ExtractTornadoesFn emits the month integer when a TableRow has tornado=true.
   */
  @Test
  public void testExtractTornadoes() {
    TableRow row = new TableRow().set("month", "6").set("tornado", true);
    // Wrap a single TableRow in an in-memory PCollection using Create.of(...).
    PCollection<TableRow> input = p.apply(Create.of(ImmutableList.of(row)));
    PCollection<Integer> result = input.apply(ParDo.of(new ExtractTornadoesFn()));
    PAssert.that(result).containsInAnyOrder(6);
    p.run().waitUntilFinish();
  }

  /*
   * Verifies ExtractTornadoesFn emits nothing when a TableRow has tornado=false.
   */
  @Test
  public void testNoTornadoes() {
    TableRow row = new TableRow().set("month", 6).set("tornado", false);
    PCollection<TableRow> inputs = p.apply(Create.of(ImmutableList.of(row)));
    PCollection<Integer> result = inputs.apply(ParDo.of(new ExtractTornadoesFn()));
    // PAssert.empty() asserts the DoFn emitted zero elements for a non-tornado row.
    PAssert.that(result).empty();
    p.run().waitUntilFinish();
  }

  /*
   * Verifies FormatCountsFn produces an empty output PCollection for an empty input PCollection.
   */
  @Test
  public void testEmpty() {
    // Create.empty(...) builds a typed empty PCollection to test boundary behavior.
    PCollection<KV<Integer, Long>> inputs =
        p.apply(Create.empty(new TypeDescriptor<KV<Integer, Long>>() {}));
    PCollection<TableRow> result = inputs.apply(ParDo.of(new FormatCountsFn()));
    PAssert.that(result).empty();
    p.run().waitUntilFinish();
  }

  /*
   * Verifies FormatCountsFn maps (month, count) KV pairs to TableRows, including extreme long values.
   */
  @Test
  public void testFormatCounts() {
    PCollection<KV<Integer, Long>> inputs =
        p.apply(Create.of(KV.of(3, 0L), KV.of(4, Long.MAX_VALUE), KV.of(5, Long.MIN_VALUE)));
    PCollection<TableRow> result = inputs.apply(ParDo.of(new FormatCountsFn()));
    PAssert.that(result)
        .containsInAnyOrder(
            new TableRow().set("month", 3).set("tornado_count", 0),
            new TableRow().set("month", 4).set("tornado_count", Long.MAX_VALUE),
            new TableRow().set("month", 5).set("tornado_count", Long.MIN_VALUE));
    p.run().waitUntilFinish();
  }
}
