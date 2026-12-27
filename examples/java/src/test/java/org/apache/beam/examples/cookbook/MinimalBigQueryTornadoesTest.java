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
import org.apache.beam.examples.cookbook.MinimalBigQueryTornadoes.ExtractTornadoesFn;
import org.apache.beam.examples.cookbook.MinimalBigQueryTornadoes.FormatCountsFn;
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

/** Test case for {@link MinimalBigQueryTornadoes}. */
/*
 * Purpose: Unit tests the tornado-extraction and count-formatting DoFns in MinimalBigQueryTornadoes.
 * Beginners learn how to test filtering, empty inputs with TypeDescriptor, and numeric edge values in Beam.
 *
 * concepts used in this file:
 * 1. TestPipeline:
 *    JUnit @Rule managing a fresh local pipeline per test and verifying run() executes.
 * 2. Create & TypeDescriptor:
 *    Creates both populated PCollections (Create.of) and typed empty PCollections (Create.empty).
 * 3. ParDo & DoFn:
 *    Applies ExtractTornadoesFn (TableRow -> Integer month) and FormatCountsFn (KV<Integer, Long> -> String).
 * 4. PAssert:
 *    Validates outputs with containsInAnyOrder(...) and empty().
 */
@RunWith(JUnit4.class)
public class MinimalBigQueryTornadoesTest {
  // JUnit rule creating a fresh TestPipeline per test and validating that run() is called.
  @Rule public TestPipeline p = TestPipeline.create();

  /* Tests ExtractTornadoesFn emits the month (6) when a TableRow has "tornado" set to true. */
  @Test
  public void testExtractTornadoes() {
    TableRow row = new TableRow().set("month", "6").set("tornado", true);
    // Wrap a single mock TableRow in an in-memory PCollection using Create.of(...).
    PCollection<TableRow> input = p.apply(Create.of(ImmutableList.of(row)));
    PCollection<Integer> result = input.apply(ParDo.of(new ExtractTornadoesFn()));
    PAssert.that(result).containsInAnyOrder(6);
    p.run().waitUntilFinish();
  }

  /* Tests ExtractTornadoesFn emits nothing when "tornado" is false. */
  @Test
  public void testNoTornadoes() {
    TableRow row = new TableRow().set("month", 6).set("tornado", false);
    PCollection<TableRow> inputs = p.apply(Create.of(ImmutableList.of(row)));
    PCollection<Integer> result = inputs.apply(ParDo.of(new ExtractTornadoesFn()));
    // PAssert.empty() checks that no month is emitted when tornado is false.
    PAssert.that(result).empty();
    p.run().waitUntilFinish();
  }

  /* Tests FormatCountsFn handles a typed empty PCollection<KV<Integer, Long>> gracefully. */
  @Test
  public void testEmpty() {
    // Create.empty(...) constructs a typed empty PCollection for boundary testing.
    PCollection<KV<Integer, Long>> inputs =
        p.apply(Create.empty(new TypeDescriptor<KV<Integer, Long>>() {}));
    PCollection<String> result = inputs.apply(ParDo.of(new FormatCountsFn()));
    PAssert.that(result).empty();
    p.run().waitUntilFinish();
  }

  /* Tests FormatCountsFn formats 0L, Long.MAX_VALUE, and Long.MIN_VALUE into "<month>: <count>" strings. */
  @Test
  public void testFormatCounts() {
    PCollection<KV<Integer, Long>> inputs =
        p.apply(Create.of(KV.of(3, 0L), KV.of(4, Long.MAX_VALUE), KV.of(5, Long.MIN_VALUE)));
    PCollection<String> result = inputs.apply(ParDo.of(new FormatCountsFn()));
    PAssert.that(result).containsInAnyOrder("3: 0", "4: " + Long.MAX_VALUE, "5: " + Long.MIN_VALUE);
    p.run().waitUntilFinish();
  }
}
