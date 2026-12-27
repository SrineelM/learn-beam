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

import java.util.Arrays;
import java.util.List;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link Distinct}. */
/*
 * Purpose: Unit tests Apache Beam's built-in Distinct transform on both populated and empty string collections.
 * Beginners learn how to specify coders with Create.of(), apply Distinct.create(), and assert outputs with PAssert.
 *
 * concepts used in this file:
 * 1. TestPipeline:
 *    JUnit @Rule that creates a fresh local pipeline per test and verifies run() executes.
 * 2. Create & StringUtf8Coder:
 *    Builds an in-memory PCollection<String> with an explicit UTF-8 coder for serialization (required for empty lists too).
 * 3. Distinct:
 *    Built-in transform that deduplicates elements across a PCollection without preserving order.
 * 4. PAssert:
 *    Validates PCollection contents using containsInAnyOrder(...) and empty().
 */
@RunWith(JUnit4.class)
public class DistinctExampleTest {

  // JUnit rule creating a fresh TestPipeline per test and validating that run() is called.
  @Rule public TestPipeline p = TestPipeline.create();

  /*
   * Feeds ["k1", "k5", "k5", "k2", "k1", "k2", "k3"] into Distinct.create() and verifies that only
   * unique keys ["k1", "k5", "k2", "k3"] remain, regardless of order.
   */
  @Test
  public void testDistinct() {
    List<String> strings = Arrays.asList("k1", "k5", "k5", "k2", "k1", "k2", "k3");

    // Seed an in-memory PCollection with duplicate strings using an explicit UTF-8 coder.
    PCollection<String> input = p.apply(Create.of(strings).withCoder(StringUtf8Coder.of()));

    PCollection<String> output = input.apply(Distinct.create());

    // Verify duplicates are removed regardless of element order.
    PAssert.that(output).containsInAnyOrder("k1", "k5", "k2", "k3");
    p.run().waitUntilFinish();
  }

  /* Verifies that Distinct.create() on an empty PCollection<String> outputs an empty PCollection. */
  @Test
  public void testDistinctEmpty() {
    List<String> strings = Arrays.asList();

    PCollection<String> input = p.apply(Create.of(strings).withCoder(StringUtf8Coder.of()));

    PCollection<String> output = input.apply(Distinct.create());

    // Verify Distinct on an empty PCollection produces an empty output.
    PAssert.that(output).empty();
    p.run().waitUntilFinish();
  }
}
