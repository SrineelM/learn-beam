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

import java.util.Arrays;
import java.util.List;
import org.apache.beam.examples.WordCount.CountWords;
import org.apache.beam.examples.WordCount.ExtractWordsFn;
import org.apache.beam.examples.WordCount.FormatAsTextFn;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests of WordCount. */
/*
 * Purpose: Unit tests both an individual DoFn (ExtractWordsFn) and a composite PTransform (CountWords) from WordCount.
 * Beginners learn the core Beam unit-testing pattern: Create in-memory inputs, apply transforms, assert with PAssert, and call p.run().
 *
 * concepts used in this file:
 * 1. TestPipeline:
 *    JUnit @Rule managing a local pipeline per test and ensuring run() is invoked.
 * 2. Create & StringUtf8Coder:
 *    Seeds bounded in-memory PCollection<String> data with an explicit UTF-8 coder.
 * 3. ParDo, DoFn & PTransform:
 *    Tests both a single-step ExtractWordsFn and the multi-step composite CountWords transform.
 * 4. MapElements:
 *    Formats KV<String, Long> pairs into "word: count" strings using FormatAsTextFn.
 * 5. PAssert:
 *    Asserts expected output elements regardless of order (distributed execution semantics).
 */
@RunWith(JUnit4.class)
public class WordCountTest {

  /** Example test that tests a specific {@link DoFn}. */
  /*
   * Feeds whitespace-padded strings (e.g., " some  input  words ", " ") into ExtractWordsFn and
   * asserts only non-empty word tokens are emitted, in any order.
   */
  @Test
  public void testExtractWordsFn() throws Exception {
    List<String> words = Arrays.asList(" some  input  words ", " ", " cool ", " foo", " bar");
    // Create.of(...) builds an in-memory PCollection; withCoder specifies how elements serialize.
    PCollection<String> output =
        p.apply(Create.of(words).withCoder(StringUtf8Coder.of()))
            .apply(ParDo.of(new ExtractWordsFn()));
    // PAssert checks PCollection contents without relying on element order (distributed execution).
    PAssert.that(output).containsInAnyOrder("some", "input", "words", "cool", "foo", "bar");
    // Execute the pipeline and block until all assertions finish.
    p.run().waitUntilFinish();
  }

  static final String[] WORDS_ARRAY =
      new String[] {
        "hi there", "hi", "hi sue bob",
        "hi sue", "", "bob hi"
      };

  static final List<String> WORDS = Arrays.asList(WORDS_ARRAY);

  static final String[] COUNTS_ARRAY = new String[] {"hi: 5", "there: 1", "sue: 2", "bob: 2"};

  // JUnit rule that creates a fresh Beam TestPipeline for each test and validates it ran.
  @Rule public TestPipeline p = TestPipeline.create();

  /** Example test that tests a PTransform by using an in-memory input and inspecting the output. */
  /*
   * Feeds WORDS through the composite CountWords transform and FormatAsTextFn, asserting the
   * resulting strings match COUNTS_ARRAY (e.g., "hi: 5", "bob: 2") in any order.
   */
  @Test
  public void testCountWords() throws Exception {
    // Seed the test pipeline with an in-memory collection of input lines.
    PCollection<String> input = p.apply(Create.of(WORDS).withCoder(StringUtf8Coder.of()));

    PCollection<String> output =
        input.apply(new CountWords()).apply(MapElements.via(new FormatAsTextFn()));

    // Assert the composite CountWords transform produces the expected formatted counts.
    PAssert.that(output).containsInAnyOrder(COUNTS_ARRAY);
    // Run the pipeline and wait for completion so PAssert checks are evaluated.
    p.run().waitUntilFinish();
  }
}
