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
package org.apache.beam.examples.complete;

import java.net.URI;
import java.util.Arrays;
import org.apache.beam.sdk.coders.StringDelegateCoder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.Distinct;
import org.apache.beam.sdk.transforms.Keys;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Tests of {@link TfIdf}. */
/*
 * Purpose: Unit tests the TfIdf ComputeTfIdf composite transform over tiny in-memory documents.
 * Beginners learn how to register a StringDelegateCoder for URI keys and chain Keys/Distinct.
 *
 * Apache Beam concepts used in this file:
 * 1. CoderRegistry & StringDelegateCoder:
 *    Registers a serializer for java.net.URI so Beam can pass URI keys between transforms.
 * 2. TestPipeline & Create.of:
 *    Seeds three small (URI, text) document pairs directly in memory for fast local testing.
 * 3. Composite PTransform Testing:
 *    Applies TfIdf.ComputeTfIdf followed by Keys.create() and Distinct.create() to inspect output words.
 * 4. PAssert:
 *    Verifies all unique words from the input documents appear in any order.
 */
@RunWith(JUnit4.class)
public class TfIdfTest {

  // JUnit rule creating a fresh TestPipeline per test and ensuring run() is invoked.
  @Rule public TestPipeline pipeline = TestPipeline.create();

  /** Test that the example runs. */
  @Test
  public void testTfIdf() throws Exception {

    // Register a Coder for java.net.URI so Beam can serialize URI keys across transforms.
    pipeline.getCoderRegistry().registerCoderForClass(URI.class, StringDelegateCoder.of(URI.class));

    // Feed in-memory (document URI, text) pairs into the ComputeTfIdf composite transform.
    PCollection<KV<String, KV<URI, Double>>> wordToUriAndTfIdf =
        pipeline
            .apply(
                Create.of(
                    KV.of(new URI("x"), "a b c d"),
                    KV.of(new URI("y"), "a b c"),
                    KV.of(new URI("z"), "a m n")))
            .apply(new TfIdf.ComputeTfIdf());

    PCollection<String> words = wordToUriAndTfIdf.apply(Keys.create()).apply(Distinct.create());

    // Assert every unique word across the input documents appears in the output.
    PAssert.that(words).containsInAnyOrder(Arrays.asList("a", "m", "n", "b", "c", "d"));

    // Execute the pipeline and block until PAssert finishes.
    pipeline.run().waitUntilFinish();
  }
}
