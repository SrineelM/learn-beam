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

import com.google.api.services.bigquery.model.TableRow;
import java.util.Arrays;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link TopWikipediaSessions}. */
/*
 * Purpose: Unit tests TopWikipediaSessions' ComputeTopSessions transform over in-memory TableRows.
 * Beginners learn how session windowing and monthly top-session selection are tested with PAssert.
 *
 * Apache Beam concepts used in this file:
 * 1. TestPipeline & Create.of:
 *    Constructs a local test pipeline seeded with BigQuery TableRow objects containing timestamps.
 * 2. Composite PTransform Testing:
 *    Applies ComputeTopSessions(1.0) directly to verify session merging and top-user selection.
 * 3. PAssert.containsInAnyOrder:
 *    Asserts the formatted session window bounds, edit counts, and month timestamps match expectations.
 */
@RunWith(JUnit4.class)
public class TopWikipediaSessionsTest {

  // TestPipeline JUnit rule for running unit tests locally with automatic run enforcement.
  @Rule public TestPipeline p = TestPipeline.create();

  /*
   * Seeds edit events across multiple users and two months, then verifies the top session per month.
   */
  @Test
  public void testComputeTopUsers() {

    // Create.of(...) seeds in-memory TableRow records with unix-second timestamps for sessionizing.
    PCollection<String> output =
        p.apply(
                Create.of(
                    Arrays.asList(
                        new TableRow().set("timestamp", 0).set("contributor_username", "user1"),
                        new TableRow().set("timestamp", 1).set("contributor_username", "user1"),
                        new TableRow().set("timestamp", 2).set("contributor_username", "user1"),
                        new TableRow().set("timestamp", 0).set("contributor_username", "user2"),
                        new TableRow().set("timestamp", 1).set("contributor_username", "user2"),
                        new TableRow().set("timestamp", 3601).set("contributor_username", "user2"),
                        new TableRow().set("timestamp", 3602).set("contributor_username", "user2"),
                        new TableRow()
                            .set("timestamp", 35 * 24 * 3600)
                            .set("contributor_username", "user3"))))
            .apply(new TopWikipediaSessions.ComputeTopSessions(1.0));

    // Assert the top user per month and their formatted session window bounds.
    PAssert.that(output)
        .containsInAnyOrder(
            Arrays.asList(
                "user1 : [1970-01-01T00:00:00.000Z..1970-01-01T01:00:02.000Z)"
                    + " : 3 : 1970-01-01T00:00:00.000Z",
                "user3 : [1970-02-05T00:00:00.000Z..1970-02-05T01:00:00.000Z)"
                    + " : 1 : 1970-02-01T00:00:00.000Z"));

    // Run the pipeline and wait for all PAssert verifications to finish.
    p.run().waitUntilFinish();
  }
}
