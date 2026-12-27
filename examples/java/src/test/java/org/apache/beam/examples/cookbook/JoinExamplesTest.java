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
import java.util.Arrays;
import java.util.List;
import org.apache.beam.examples.cookbook.JoinExamples.ExtractCountryInfoFn;
import org.apache.beam.examples.cookbook.JoinExamples.ExtractEventDataFn;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** Unit tests for {@link JoinExamples}. */
/*
 * Purpose: Unit tests the extraction DoFns and full join helper in JoinExamples using in-memory TableRows.
 * Beginners learn how to test both individual ParDo transforms and a multi-input join pipeline with PAssert.
 *
 * concepts used in this file:
 * 1. TestPipeline:
 *    JUnit @Rule managing a fresh local test pipeline and verifying run() is called.
 * 2. Create:
 *    Creates bounded in-memory PCollection<TableRow> inputs with distinct names ("CreateEvent", "CreateCC").
 * 3. ParDo & DoFn:
 *    Runs ExtractEventDataFn and ExtractCountryInfoFn to project TableRows into KV<String, String> pairs.
 * 4. PAssert:
 *    Verifies expected KV pairs and joined formatted strings regardless of element ordering.
 */
@RunWith(JUnit4.class)
public class JoinExamplesTest {

  private static final TableRow row1 =
      new TableRow()
          .set("ActionGeo_CountryCode", "VM")
          .set("SQLDATE", "20141212")
          .set("Actor1Name", "BANGKOK")
          .set("SOURCEURL", "http://cnn.com");
  private static final TableRow row2 =
      new TableRow()
          .set("ActionGeo_CountryCode", "VM")
          .set("SQLDATE", "20141212")
          .set("Actor1Name", "LAOS")
          .set("SOURCEURL", "http://www.chicagotribune.com");
  private static final TableRow row3 =
      new TableRow()
          .set("ActionGeo_CountryCode", "BE")
          .set("SQLDATE", "20141213")
          .set("Actor1Name", "AFGHANISTAN")
          .set("SOURCEURL", "http://cnn.com");
  static final TableRow[] EVENTS = new TableRow[] {row1, row2, row3};
  static final List<TableRow> EVENT_ARRAY = Arrays.asList(EVENTS);

  private static final List<KV<String, String>> PARSED_EVENTS =
      Arrays.asList(
          KV.of("VM", "Date: 20141212, Actor1: LAOS, url: http://www.chicagotribune.com"),
          KV.of("BE", "Date: 20141213, Actor1: AFGHANISTAN, url: http://cnn.com"),
          KV.of("VM", "Date: 20141212, Actor1: BANGKOK, url: http://cnn.com"));

  private static final List<KV<String, String>> PARSED_COUNTRY_CODES =
      Arrays.asList(KV.of("BE", "Belgium"), KV.of("VM", "Vietnam"));

  private static final TableRow cc1 =
      new TableRow().set("FIPSCC", "VM").set("HumanName", "Vietnam");
  private static final TableRow cc2 =
      new TableRow().set("FIPSCC", "BE").set("HumanName", "Belgium");
  static final TableRow[] CCS = new TableRow[] {cc1, cc2};
  static final List<TableRow> CC_ARRAY = Arrays.asList(CCS);

  static final String[] JOINED_EVENTS =
      new String[] {
        "Country code: VM, Country name: Vietnam, Event info: Date: 20141212, Actor1: LAOS, "
            + "url: http://www.chicagotribune.com",
        "Country code: VM, Country name: Vietnam, Event info: Date: 20141212, Actor1: BANGKOK, "
            + "url: http://cnn.com",
        "Country code: BE, Country name: Belgium, Event info: Date: 20141213, Actor1: AFGHANISTAN, "
            + "url: http://cnn.com"
      };

  // JUnit rule creating a fresh TestPipeline for each unit test method.
  @Rule public TestPipeline p = TestPipeline.create();

  /* Tests ExtractEventDataFn converts GDELT event TableRows into KV<countryCode, formattedEventInfo>. */
  @Test
  public void testExtractEventDataFn() throws Exception {
    // Seed mock event TableRows via Create.of(...) and check extracted KV pairs with PAssert.
    PCollection<KV<String, String>> output =
        p.apply(Create.of(EVENT_ARRAY)).apply(ParDo.of(new ExtractEventDataFn()));

    PAssert.that(output).containsInAnyOrder(PARSED_EVENTS);
    p.run().waitUntilFinish();
  }

  /* Tests ExtractCountryInfoFn maps country-code TableRows (e.g., {"FIPSCC":"BE","HumanName":"Belgium"}) to KV pairs. */
  @Test
  public void testExtractCountryInfoFn() throws Exception {
    // Verify country-code lookup TableRows are mapped to (code, country name) KV pairs.
    PCollection<KV<String, String>> output =
        p.apply(Create.of(CC_ARRAY)).apply(ParDo.of(new ExtractCountryInfoFn()));

    PAssert.that(output).containsInAnyOrder(PARSED_COUNTRY_CODES);
    p.run().waitUntilFinish();
  }

  /*
   * Tests JoinExamples.joinEvents(...) by feeding two separate in-memory PCollections (events and
   * country codes) and asserting the joined output strings match JOINED_EVENTS in any order.
   */
  @Test
  public void testJoin() throws java.lang.Exception {
    // Feed both collections into the join transform and assert the joined string outputs.
    PCollection<TableRow> input1 = p.apply("CreateEvent", Create.of(EVENT_ARRAY));
    PCollection<TableRow> input2 = p.apply("CreateCC", Create.of(CC_ARRAY));

    PCollection<String> output = JoinExamples.joinEvents(input1, input2);
    PAssert.that(output).containsInAnyOrder(JOINED_EVENTS);
    p.run().waitUntilFinish();
  }
}
