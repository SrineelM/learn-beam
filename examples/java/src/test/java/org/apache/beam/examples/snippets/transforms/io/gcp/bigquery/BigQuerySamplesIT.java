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
package org.apache.beam.examples.snippets.transforms.io.gcp.bigquery;

import static org.apache.beam.sdk.io.gcp.testing.BigtableUtils.TEMP_DATASET_PREFIX;
import static org.junit.Assert.assertEquals;

import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQuery.DatasetDeleteOption;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.DatasetInfo;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.QueryJobConfiguration;
import java.math.BigDecimal;
import java.security.SecureRandom;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyData;
import org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQueryMyData.MyStruct;
import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.FlatMapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/**
 * Integration tests for BigQuery samples.
 *
 * <p>To run locally:
 *
 * <pre>{@code
 * ./gradlew integrationTest -p examples/java/ --info \
 *   --tests org.apache.beam.examples.snippets.transforms.io.gcp.bigquery.BigQuerySamplesIT \
 *   -DintegrationTestPipelineOptions='["--tempLocation=gs://YOUR-BUCKET/temp"]' \
 *   -DintegrationTestRunner=direct
 * }</pre>
 */
/*
 * Purpose: Runs an integration test verifying BigQuery write and read snippets (table, query, and Storage API) across rich data types.
 * Beginners learn how to round-trip complex BigQuery schemas (strings, numerics, dates, arrays, structs) through multiple Beam pipelines.
 *
 * concepts used in this file:
 * 1. TestPipeline (multiple @Rule instances):
 *    Uses separate pipelines for writing and each BigQuery read mode (table, query, Storage API).
 * 2. GcpOptions:
 *    Reads the target GCP project ID used to create and delete a temporary BigQuery dataset.
 * 3. Create & FlatMapElements:
 *    Writes a TableRow via Create.of and flattens read MyData objects into key:value strings for comparison.
 * 4. PAssert:
 *    Verifies every BigQuery read method reproduces the exact expected set of formatted field strings.
 */
@RunWith(JUnit4.class)
public class BigQuerySamplesIT {
  private static final String PROJECT =
      TestPipeline.testingPipelineOptions().as(GcpOptions.class).getProject();
  private static final BigQuery BIGQUERY =
      BigQueryOptions.newBuilder().setProjectId(PROJECT).build().getService();
  private static final String DATASET =
      TEMP_DATASET_PREFIX
          + "samples_"
          + System.currentTimeMillis()
          + "_"
          + new SecureRandom().nextInt(32);

  // Separate TestPipeline rules for the write step and each read variant (table, query, Storage API).
  @Rule public final transient TestPipeline writePipeline = TestPipeline.create();
  @Rule public final transient TestPipeline readTablePipeline = TestPipeline.create();
  @Rule public final transient TestPipeline readQueryPipeline = TestPipeline.create();
  @Rule public final transient TestPipeline readBQStorageAPIPipeline = TestPipeline.create();
  @Rule public final TestName testName = new TestName();

  /* Creates a temporary BigQuery dataset shared by all test methods in this class. */
  @BeforeClass
  public static void beforeAll() throws Exception {
    // Create a temporary BigQuery dataset shared by the test methods.
    BIGQUERY.create(DatasetInfo.newBuilder(PROJECT, DATASET).build());
  }

  /* Deletes the temporary BigQuery dataset and all of its tables after tests finish. */
  @AfterClass
  public static void afterAll() {
    // Clean up the temporary BigQuery dataset and its tables after all tests finish.
    BIGQUERY.delete(DatasetId.of(PROJECT, DATASET), DatasetDeleteOption.deleteContents());
  }

  /*
   * Writes a rich TableRow covering 13 BigQuery types to a temporary table, verifies it via the
   * BigQuery client library, and then reads it back with three Beam BigQueryIO read approaches.
   */
  @Test
  public void testTableIO() throws Exception {
    String table = testName.getMethodName();

    // ===--- Test 1: createTableRow + writeToTable ---===\\
    // The rest of the tests depend on this since this is the one that writes
    // the contents into the BigQuery table, which the other tests then read.
    TableSchema schema = BigQuerySchemaCreate.createSchema();
    PCollection<TableRow> rows =
        writePipeline.apply(Create.of(Arrays.asList(BigQueryTableRowCreate.createTableRow())));
    BigQueryWriteToTable.writeToTable(PROJECT, DATASET, table, schema, rows);
    writePipeline.run().waitUntilFinish();

    // Check that the BigQuery table has the data using the BigQuery Client Library.
    String query = String.format("SELECT * FROM `%s.%s.%s`", PROJECT, DATASET, table);
    List<String> queryResults =
        StreamSupport.stream(
                BIGQUERY.query(QueryJobConfiguration.of(query)).iterateAll().spliterator(), false)
            .flatMap(values -> fieldValueListToStrings(values).stream())
            .collect(Collectors.toList());
    assertEquals(expected, queryResults);

    // ===--- Test 2: readFromTable ---=== \\
    readAndCheck(BigQueryReadFromTable.readFromTable(PROJECT, DATASET, table, readTablePipeline));
    readTablePipeline.run().waitUntilFinish();

    // ===--- Test 3: readFromQuery ---=== \\
    readAndCheck(BigQueryReadFromQuery.readFromQuery(PROJECT, DATASET, table, readQueryPipeline));
    readQueryPipeline.run().waitUntilFinish();

    // ===--- Test 4: readFromTableWithBigQueryStorageAPI ---=== \\
    readAndCheck(
        BigQueryReadFromTableWithBigQueryStorageAPI.readFromTableWithBigQueryStorageAPI(
            PROJECT, DATASET, table, readBQStorageAPIPipeline));
    readBQStorageAPIPipeline.run().waitUntilFinish();
  }

  // -- Helper methods -- \\
  // Helper that converts read MyData rows to strings and checks them with PAssert.
  private static void readAndCheck(PCollection<MyData> rows) {
    PCollection<String> contents =
        rows.apply(
            FlatMapElements.into(TypeDescriptors.strings())
                .via(BigQuerySamplesIT::myDataToStrings));
    PAssert.that(contents).containsInAnyOrder(expected);
  }

  private static List<String> expected =
      Arrays.asList(
          "string: UTF-8 strings are supported! 🌱🌳🌍",
          "int64: 432",
          "float64: 3.14159265",
          "numeric: 1234.56",
          "bool: true",
          "bytes: VVRGLTggYnl0ZSBzdHJpbmcg8J+MsfCfjLPwn4yN",
          "date: 2020-03-19",
          "datetime: 2020-03-19T20:41:25.123",
          "time: 20:41:25.123",
          "timestamp: 2020-03-20T03:41:42.123Z",
          "geography: POINT(30 10)",
          "array: [1, 2, 3, 4]",
          "struct: {string: Text 🌱🌳🌍, int64: 42}");

  /* Formats a MyData domain object into a list of "type: value" strings for consistent comparison. */
  private static List<String> myDataToStrings(MyData data) {
    return Arrays.asList(
        String.format("string: %s", data.myString),
        String.format("int64: %d", data.myInt64),
        String.format("float64: %.8f", data.myFloat64),
        String.format("numeric: %.2f", data.myNumeric.doubleValue()),
        String.format("bool: %s", data.myBoolean),
        String.format("bytes: %s", Base64.getEncoder().encodeToString(data.myBytes)),
        String.format("date: %s", data.myDate),
        String.format("datetime: %s", data.myDateTime),
        String.format("time: %s", data.myTime),
        String.format("timestamp: %s", data.myTimestamp),
        String.format("geography: %s", data.myGeography),
        String.format("array: %s", data.myArray),
        String.format(
            "struct: {string: %s, int64: %s}",
            data.myStruct.stringValue, data.myStruct.int64Value));
  }

  /* Converts a BigQuery client library FieldValueList row into MyData and formats it as strings. */
  private static List<String> fieldValueListToStrings(FieldValueList row) {
    MyData data = new MyData();

    data.myString = row.get("string_field").getStringValue();
    data.myInt64 = row.get("int64_field").getLongValue();
    data.myFloat64 = row.get("float64_field").getDoubleValue();
    data.myNumeric = new BigDecimal(row.get("numeric_field").getDoubleValue());
    data.myBoolean = row.get("bool_field").getBooleanValue();
    data.myBytes = Base64.getDecoder().decode(row.get("bytes_field").getStringValue());

    data.myDate = LocalDate.parse(row.get("date_field").getStringValue()).toString();
    data.myDateTime = LocalDateTime.parse(row.get("datetime_field").getStringValue()).toString();
    data.myTime = LocalTime.parse(row.get("time_field").getStringValue()).toString();
    data.myTimestamp =
        Instant.ofEpochMilli(
                (long) (Double.parseDouble(row.get("timestamp_field").getStringValue()) * 1000.0))
            .toString();

    data.myGeography = row.get("geography_field").getStringValue();

    data.myArray =
        row.get("array_field").getRepeatedValue().stream()
            .map(FieldValue::getLongValue)
            .collect(Collectors.toList());

    FieldValueList structValues = row.get("struct_field").getRecordValue();
    data.myStruct = new MyStruct();
    data.myStruct.stringValue = structValues.get(0).getStringValue();
    data.myStruct.int64Value = structValues.get(1).getLongValue();

    return myDataToStrings(data);
  }
}
