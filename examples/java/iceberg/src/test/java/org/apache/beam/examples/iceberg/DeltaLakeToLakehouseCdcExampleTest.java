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
package org.apache.beam.examples.iceberg;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.apache.beam.examples.iceberg.DeltaLakeToLakehouseCdcExample.Options;
import org.apache.beam.examples.iceberg.DeltaLakeToLakehouseCdcUtils.LakehouseTableSpec;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.metrics.MetricResults;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.joda.time.Duration;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/*
 * Purpose:
 * Unit tests verifying configuration building and job-waiting behavior for
 * DeltaLakeToLakehouseCdcExample. Beginners learn how to test Beam PipelineOptions and
 * PipelineResult handling without launching a real distributed pipeline.
 *
 * concepts used in this file:
 * 1. PipelineOptions and PipelineOptionsFactory:
 *    Creates strongly typed option objects (`Options`) programmatically for unit testing.
 * 2. Managed I/O configuration maps:
 *    Key/value maps passed to Managed Delta CDC read and Iceberg Lakehouse write connectors.
 * 3. PipelineResult:
 *    Represents a running or completed pipeline job, including its `State` and `waitUntilFinish()`.
 */
/** Unit tests for {@link DeltaLakeToLakehouseCdcExample}. */
@RunWith(JUnit4.class)
public class DeltaLakeToLakehouseCdcExampleTest {

  /*
   * Checks that default portable-runner options produce the expected Delta CDC read config
   * (including `_change_type` and `_commit_version`) and Iceberg merge-on-read write config.
   */
  @Test
  @SuppressWarnings("unchecked")
  public void testBuildManagedConfigs() {
    // Verify default portable-runner config includes _change_type and REST catalog settings.
    Options options = PipelineOptionsFactory.as(Options.class);
    options.setDeltaTable("gs://my-delta-lake-bucket/delta_lake/employee_data/");
    options.setLakehouseTable(
        "my-gcp-project.my-lakehouse-warehouse-bucket.my_namespace.my_iceberg_table");
    options.setEqualityColumns("employee_id");
    options.setStartVersion(2L);
    options.setEndVersion(4L);

    LakehouseTableSpec spec = DeltaLakeToLakehouseCdcUtils.resolveLakehouseTableSpec(options);
    Map<String, Object> readConfig =
        DeltaLakeToLakehouseCdcExample.buildDeltaCdcReadConfig(options, spec.project);
    assertEquals("gs://my-delta-lake-bucket/delta_lake/employee_data/", readConfig.get("table"));
    assertEquals(2L, readConfig.get("start_version"));
    assertEquals(4L, readConfig.get("end_version"));
    assertEquals(
        Arrays.asList("_change_type", "_commit_version"),
        readConfig.get("include_metadata_columns"));
    Map<String, String> hadoopConfig = (Map<String, String>) readConfig.get("hadoop_config");
    assertEquals("my-gcp-project", hadoopConfig.get("fs.gs.project.id"));

    Map<String, Object> writeConfig =
        DeltaLakeToLakehouseCdcExample.buildLakehouseCdcWriteConfig(options, spec);
    assertEquals("my_namespace.my_iceberg_table", writeConfig.get("table"));
    assertEquals("merge-on-read", writeConfig.get("mode"));
    assertEquals("_commit_version", writeConfig.get("sequence_number_column"));
    assertEquals("_change_type", writeConfig.get("change_type_column"));
    assertEquals(Arrays.asList("employee_id"), writeConfig.get("equality_columns"));
    assertFalse(writeConfig.containsKey("sink_id"));
    Map<String, String> catalogProps = (Map<String, String>) writeConfig.get("catalog_properties");
    assertEquals("rest", catalogProps.get("type"));
    assertEquals("gs://my-lakehouse-warehouse-bucket", catalogProps.get("warehouse"));
    assertEquals("my-gcp-project", catalogProps.get("header.x-goog-user-project"));
  }

  /*
   * Checks that a blank `sinkId` is omitted from the write config, while a non-blank value is
   * trimmed and included as `sink_id`.
   */
  @Test
  public void testBuildLakehouseCdcWriteConfigWithSinkId() {
    Options options = PipelineOptionsFactory.as(Options.class);
    options.setDeltaTable("gs://my-delta-lake-bucket/delta_lake/employee_data/");
    options.setLakehouseTable(
        "my-gcp-project.my-lakehouse-warehouse-bucket.my_namespace.my_iceberg_table");
    options.setEqualityColumns("employee_id");
    options.setStartVersion(2L);
    options.setEndVersion(4L);

    LakehouseTableSpec spec = DeltaLakeToLakehouseCdcUtils.resolveLakehouseTableSpec(options);

    options.setSinkId("   ");
    Map<String, Object> blankSinkWriteConfig =
        DeltaLakeToLakehouseCdcExample.buildLakehouseCdcWriteConfig(options, spec);
    assertFalse(blankSinkWriteConfig.containsKey("sink_id"));

    options.setSinkId("  delta_lake_to_lakehouse_cdc_sync-v2-to-v4  ");
    Map<String, Object> withSinkWriteConfig =
        DeltaLakeToLakehouseCdcExample.buildLakehouseCdcWriteConfig(options, spec);
    assertEquals("delta_lake_to_lakehouse_cdc_sync-v2-to-v4", withSinkWriteConfig.get("sink_id"));
  }

  /*
   * Checks that disabling the portable runner omits `_change_type` from the read metadata columns
   * and omits `change_type_column` / `change_type_map` from the Iceberg write config.
   */
  @Test
  public void testBuildManagedConfigsStreamingJavaRunnerSkipsChangeTypeColumn() {
    // Verify Streaming Java Runner (usePortableRunner=false) omits change_type_column/map.
    Options options = PipelineOptionsFactory.as(Options.class);
    options.setUsePortableRunner(false);
    options.setDeltaTable("gs://my-delta-lake-bucket/delta_lake/employee_data/");
    options.setLakehouseTable(
        "my-gcp-project.my-lakehouse-warehouse-bucket.my_namespace.my_iceberg_table");
    options.setEqualityColumns("employee_id");
    options.setStartVersion(2L);
    options.setEndVersion(4L);

    LakehouseTableSpec spec = DeltaLakeToLakehouseCdcUtils.resolveLakehouseTableSpec(options);
    Map<String, Object> readConfig =
        DeltaLakeToLakehouseCdcExample.buildDeltaCdcReadConfig(options, spec.project);
    assertEquals(
        Collections.singletonList("_commit_version"), readConfig.get("include_metadata_columns"));

    Map<String, Object> writeConfig =
        DeltaLakeToLakehouseCdcExample.buildLakehouseCdcWriteConfig(options, spec);
    assertEquals("_commit_version", writeConfig.get("sequence_number_column"));
    assertFalse(writeConfig.containsKey("change_type_column"));
    assertFalse(writeConfig.containsKey("change_type_map"));
  }

  /*
   * Checks that `waitForPipelineResult` defaults to waiting, skips waiting when disabled, throws
   * on FAILED state, and ignores UnsupportedOperationException from template launches.
   */
  @Test
  public void testWaitForPipelineResultDefaultsAndBehaviors() {
    // Verify waitForPipelineResult handles DONE, async skip, FAILED, and template jobs.
    Options options = PipelineOptionsFactory.as(Options.class);
    assertTrue(options.getWaitUntilFinish());

    AtomicBoolean waited = new AtomicBoolean(false);
    PipelineResult doneResult =
        stubPipelineResult(
            () -> {
              waited.set(true);
              return PipelineResult.State.DONE;
            });
    DeltaLakeToLakehouseCdcExample.waitForPipelineResult(doneResult, true);
    assertTrue(waited.get());

    AtomicBoolean skippedWaitCalled = new AtomicBoolean(false);
    PipelineResult asyncResult =
        stubPipelineResult(
            () -> {
              skippedWaitCalled.set(true);
              return PipelineResult.State.DONE;
            });
    DeltaLakeToLakehouseCdcExample.waitForPipelineResult(asyncResult, false);
    assertFalse(skippedWaitCalled.get());

    PipelineResult failedResult = stubPipelineResult(() -> PipelineResult.State.FAILED);
    assertThrows(
        IllegalStateException.class,
        () -> DeltaLakeToLakehouseCdcExample.waitForPipelineResult(failedResult, true));

    // Dataflow Flex Template launches return a DataflowTemplateJob whose waitUntilFinish() throws
    // UnsupportedOperationException; waitForPipelineResult should return cleanly.
    PipelineResult templateJobResult =
        stubPipelineResult(
            () -> {
              throw new UnsupportedOperationException(
                  "The result of template creation should not be used.");
            });
    DeltaLakeToLakehouseCdcExample.waitForPipelineResult(templateJobResult, true);
  }

  /*
   * Creates a lightweight stub `PipelineResult` whose `waitUntilFinish()` delegates to the given
   * supplier so tests can simulate DONE, FAILED, or template-job behavior without running a job.
   */
  private static PipelineResult stubPipelineResult(
      Supplier<PipelineResult.State> waitUntilFinishSupplier) {
    return new PipelineResult() {
      @Override
      public State getState() {
        return State.UNKNOWN;
      }

      @Override
      public State cancel() {
        throw new UnsupportedOperationException();
      }

      @Override
      public State waitUntilFinish(Duration duration) {
        return waitUntilFinishSupplier.get();
      }

      @Override
      public State waitUntilFinish() {
        return waitUntilFinishSupplier.get();
      }

      @Override
      public MetricResults metrics() {
        throw new UnsupportedOperationException();
      }
    };
  }
}
