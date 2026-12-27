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
package org.apache.beam.examples.complete.cdap.salesforce;

import static org.apache.beam.sdk.util.Preconditions.checkStateNotNull;

import com.google.gson.Gson;
import io.cdap.plugin.salesforce.plugin.sink.batch.CSVRecord;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.salesforce.options.CdapSalesforceSinkOptions;
import org.apache.beam.examples.complete.cdap.salesforce.transforms.FormatOutputTransform;
import org.apache.beam.examples.complete.cdap.salesforce.utils.CsvRecordCoder;
import org.apache.beam.examples.complete.cdap.salesforce.utils.PluginConfigOptionsConverter;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.hadoop.WritableCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.apache.hadoop.io.NullWritable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Batch pipeline that reads JSON lines from a text file and writes them to Salesforce via CdapIO.
 * Beginners learn how to wire TextIO, MapElements, a custom Coder, and CdapIO.Write into a full pipeline.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineResult:
 *    Pipeline builds the execution graph lazily; pipeline.run() submits it to the runner and returns PipelineResult.
 * 2. PipelineOptions & PipelineOptionsFactory:
 *    Parses and validates CLI flags into a typed CdapSalesforceSinkOptions instance before constructing the graph.
 * 3. TextIO.read():
 *    Bounded source transform that reads lines from a text file into a PCollection<String>.
 * 4. MapElements & TypeDescriptor:
 *    Applies a 1-to-1 function converting JSON strings to KV<NullWritable, CSVRecord>; TypeDescriptor preserves generic types.
 * 5. Custom Coder (KvCoder / NullableCoder / WritableCoder / CsvRecordCoder):
 *    Defines how KV<NullWritable, CSVRecord> elements are serialized across workers because Beam lacks a built-in CSVRecord coder.
 * 6. CdapIO.Write:
 *    Batch sink transform wrapping SalesforceBatchSink to write records with external lock-directory coordination.
 */
/**
 * The {@link TxtToCdapSalesforce} pipeline is a batch pipeline which ingests data from .txt file,
 * and outputs the resulting records to Salesforce. Salesforce parameters and input .txt file path
 * are specified by the user as template parameters. <br>
 *
 * <p><b>Example Usage</b>
 *
 * <pre>
 * # Gradle preparation
 *
 * To run this example your {@code build.gradle} file should contain the following task
 * to execute the pipeline:
 * {@code
 * task executeCdap (type:JavaExec) {
 *     mainClass = System.getProperty("mainClass")
 *     classpath = sourceSets.main.runtimeClasspath
 *     systemProperties System.getProperties()
 *     args System.getProperty("exec.args", "").split()
 * }
 * }
 *
 * This task allows to run the pipeline via the following command:
 * {@code
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.salesforce.TxtToCdapSalesforce \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --username=your-user-name\
 * --password=your-password \
 * --securityToken=your-token \
 * --consumerKey=your-key \
 * --consumerSecret=your-secret \
 * --loginUrl=your-login-url \
 * --sObject=CustomObject__c \
 * --referenceName=your-reference-name \
 * --inputTxtFilePath=your-path-to-input-file \
 * --maxRecordsPerBatch=10 \
 * --maxBytesPerBatch=9999999 \
 * --operation=Insert \
 * --errorHandling=Stop on error
 * }
 *
 * By default this will run the pipeline locally with the DirectRunner. To change the runner, specify:
 * {@code
 * --runner=YOUR_SELECTED_RUNNER
 * }
 * </pre>
 */
public class TxtToCdapSalesforce {

  private static final Gson GSON = new Gson();

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(TxtToCdapSalesforce.class);

  /*
   * Parses and validates CLI flags, checks the required locks directory, creates the Pipeline,
   * and delegates graph construction and execution to run(...).
   */
  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  public static void main(String[] args) {
    // Parse CLI flags into a validated PipelineOptions interface for the Salesforce sink pipeline.
    CdapSalesforceSinkOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(CdapSalesforceSinkOptions.class);

    // Fail fast if the directory used by CDAP/Hadoop write synchronization locks is missing.
    checkStateNotNull(options.getLocksDirPath(), "locksDirPath can not be null!");

    // Create the Beam Pipeline graph configured with the parsed options.
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /*
   * Builds and executes the read -> map JSON to KV<NullWritable, CSVRecord> -> setCoder -> write
   * pipeline. Separated from main() so integration tests can pass a pre-created test Pipeline.
   */
  /**
   * Runs a pipeline which reads records from .txt file and writes it to CDAP Salesforce.
   *
   * @param options arguments to the pipeline
   */
  public static PipelineResult run(Pipeline pipeline, CdapSalesforceSinkOptions options) {
    // Convert Beam PipelineOptions into the parameter map required by CDAP's ConfigWrapper.
    Map<String, Object> paramsMap =
        PluginConfigOptionsConverter.salesforceBatchSinkOptionsToParamsMap(options);
    LOG.info("Starting Txt-to-Cdap-Salesforce pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages in from .txt file
     *  2) Map to KV
     *  3) Write successful records to Cdap Salesforce
     */

    pipeline
        // Read JSON lines from the input text file into a bounded PCollection<String>.
        .apply("readFromTxt", TextIO.read().from(options.getInputTxtFilePath()))
        // Deserialize each JSON line into a Salesforce CSVRecord and wrap it as KV<NullWritable, CSVRecord>.
        // The anonymous TypeDescriptor subclass preserves generic types past Java type erasure.
        .apply(
            MapElements.into(new TypeDescriptor<KV<NullWritable, CSVRecord>>() {})
                .via(
                    json -> {
                      CSVRecord csvRecord = GSON.fromJson(json, CSVRecord.class);
                      return KV.of(NullWritable.get(), csvRecord);
                    }))
        // Attach the custom CsvRecordCoder because Beam has no built-in coder for CSVRecord.
        .setCoder(
            KvCoder.of(NullableCoder.of(WritableCoder.of(NullWritable.class)), CsvRecordCoder.of()))
        // Write the records to Salesforce via CDAP's batch sink plugin.
        .apply(
            "writeToCdapSalesforce",
            FormatOutputTransform.writeToCdapSalesforce(paramsMap, options.getLocksDirPath()));

    // Execute the pipeline graph on the configured Beam Runner.
    return pipeline.run();
  }
}
