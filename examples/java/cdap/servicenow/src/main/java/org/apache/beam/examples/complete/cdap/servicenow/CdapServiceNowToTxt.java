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
package org.apache.beam.examples.complete.cdap.servicenow;

import io.cdap.cdap.api.data.format.StructuredRecord;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.servicenow.options.CdapServiceNowOptions;
import org.apache.beam.examples.complete.cdap.servicenow.transforms.FormatInputTransform;
import org.apache.beam.examples.complete.cdap.servicenow.utils.PluginConfigOptionsConverter;
import org.apache.beam.examples.complete.cdap.utils.StructuredRecordUtils;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.hadoop.WritableCoder;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapValues;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.apache.hadoop.io.NullWritable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Batch pipeline that reads records from ServiceNow via CdapIO and writes them as JSON lines to text files.
 * Beginners learn how to chain CdapIO.Read, explicit Coders, MapValues, Values, and TextIO.Write.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline & PipelineResult:
 *    Pipeline builds the lazy execution graph; pipeline.run() submits it to the runner and returns PipelineResult.
 * 2. PipelineOptions & PipelineOptionsFactory:
 *    Parses and validates CLI flags into a typed CdapServiceNowOptions instance.
 * 3. CdapIO.Read (Bounded Source):
 *    Reads batch ServiceNow records as KV<NullWritable, StructuredRecord> through a CDAP plugin.
 * 4. Explicit Coders (KvCoder / NullableCoder / WritableCoder / SerializableCoder / StringUtf8Coder):
 *    Specifies how keys and values are serialized because Hadoop NullWritable and CDAP StructuredRecord need explicit coders.
 * 5. MapValues & Values:
 *    MapValues transforms only the value side of each KV pair to a JSON string; Values strips the dummy NullWritable key.
 * 6. TextIO.write():
 *    Bounded sink transform that writes PCollection<String> elements to sharded text files.
 */
/**
 * The {@link CdapServiceNowToTxt} pipeline is a batch pipeline which ingests data in JSON format
 * from CDAP ServiceNow, and outputs the resulting records to .txt file. ServiceNow parameters and
 * output txt file path are specified by the user as template parameters. <br>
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
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.servicenow.CdapServiceNowToTxt \
 *      -Dexec.args="--<argument>=<value> --<argument>=<value>"
 * }
 *
 * # Running the pipeline
 * To execute this pipeline, specify the parameters in the following format:
 * {@code
 * --clientId=your-client-id \
 * --clientSecret=your-client-secret \
 * --user=your-user \
 * --password=your-password \
 * --restApiEndpoint=your-endpoint \
 * --queryMode=Table \
 * --tableName=your-table \
 * --valueType=Actual \
 * --referenceName=your-reference-name \
 * --outputTxtFilePathPrefix=your-path-to-output-folder-with-filename-prefix
 * }
 *
 * By default this will run the pipeline locally with the DirectRunner. To change the runner, specify:
 * {@code
 * --runner=YOUR_SELECTED_RUNNER
 * }
 * </pre>
 */
public class CdapServiceNowToTxt {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(CdapServiceNowToTxt.class);

  /*
   * Parses and validates command-line arguments into CdapServiceNowOptions, constructs the Beam
   * Pipeline, and delegates graph building and execution to run(...).
   */
  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  public static void main(String[] args) {
    // Parse CLI flags, validate @Validation.Required options, and bind them to CdapServiceNowOptions.
    CdapServiceNowOptions options =
        PipelineOptionsFactory.fromArgs(args).withValidation().as(CdapServiceNowOptions.class);

    // Create the pipeline
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /*
   * Builds and executes the read -> format StructuredRecord as JSON -> drop key -> write pipeline.
   * Accepting a Pipeline parameter makes it straightforward to unit- or integration-test with TestPipeline.
   */
  /**
   * Runs a pipeline which reads records from CDAP ServiceNow and writes it to .txt file.
   *
   * @param options arguments to the pipeline
   */
  public static PipelineResult run(Pipeline pipeline, CdapServiceNowOptions options) {
    // Translate Beam PipelineOptions into the key/value map expected by CDAP's ConfigWrapper.
    Map<String, Object> paramsMap =
        PluginConfigOptionsConverter.serviceNowOptionsToParamsMap(options);
    LOG.info("Starting Cdap-ServiceNow pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages in from Cdap ServiceNow
     *  2) Extract values only
     *  3) Write successful records to .txt file
     */

    pipeline
        // Step 1: Read batch records from ServiceNow as KV<NullWritable, StructuredRecord> via CdapIO.
        .apply("readFromCdapServiceNow", FormatInputTransform.readFromCdapServiceNow(paramsMap))
        // Explicitly register a coder for Hadoop NullWritable (nullable) keys and Serializable StructuredRecord values.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)),
                SerializableCoder.of(StructuredRecord.class)))
        // Step 2: Convert each StructuredRecord value to a JSON string while leaving the dummy key intact.
        .apply(
            MapValues.into(TypeDescriptors.strings())
                .via(StructuredRecordUtils::structuredRecordToString))
        // Update the coder to reflect the new KV<NullWritable, String> element type.
        .setCoder(
            KvCoder.of(
                NullableCoder.of(WritableCoder.of(NullWritable.class)), StringUtf8Coder.of()))
        // Drop the NullWritable placeholder keys so only JSON strings flow to TextIO.
        .apply(Values.create())
        // Step 3: Write the resulting JSON strings to sharded .txt files at the configured prefix.
        .apply("writeToTxt", TextIO.write().to(options.getOutputTxtFilePathPrefix()));

    // Trigger execution on the configured runner (DirectRunner by default) and return its PipelineResult handle.
    return pipeline.run();
  }
}
