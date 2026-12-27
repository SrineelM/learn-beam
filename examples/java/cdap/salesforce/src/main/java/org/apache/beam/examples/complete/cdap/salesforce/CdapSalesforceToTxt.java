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

import io.cdap.cdap.api.data.schema.Schema;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.examples.complete.cdap.salesforce.options.CdapSalesforceSourceOptions;
import org.apache.beam.examples.complete.cdap.salesforce.transforms.FormatInputTransform;
import org.apache.beam.examples.complete.cdap.salesforce.utils.PluginConfigOptionsConverter;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.MapValues;
import org.apache.beam.sdk.transforms.Values;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The {@link CdapSalesforceToTxt} pipeline is a batch pipeline which ingests data in JSON format
 * from CDAP Salesforce, and outputs the resulting records to .txt file. Salesforce parameters and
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
 * gradle clean executeCdap -DmainClass=org.apache.beam.examples.complete.cdap.salesforce.CdapSalesforceToTxt \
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
 * --sObjectName=object-name \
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
/*
 * Purpose:
 * Batch Apache Beam pipeline that reads Salesforce records via CDAP SalesforceBatchSource and writes
 * them as strings to sharded text files. Beginners learn how to specify SerializableCoder for Java
 * and CDAP types, transform KV values with MapValues, drop keys with Values, and write via TextIO.
 *
 * Apache Beam concepts used in this example:
 * 1. Pipeline and PipelineOptions:
 *    PipelineOptionsFactory parses and validates CLI flags before creating the batch Pipeline graph.
 * 2. CdapIO (bounded batch read):
 *    Produces a bounded PCollection<KV<Schema, LinkedHashMap>> from the Salesforce batch plugin.
 * 3. Coders (KvCoder, SerializableCoder, StringUtf8Coder):
 *    Specifies how CDAP Schema keys, LinkedHashMap values, and String results are serialized.
 * 4. MapValues and TypeDescriptors:
 *    Converts each LinkedHashMap record value to a String using LinkedHashMap::toString.
 * 5. Values PTransform and TextIO.write():
 *    Discards Schema keys and writes the resulting PCollection<String> to sharded .txt files.
 */
public class CdapSalesforceToTxt {

  /* Logger for class.*/
  private static final Logger LOG = LoggerFactory.getLogger(CdapSalesforceToTxt.class);

  /**
   * Main entry point for pipeline execution.
   *
   * @param args Command line arguments to the pipeline.
   */
  /*
   * Parses CLI arguments into CdapSalesforceSourceOptions, creates the Pipeline,
   * and delegates graph construction and execution to run().
   */
  public static void main(String[] args) {
    // Parse CLI flags into a validated PipelineOptions interface for batch Salesforce reads.
    CdapSalesforceSourceOptions options =
        PipelineOptionsFactory.fromArgs(args)
            .withValidation()
            .as(CdapSalesforceSourceOptions.class);

    // Create the Beam Pipeline graph configured with the parsed options.
    Pipeline pipeline = Pipeline.create(options);
    run(pipeline, options);
  }

  /**
   * Runs a pipeline which reads records from CDAP Salesforce plugin.
   *
   * @param options arguments to the pipeline
   */
  /*
   * Builds and executes the batch Salesforce-to-text pipeline.
   * Input: Pipeline and validated CdapSalesforceSourceOptions.
   * Output: PipelineResult handle (PCollection<KV<Schema, LinkedHashMap>> -> PCollection<String> -> .txt files).
   */
  @SuppressWarnings("rawtypes")
  public static PipelineResult run(Pipeline pipeline, CdapSalesforceSourceOptions options) {
    // Convert Beam PipelineOptions into the parameter map required by CDAP's ConfigWrapper.
    Map<String, Object> paramsMap =
        PluginConfigOptionsConverter.salesforceBatchSourceOptionsToParamsMap(options);
    LOG.info("Starting Cdap-Salesforce pipeline with parameters: {}", paramsMap);

    /*
     * Steps:
     *  1) Read messages from Cdap Salesforce
     *  2) Extract values only
     *  3) Write successful records to .txt file
     */

    pipeline
        // Read a bounded (batch) PCollection<KV<Schema, LinkedHashMap>> from Salesforce via CdapIO.
        .apply("readFromCdapSalesforce", FormatInputTransform.readFromCdapSalesforce(paramsMap))
        // Explicitly set SerializableCoders for CDAP Schema keys and LinkedHashMap record values.
        .setCoder(
            KvCoder.of(
                SerializableCoder.of(Schema.class), SerializableCoder.of(LinkedHashMap.class)))
        // Convert each record map value to a String using a method reference.
        .apply(MapValues.into(TypeDescriptors.strings()).via(LinkedHashMap::toString))
        // Update the KV coder after MapValues changes the value type to String.
        .setCoder(KvCoder.of(SerializableCoder.of(Schema.class), StringUtf8Coder.of()))
        // Discard the Schema keys, leaving a PCollection<String>.
        .apply(Values.create())
        // Write the bounded collection of record strings to sharded text files.
        .apply("writeToTxt", TextIO.write().to(options.getOutputTxtFilePathPrefix()));

    // Execute the pipeline graph on the configured Beam Runner.
    return pipeline.run();
  }
}
