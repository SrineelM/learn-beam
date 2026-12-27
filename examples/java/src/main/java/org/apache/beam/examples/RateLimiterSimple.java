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

import com.google.common.base.Preconditions;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.components.ratelimiter.EnvoyRateLimiterContext;
import org.apache.beam.sdk.io.components.ratelimiter.EnvoyRateLimiterFactory;
import org.apache.beam.sdk.io.components.ratelimiter.RateLimiter;
import org.apache.beam.sdk.io.components.ratelimiter.RateLimiterContext;
import org.apache.beam.sdk.io.components.ratelimiter.RateLimiterFactory;
import org.apache.beam.sdk.io.components.ratelimiter.RateLimiterOptions;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.ParDo;
import org.checkerframework.checker.nullness.qual.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A simple example demonstrating how to use the {@link RateLimiter} in a custom {@link DoFn}.
 *
 * <p>This pipeline creates a small set of elements and processes them using a DoFn that calls an
 * external service (simulated). The processing is rate-limited using an Envoy Rate Limit Service.
 *
 * <p>To run this example, you need a running Envoy Rate Limit Service.
 */
/*
 * Purpose:
 * Demonstrates rate-limiting calls to an external service inside a custom DoFn using Envoy's RateLimiter.
 * Beginners learn how to manage non-serializable client lifecycles across @Setup, @ProcessElement, and @Teardown.
 *
 * Apache Beam concepts used in this example:
 * 1. PipelineOptions:
 *    Declares custom CLI flags (--rateLimiterAddress and --rateLimiterDomain) parsed by PipelineOptionsFactory.
 * 2. Create:
 *    Generates a bounded in-memory PCollection of 100 synthetic string items.
 * 3. ParDo and DoFn:
 *    Executes custom per-element logic that acquires a rate-limit token before simulating an API call.
 * 4. DoFn Lifecycle (@Setup, @ProcessElement, @Teardown):
 *    Initializes the transient RateLimiter once per worker instance and closes it cleanly on shutdown.
 */
public class RateLimiterSimple {

  /*
   * Custom PipelineOptions interface; getters and setters map to CLI flags (e.g., --rateLimiterDomain).
   */
  public interface Options extends PipelineOptions {
    @Description("Address of the Envoy Rate Limit Service(eg:localhost:8081)")
    String getRateLimiterAddress();

    void setRateLimiterAddress(String value);

    @Description("Domain for the Rate Limit Service(eg:mydomain)")
    String getRateLimiterDomain();

    void setRateLimiterDomain(String value);
  }

  // [START RateLimiterSimpleJava]
  // DoFn demonstrating how to throttle per-element calls using a shared Envoy RateLimiter per worker.
  static class CallExternalServiceFn extends DoFn<String, String> {
    private final String rlsAddress;
    private final String rlsDomain;
    // Marked transient because clients cannot be serialized; initialized per worker in @Setup.
    private transient @Nullable RateLimiter rateLimiter;
    private static final Logger LOG = LoggerFactory.getLogger(CallExternalServiceFn.class);

    public CallExternalServiceFn(String rlsAddress, String rlsDomain) {
      this.rlsAddress = rlsAddress;
      this.rlsDomain = rlsDomain;
    }

    // DoFn lifecycle: @Setup initializes the rate limiter client once per DoFn instance on each worker.
    @Setup
    public void setup() {
      // Create the RateLimiterOptions.
      RateLimiterOptions options = RateLimiterOptions.builder().setAddress(rlsAddress).build();

      // Static RateLimtier with pre-configured domain and descriptors
      RateLimiterFactory factory = new EnvoyRateLimiterFactory(options);
      RateLimiterContext context =
          EnvoyRateLimiterContext.builder()
              .setDomain(rlsDomain)
              .addDescriptor("database", "users")
              .build();
      this.rateLimiter = factory.getLimiter(context);
    }

    // DoFn lifecycle: @Teardown cleans up the client connection when the worker finishes.
    @Teardown
    public void teardown() {
      if (rateLimiter != null) {
        try {
          rateLimiter.close();
        } catch (Exception e) {
          LOG.warn("Failed to close RateLimiter", e);
        }
      }
    }

    // Runs once per element; acquires 1 token from the rate limiter before simulating the API call.
    @ProcessElement
    public void processElement(@Element String element, OutputReceiver<String> receiver)
        throws Exception {
      try {
        Preconditions.checkNotNull(rateLimiter).allow(1);
      } catch (Exception e) {
        throw new RuntimeException("Failed to acquire rate limit token", e);
      }

      // Simulate external API call
      LOG.info("Processing: {}", element);
      Thread.sleep(100);
      receiver.output("Processed: " + element);
    }
  }

  // [END RateLimiterSimpleJava]

  /*
   * Parses CLI arguments into Options, generates 100 items, processes them with rate limiting,
   * and waits for pipeline completion.
   */
  public static void main(String[] args) {
    // Parse command-line arguments and validate them against Options.
    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    Pipeline p = Pipeline.create(options);

    // Generate 100 synthetic items ("item0".."item99") and process them through the rate-limited DoFn.
    p.apply(
            "CreateItems",
            Create.of(
                IntStream.range(0, 100).mapToObj(i -> "item" + i).collect(Collectors.toList())))
        .apply(
            "CallExternalService",
            ParDo.of(
                new CallExternalServiceFn(
                    options.getRateLimiterAddress(), options.getRateLimiterDomain())));

    // Run the pipeline and block until all items finish processing.
    p.run().waitUntilFinish();
  }
}
