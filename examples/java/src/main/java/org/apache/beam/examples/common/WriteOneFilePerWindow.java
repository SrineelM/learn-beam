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
package org.apache.beam.examples.common;

import static com.google.common.base.MoreObjects.firstNonNull;

import javax.annotation.Nullable;
import org.apache.beam.sdk.io.FileBasedSink;
import org.apache.beam.sdk.io.FileBasedSink.FilenamePolicy;
import org.apache.beam.sdk.io.FileBasedSink.OutputFileHints;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.fs.ResolveOptions.StandardResolveOptions;
import org.apache.beam.sdk.io.fs.ResourceId;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;
import org.joda.time.format.DateTimeFormatter;
import org.joda.time.format.ISODateTimeFormat;

/*
 * Purpose:
 * Implements a composite PTransform that writes a windowed PCollection<String> to separate files per window.
 * Beginners learn how to build a custom PTransform<PCollection<String>, PDone> and a custom TextIO FilenamePolicy.
 *
 * Apache Beam concepts used in this file:
 * 1. PTransform<PCollection<String>, PDone>:
 *    A reusable composite transform; PDone indicates a sink transform with no output PCollection.
 * 2. TextIO.write().withWindowedWrites():
 *    Writes bounded or unbounded windowed data to text files, respecting window boundaries and optional shard counts.
 * 3. FileBasedSink.FilenamePolicy:
 *    Deterministically names each output shard using window start/end timestamps, shard index, and file suffix.
 * 4. IntervalWindow and ResourceId:
 *    IntervalWindow provides start/end times for fixed/sliding windows; ResourceId abstracts local and cloud file paths.
 */
/**
 * A {@link DoFn} that writes elements to files with names deterministically derived from the lower
 * and upper bounds of their key (an {@link IntervalWindow}).
 *
 * <p>This is test utility code, not for end-users, so examples can be focused on their primary
 * lessons.
 */
// A composite PTransform wrapping TextIO.write() so each window writes to its own file(s).
// Output type PDone signals a sink transform that produces no downstream PCollection.
public class WriteOneFilePerWindow extends PTransform<PCollection<String>, PDone> {
  private static final DateTimeFormatter FORMATTER = ISODateTimeFormat.hourMinute();
  private String filenamePrefix;
  @Nullable private Integer numShards;

  public WriteOneFilePerWindow(String filenamePrefix, Integer numShards) {
    this.filenamePrefix = filenamePrefix;
    this.numShards = numShards;
  }

  /*
   * Builds and applies a TextIO.Write sink configured with PerWindowFiles and windowed writes,
   * optionally fixing the number of shards per window when numShards is non-null.
   */
  @Override
  public PDone expand(PCollection<String> input) {
    // Convert the string prefix into a Beam ResourceId (supports local paths and cloud URIs).
    ResourceId resource = FileBasedSink.convertToFileResourceIfPossible(filenamePrefix);
    TextIO.Write write =
        TextIO.write()
            .to(new PerWindowFiles(resource))
            // Staging directory for temporary shard files before final rename.
            .withTempDirectory(resource.getCurrentDirectory())
            // Required when writing windowed/streaming PCollections to files.
            .withWindowedWrites();
    if (numShards != null) {
      // Fixed shard count (e.g., 1); otherwise the runner chooses sharding dynamically.
      write = write.withNumShards(numShards);
    }
    return input.apply(write);
  }

  /**
   * A {@link FilenamePolicy} produces a base file name for a write based on metadata about the data
   * being written. This always includes the shard number and the total number of shards. For
   * windowed writes, it also includes the window and pane index (a sequence number assigned to each
   * trigger firing).
   */
  public static class PerWindowFiles extends FilenamePolicy {

    private final ResourceId baseFilename;

    public PerWindowFiles(ResourceId baseFilename) {
      this.baseFilename = baseFilename;
    }

    /*
     * Formats the filename prefix for an IntervalWindow as "<prefix>-HH:mm-HH:mm"
     * (omitting prefix if baseFilename points to a directory).
     */
    public String filenamePrefixForWindow(IntervalWindow window) {
      String prefix =
          baseFilename.isDirectory() ? "" : firstNonNull(baseFilename.getFilename(), "");
      return String.format(
          "%s-%s-%s", prefix, FORMATTER.print(window.start()), FORMATTER.print(window.end()));
    }

    /*
     * Produces the final ResourceId for one output shard in a window, e.g.,
     * "output-12:00-12:10-0-of-1.txt".
     */
    @Override
    public ResourceId windowedFilename(
        int shardNumber,
        int numShards,
        BoundedWindow window,
        PaneInfo paneInfo,
        OutputFileHints outputFileHints) {
      // Fixed/sliding windows are IntervalWindows with start() and end() timestamps.
      IntervalWindow intervalWindow = (IntervalWindow) window;
      String filename =
          String.format(
              "%s-%s-of-%s%s",
              filenamePrefixForWindow(intervalWindow),
              shardNumber,
              numShards,
              outputFileHints.getSuggestedFilenameSuffix());
      return baseFilename
          .getCurrentDirectory()
          .resolve(filename, StandardResolveOptions.RESOLVE_FILE);
    }

    @Override
    public ResourceId unwindowedFilename(
        int shardNumber, int numShards, OutputFileHints outputFileHints) {
      // This policy is only used with .withWindowedWrites(), so unwindowed writes are disallowed.
      throw new UnsupportedOperationException("Unsupported.");
    }
  }
}
