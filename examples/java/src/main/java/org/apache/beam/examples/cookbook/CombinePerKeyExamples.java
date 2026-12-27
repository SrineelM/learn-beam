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

import com.google.api.services.bigquery.model.TableFieldSchema;
import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.gcp.bigquery.BigQueryIO;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.options.Validation;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.DoFn.Element;
import org.apache.beam.sdk.transforms.DoFn.OutputReceiver;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;

/**
 * An example that reads the public 'Shakespeare' data, and for each word in the dataset that is
 * over a given length, generates a string containing the list of play names in which that word
 * appears, and saves this information to a bigquery table.
 *
 * <p>Note: Before running this example, you must create a BigQuery dataset to contain your output
 * table.
 *
 * <p>To execute this pipeline locally, specify the BigQuery table for the output:
 *
 * <pre>{@code
 * --output=YOUR_PROJECT_ID:DATASET_ID.TABLE_ID
 * }</pre>
 *
 * <p>To change the runner, specify:
 *
 * <pre>{@code
 * --runner=YOUR_SELECTED_RUNNER
 * }</pre>
 *
 * See examples/java/README.md for instructions about how to configure different runners.
 *
 * <p>The BigQuery input table defaults to {@code publicdata:samples.shakespeare} and can be
 * overridden with {@code --input}.
 */
/*
 * Purpose: Reads Shakespeare words from BigQuery, filters to long words, and concatenates all play
 * names in which each word appears before writing back to BigQuery. Beginners learn how
 * Combine.perKey aggregates values efficiently per key and how Metrics.counter tracks skipped data.
 *
 * Apache Beam concepts used in this example:
 * 1. BigQueryIO:
 *    Reads TableRow records from a BigQuery table and writes aggregated TableRows with a schema.
 * 2. DoFn & ParDo:
 *    Element-wise transforms to extract KV<word, playName> pairs and format output TableRows.
 * 3. Metrics.counter:
 *    Distributed counter incremented on workers and aggregated by the runner for monitoring.
 * 4. Combine.perKey & SerializableFunction:
 *    Efficiently merges values sharing the same key using a serializable combine function
 *    (ConcatWords) that runners can partially apply before shuffling.
 * 5. Composite PTransform:
 *    PlaysForWord groups extraction, combining, and formatting into a single reusable transform.
 * 6. PipelineOptions & Lazy Execution:
 *    CLI flags are validated via PipelineOptionsFactory; execution begins at p.run().
 */
public class CombinePerKeyExamples {
  // Use the shakespeare public BigQuery sample
  private static final String SHAKESPEARE_TABLE = "publicdata:samples.shakespeare";
  // We'll track words >= this word length across all plays in the table.
  private static final int MIN_WORD_LENGTH = 9;

  /**
   * Examines each row in the input table. If the word is greater than or equal to MIN_WORD_LENGTH,
   * outputs word, play_name.
   */
  /*
   * Extracts KV<word, playName> for words with length >= MIN_WORD_LENGTH and counts shorter words
   * with a Beam Metric counter. Input: TableRow. Output: KV<String, String>.
   */
  static class ExtractLargeWordsFn extends DoFn<TableRow, KV<String, String>> {
    // Beam Metrics counter is aggregated across all workers and reported in runner UI.
    private final Counter smallerWords = Metrics.counter(ExtractLargeWordsFn.class, "smallerWords");

    @ProcessElement
    public void processElement(@Element TableRow row, OutputReceiver<KV<String, String>> receiver) {
      String playName = (String) row.get("corpus");
      String word = (String) row.get("word");
      if (word.length() >= MIN_WORD_LENGTH) {
        receiver.output(KV.of(word, playName));
      } else {
        // Track how many smaller words we're not including. This information will be
        // visible in the Monitoring UI.
        smallerWords.inc();
      }
    }
  }

  /**
   * Prepares the data for writing to BigQuery by building a TableRow object containing a word with
   * a string listing the plays in which it appeared.
   */
  /*
   * Wraps each <word, allPlays> pair into a BigQuery TableRow matching the output schema.
   * Input: KV<String, String> (e.g., <"king", "hamlet,lear">). Output: TableRow.
   */
  static class FormatShakespeareOutputFn extends DoFn<KV<String, String>, TableRow> {
    @ProcessElement
    public void processElement(
        @Element KV<String, String> element, OutputReceiver<TableRow> receiver) {
      TableRow row =
          new TableRow().set("word", element.getKey()).set("all_plays", element.getValue());
      receiver.output(row);
    }
  }

  /**
   * Reads the public 'Shakespeare' data, and for each word in the dataset over a given length,
   * generates a string containing the list of play names in which that word appears. It does this
   * via the Combine.perKey transform, with the ConcatWords combine function.
   *
   * <p>Combine.perKey is similar to a GroupByKey followed by a ParDo, but has more restricted
   * semantics that allow it to be executed more efficiently. These records are then formatted as BQ
   * table rows.
   */
  /*
   * Composite transform: ExtractLargeWordsFn -> Combine.perKey(ConcatWords) -> FormatOutputFn.
   * Combines play names per word with less shuffle overhead than a raw GroupByKey + ParDo.
   */
  static class PlaysForWord extends PTransform<PCollection<TableRow>, PCollection<TableRow>> {
    @Override
    public PCollection<TableRow> expand(PCollection<TableRow> rows) {

      // row... => <word, play_name> ...
      PCollection<KV<String, String>> words = rows.apply(ParDo.of(new ExtractLargeWordsFn()));

      // Combine.perKey merges values with the same key (word) using a commutative/associative fn.
      // word, play_name => word, all_plays ...
      PCollection<KV<String, String>> wordAllPlays = words.apply(Combine.perKey(new ConcatWords()));

      // <word, all_plays>... => row...
      PCollection<TableRow> results = wordAllPlays.apply(ParDo.of(new FormatShakespeareOutputFn()));

      return results;
    }
  }

  /**
   * A 'combine function' used with the Combine.perKey transform. Builds a comma-separated string of
   * all input items. So, it will build a string containing all the different Shakespeare plays in
   * which the given input word has appeared.
   */
  /*
   * Combine function that joins non-empty strings with commas (e.g., ["hamlet", "lear"] ->
   * "hamlet,lear"). Must be Serializable so Beam can ship it to distributed workers.
   */
  // SerializableFunction is required so Beam can serialize and ship the combine logic to workers.
  public static class ConcatWords implements SerializableFunction<Iterable<String>, String> {
    @Override
    public String apply(Iterable<String> input) {
      StringBuilder all = new StringBuilder();
      for (String item : input) {
        if (!item.isEmpty()) {
          if (all.length() == 0) {
            all.append(item);
          } else {
            all.append(",");
            all.append(item);
          }
        }
      }
      return all.toString();
    }
  }

  /**
   * Options supported by {@link CombinePerKeyExamples}.
   *
   * <p>Inherits standard configuration options.
   */
  public interface Options extends PipelineOptions {
    @Description("Table to read from, specified as " + "<project_id>:<dataset_id>.<table_id>")
    @Default.String(SHAKESPEARE_TABLE)
    String getInput();

    void setInput(String value);

    @Description(
        "Table to write to, specified as "
            + "<project_id>:<dataset_id>.<table_id>. "
            + "The dataset_id must already exist")
    @Validation.Required
    String getOutput();

    void setOutput(String value);
  }

  /* Entry point: parses and validates CLI arguments, then delegates to runCombinePerKeyExamples. */
  public static void main(String[] args) throws Exception {

    Options options = PipelineOptionsFactory.fromArgs(args).withValidation().as(Options.class);
    runCombinePerKeyExamples(options);
  }

  /* Builds the BigQuery read -> PlaysForWord -> BigQuery write pipeline and executes it. */
  static void runCombinePerKeyExamples(Options options) {
    Pipeline p = Pipeline.create(options);

    // Build the table schema for the output table.
    List<TableFieldSchema> fields = new ArrayList<>();
    fields.add(new TableFieldSchema().setName("word").setType("STRING"));
    fields.add(new TableFieldSchema().setName("all_plays").setType("STRING"));
    TableSchema schema = new TableSchema().setFields(fields);

    // Chain read, composite transform, and write; no data moves until p.run() is called.
    p.apply(BigQueryIO.readTableRows().from(options.getInput()))
        .apply(new PlaysForWord())
        .apply(
            BigQueryIO.writeTableRows()
                .to(options.getOutput())
                .withSchema(schema)
                // CREATE_IF_NEEDED creates the output table using the provided schema if missing.
                .withCreateDisposition(BigQueryIO.Write.CreateDisposition.CREATE_IF_NEEDED)
                // WRITE_TRUNCATE replaces any existing rows in the destination table.
                .withWriteDisposition(BigQueryIO.Write.WriteDisposition.WRITE_TRUNCATE));

    // Trigger execution and wait for the pipeline to finish.
    p.run().waitUntilFinish();
  }
}
