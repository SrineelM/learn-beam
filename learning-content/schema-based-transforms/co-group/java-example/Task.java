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

// beam-playground:
//   name: co-group
//   description: CoGroup example.
//   multifile: false
//   context_line: 128
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.transforms.CoGroup;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.util.StreamUtils;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;

/*
 * Purpose: Reads gaming CSV records into separate User and Game PCollections with explicit
 * Beam Schemas and joins them on "userId" using CoGroup.
 *
 * Apache Beam concepts used in this example:
 * 1. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Declares schema-compatible Java classes whose fields can be mapped to Beam Rows.
 * 2. Schema.builder() & setSchema():
 *    Explicitly defines typed schemas and registers POJO <-> Row conversion lambdas.
 * 3. PCollectionTuple & CoGroup.join():
 *    Bundles tagged PCollections ("user", "game") and groups matching records by shared field name ("userId").
 * 4. setRowSchema() & RowCoder:
 *    Assigns the joined output schema and corresponding coder before logging.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    // @DefaultSchema(JavaFieldSchema.class) lets Beam derive a Schema from public fields.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Game {
        public String userId;
        public Integer score;
        public String gameId;
        public String date;

        @SchemaCreate
        public Game(String userId, Integer score, String gameId, String date) {
            this.userId = userId;
            this.score = score;
            this.gameId = gameId;
            this.date = date;
        }

        @Override
        public String toString() {
            return "Game{" +
                    "userId='" + userId + '\'' +
                    ", score='" + score + '\'' +
                    ", gameId='" + gameId + '\'' +
                    ", date='" + date + '\'' +
                    '}';
        }
    }

    // User schema
    @DefaultSchema(JavaFieldSchema.class)
    public static class User {

        public String userId;
        public String userName;

        @SchemaCreate
        public User(String userId, String userName) {
            this.userId = userId;
            this.userName = userName;
        }

        @Override
        public String toString() {
            return "User{" +
                    "userId='" + userId + '\'' +
                    ", userName='" + userName + '\'' +
                    '}';
        }
    }


    /*
     * Builds User and Game PCollections, attaches schemas and converters, joins them on userId
     * with CoGroup, assigns the joined Row schema and RowCoder, logs the result, and runs the DAG.
     */
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Define input Schemas for User and Game, plus the output Schema produced by CoGroup:
        // a "key" Row containing userId, and arrays of matching Game and User Rows.
        Schema userSchema = Schema.builder()
                .addStringField("userId")
                .addStringField("userName")
                .build();

        Schema gameSchema = Schema.builder()
                .addStringField("userId")
                .addInt32Field("score")
                .addStringField("gameId")
                .addStringField("date")
                .build();

        Schema totalSchema = Schema.builder()
                .addRowField("key", Schema.builder().addStringField("userId").build())
                .addArrayField("game", Schema.FieldType.row(gameSchema))
                .addArrayField("user", Schema.FieldType.row(userSchema))
                .build();

        PCollection<User> userInfo = getUserPCollection(pipeline);

        // Attach schemas and converters so CoGroup can access the "userId" field by name.
        PCollection<User> userRows = userInfo
                .setSchema(userSchema, TypeDescriptor.of(User.class), row ->
                        {
                            User user = row;
                            return Row.withSchema(userSchema)
                                    .addValues(user.userId, user.userName)
                                    .build();
                        },
                        row -> new User(row.getString(0), row.getString(1))
                );

        PCollection<Game> gameInfo = getGamePCollection(pipeline);

        PCollection<Game> gameRows = gameInfo
                .setSchema(gameSchema,
                        TypeDescriptor.of(Game.class), row ->
                        {
                            Game game = row;
                            return Row.withSchema(gameSchema)
                                    .addValues(game.userId, game.score, game.gameId, game.date)
                                    .build();
                        },
                        row -> new Game(row.getString(0), row.getInt32(1), row.getString(2), row.getString(3)));

        // Bundle both PCollections into a PCollectionTuple with tags "user" and "game",
        // then CoGroup them on "userId" so all matching records share one output Row.
        PCollection<Row> coGroupPCollection =
                PCollectionTuple.of("user", userRows).and("game", gameRows)
                        .apply(CoGroup.join(CoGroup.By.fieldNames("userId")));

        // Apply the expected output Row schema and RowCoder before logging.
        coGroupPCollection
                .setRowSchema(totalSchema)
                .setCoder(RowCoder.of(totalSchema))
                .apply("User flatten row", ParDo.of(new LogOutput<>("Flattened")));

        pipeline.run();
    }

    /*
     * Reads gaming_data.csv from GCS, samples 100 random lines, and parses them into User objects.
     * Input: Pipeline. Output: PCollection<User>.
     */
    public static PCollection<User> getUserPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserFn()));
    }

    /*
     * Reads gaming_data.csv from GCS, samples 100 random lines, and parses them into Game objects.
     * Input: Pipeline. Output: PCollection<Game>.
     */
    public static PCollection<Game> getGamePCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn()));
    }

    /*
     * DoFn that extracts userId (col 0) and userName (col 1) from each CSV line.
     * Input: String (CSV row). Output: User.
     */
    static class ExtractUserFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1]));
        }
    }

    /*
     * DoFn that extracts game statistics (userId, score, gameId, date) from each CSV line.
     * Input: String (CSV row). Output: Game.
     */
    static class ExtractUserProgressFn extends DoFn<String, Game> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new Game(items[0], Integer.valueOf(items[2]), items[3], items[4]));
        }
    }

    /*
     * Generic static DoFn that logs each incoming element with a configurable prefix.
     * Input: T (e.g., joined Row). Output: none emitted (terminal logging sink).
     */
    static class LogOutput<T> extends DoFn<T, T> {

        private final String prefix;

        LogOutput() {
            this.prefix = "Processing element";
        }

        LogOutput(String prefix) {
            this.prefix = prefix;
        }

        @ProcessElement
        public void processElement(ProcessContext c) throws Exception {
            LOG.info(prefix + ": {}", c.element());
        }
    }
}
