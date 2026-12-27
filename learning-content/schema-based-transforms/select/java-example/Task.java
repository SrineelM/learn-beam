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
/*
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// beam-playground:
//   name: select
//   description: Select example.
//   multifile: false
//   context_line: 126
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.transforms.Select;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/*
 * Purpose:
 * Demonstrates how to project specific fields, wildcard nested fields, and flatten nested Rows using Beam's Select transform.
 * Beginners learn how Schema-aware PCollections let you reshape structured data declaratively without custom DoFns.
 *
 * Apache Beam concepts used in this example:
 * 1. Schema & Row:
 *    Describes named, typed fields (including nested Row fields) so transforms can project columns by name.
 * 2. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Annotations that let Beam infer a Schema from public POJO fields and instantiate objects from Rows.
 * 3. Select.fieldNames(...) & Select.flattenedSchema():
 *    Schema-based transforms for picking top-level columns, selecting nested subfields ("game.*"), or flattening nested Rows.
 * 4. TextIO, Sample & Flatten:
 *    Reads a bounded CSV file from Cloud Storage, samples 100 lines, and flattens the iterable into elements.
 * 5. DoFn & ParDo:
 *    Applies element-wise Java logic to parse CSV rows and log the projected Rows.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Schema-annotated POJO representing a single game score record.
     * Example: Game{userId='user1', score='12', gameId='gameA', date='2017-01-01'}
     */
    // @DefaultSchema(JavaFieldSchema.class) lets Beam infer a Schema from public fields.
    @DefaultSchema(JavaFieldSchema.class)
    public static class Game {
        public String userId;
        public String score;
        public String gameId;
        public String date;

        @SchemaCreate
        public Game(String userId, String score, String gameId, String date) {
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

    /*
     * Schema-annotated POJO representing a player and a nested Game record.
     */
    // User schema
    @DefaultSchema(JavaFieldSchema.class)
    public static class User {
        public String userId;
        public String userName;

        public Game game;

        @SchemaCreate
        public User(String userId, String userName, Game game) {
            this.userId = userId;
            this.userName = userName;
            this.game = game;
        }

        @Override
        public String toString() {
            return "User{" +
                    "userId='" + userId + '\'' +
                    ", userName='" + userName + '\'' +
                    ", game=" + game +
                    '}';
        }
    }

    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (executes lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Build explicit schemas for output projection and the nested User/Game structure.
        // Fixed upstream quirk: renamed second field from "gameId" to "userName" to match Select.fieldNames("userId", "userName") below.
        Schema shortInfoSchema = Schema.builder()
                .addStringField("userId")
                .addStringField("userName")
                .build();

        Schema gameSchema = Schema.builder()
                .addStringField("userId")
                .addStringField("score")
                .addStringField("gameId")
                .addStringField("date")
                .build();

        Schema dataSchema = Schema.builder()
                .addStringField("userId")
                .addStringField("userName")
                .addRowField("game", gameSchema)
                .build();


        // Attach dataSchema and bidirectional User <-> Row converters to the PCollection.
        PCollection<User> input = getProgressPCollection(pipeline)
                .setSchema(dataSchema,
                        TypeDescriptor.of(User.class), row ->
                        {
                            User user = row;
                            Game game = user.game;

                            Row gameRow = Row.withSchema(gameSchema)
                                    .addValues(game.userId, game.score, game.gameId, game.date)
                                    .build();

                            return Row.withSchema(dataSchema)
                                    .addValues(user.userId, user.userName, gameRow).build();
                        },
                        row -> {
                            String userId = row.getValue("userId");
                            String userName = row.getValue("userName");
                            Row game = row.getValue("game");

                            String gameId = game.getValue("gameId");
                            String gameScore = game.getValue("score");
                            String gameDate = game.getValue("date");
                            return new User(userId,userName,
                                    new Game(userId,gameScore,gameId,gameDate));
                        });

        // Select specific top-level fields and assign the matching output schema.
        PCollection<Row> shortInfo = input
                .apply(Select.<User>fieldNames("userId", "userName").withOutputSchema(shortInfoSchema))
                .apply("User short info", ParDo.of(new LogOutput<>("Short Info")));

        // Use wildcard syntax ("game.*") to select all fields inside the nested game Row.
        PCollection<Row> game = input
                .apply(Select.fieldNames("game.*"))
                .apply("User game", ParDo.of(new LogOutput<>("Game")));

        // Flatten nested sub-rows into a single top-level Row containing all leaf fields.
        PCollection<Row> flattened = input
                .apply(Select.flattenedSchema())
                .apply("User flatten row", ParDo.of(new LogOutput<>("Flattened")));


        // Execute the pipeline graph.
        pipeline.run();
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and extracts nested User/Game objects.
     * Output: PCollection<User>.
     */
    public static PCollection<User> getProgressPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn()));
    }

    /*
     * Parses a CSV line into a User object with a nested Game object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: User("user1", "Alice", Game(...)).
     */
    static class ExtractUserProgressFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1], new Game(items[0], items[2], items[3], items[4])));
        }
    }

    /*
     * Utility DoFn that logs each element with a configurable prefix.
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
