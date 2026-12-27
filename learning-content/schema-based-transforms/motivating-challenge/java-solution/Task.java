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
//   name: SchemaBasedSolution
//   description: Schema Based Solution example.
//   multifile: false
//   context_line: 137
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.transforms.Convert;
import org.apache.beam.sdk.schemas.transforms.Filter;
import org.apache.beam.sdk.schemas.transforms.Group;
import org.apache.beam.sdk.schemas.transforms.Join;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.util.StreamUtils;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.io.Serializable;

/*
 * Purpose:
 * Solves the schema-based transforms challenge by joining User and Game PCollections, summing scores per user, and filtering totals.
 * Beginners learn how to chain Join, Group.byFieldNames, and Filter using field names on Beam Schema Rows.
 *
 * Apache Beam concepts used in this example:
 * 1. Schema & Row:
 *    Describes typed named fields so transforms can reference columns by name rather than raw object methods.
 * 2. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Annotations enabling schema inference from public fields and construction from Rows.
 * 3. Join.innerJoin(...).using(...):
 *    Joins two schema-aware PCollections on "userId", producing nested "lhs" (User) and "rhs" (Game) Rows.
 * 4. Group.byFieldNames(...).aggregateField(...):
 *    Groups Rows by nested field "lhs.userId" and sums "rhs.score" using Sum.ofIntegers() into "value.total".
 * 5. Filter.create().whereFieldName(...):
 *    Keeps only Rows matching a predicate on a named field ("value.total" > 11).
 * 6. Coder:
 *    Provides binary serialization/deserialization for custom User and Game POJOs across workers.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    /*
     * Schema-annotated POJO representing a single game score record.
     * Example: Game{userId='user1', score='12', gameId='gameA', date='2017-01-01'}
     */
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

    /*
     * Schema-annotated POJO representing a player identity record.
     * Example: User{userId='user1', userName='Alice'}
     */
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


    public static void main(String[] args) {
        // Parse CLI options and build the pipeline graph (runs lazily on pipeline.run()).
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        // Define Schemas for both input streams so schema-based Join, Group, and Filter work by field name.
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

        // Attach schemas and bidirectional POJO <-> Row converters to both PCollections.
        PCollection<User> userInfo = getUserPCollection(pipeline)
                .setSchema(userSchema, TypeDescriptor.of(User.class), input -> {
                            User user = input;
                            return Row.withSchema(userSchema).addValues(user.userId, user.userName).build();
                        }, input -> new User(input.getString(0), input.getString(1))
                );

        PCollection<Game> gameInfo = getGamePCollection(pipeline).setSchema(gameSchema, TypeDescriptor.of(Game.class), row -> {
            Game game = row;
            return Row.withSchema(gameSchema).addValues(game.userId, game.score, game.gameId, game.date).build();
        }, row -> new Game(row.getString(0), row.getInt32(1), row.getString(2), row.getString(3)));

        // Chain schema-based transforms:
        // 1. innerJoin on "userId" produces Rows with nested "lhs" (User) and "rhs" (Game).
        // 2. Group by "lhs.userId" and sum "rhs.score" into a nested "value.total" field.
        // 3. Filter to keep only users with total score > 11.
        PCollection<Row> pCollection = userInfo
                .apply(Join.<User, Game>innerJoin(gameInfo).using("userId"))
                .apply(Group.<Row>byFieldNames("lhs.userId").aggregateField("rhs.score", Sum.ofIntegers(), "total"))
                .apply(Filter.<Row>create().whereFieldName("value.total", s -> (int) s > 11));

        // Log the filtered aggregated Rows and execute the pipeline.
        pCollection
                .apply("User", ParDo.of(new LogOutput<>("Results")));

        pipeline.run();
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and extracts User records.
     * Output: PCollection<User> using UserCoder.
     */
    public static PCollection<User> getUserPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserFn())).setCoder(UserCoder.of());
    }

    /*
     * Reads gaming CSV lines, takes a fixed 100-line sample, and extracts Game records.
     * Output: PCollection<Game> using GameCoder.
     */
    public static PCollection<Game> getGamePCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(100);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn())).setCoder(GameCoder.of());
    }

    /*
     * Parses a CSV line into a User object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: User("user1", "Alice").
     */
    static class ExtractUserFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1]));
        }
    }

    /*
     * Parses a CSV line into a Game object.
     * Input: "user1,Alice,12,gameA,2017-01-01" -> Output: Game("user1", 12, "gameA", "2017-01-01").
     */
    static class ExtractUserProgressFn extends DoFn<String, Game> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new Game(items[0], Integer.valueOf(items[2]), items[3], items[4]));
        }
    }

    /*
     * Custom Coder<User> that serializes User objects as "userId,userName".
     */
    // Custom Coder<User> defines binary serialization for User elements across workers.
    static class UserCoder extends Coder<Task.User> {
        private static final UserCoder INSTANCE = new UserCoder();

        public static UserCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(Task.User user, OutputStream outStream) throws IOException {
            String line = user.userId + "," + user.userName;
            outStream.write(line.getBytes());
        }

        @Override
        public Task.User decode(InputStream inStream) throws IOException {
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(",");
            return new Task.User(params[0], params[1]);
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
        }
    }

    /*
     * Custom Coder<Game> that serializes Game objects as "userId,score,gameId,date".
     */
    // Custom Coder<Game> defines binary serialization for Game elements across workers.
    static class GameCoder extends Coder<Task.Game> {
        private static final GameCoder INSTANCE = new GameCoder();

        public static GameCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(Task.Game game, OutputStream outStream) throws IOException {
            String line = game.userId + "," + game.score + "," + game.gameId + "," + game.date;
            outStream.write(line.getBytes());
        }

        @Override
        public Task.Game decode(InputStream inStream) throws IOException {
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(",");
            return new Task.Game(params[0], Integer.valueOf(params[1]), params[2], params[3]);
        }

        @Override
        public List<? extends Coder<?>> getCoderArguments() {
            return Collections.emptyList();
        }

        @Override
        public void verifyDeterministic() {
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
