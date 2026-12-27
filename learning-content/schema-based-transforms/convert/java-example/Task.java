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
//   name: convert
//   description: Convert example.
//   multifile: false
//   context_line: 133
//   categories:
//     - Quickstart
//   complexity: ADVANCED
//   tags:
//     - hellobeam

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.JavaFieldSchema;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.SchemaCoder;
import org.apache.beam.sdk.schemas.annotations.DefaultSchema;
import org.apache.beam.sdk.schemas.annotations.SchemaCreate;
import org.apache.beam.sdk.schemas.transforms.Convert;
import org.apache.beam.sdk.schemas.transforms.RenameFields;
import org.apache.beam.sdk.transforms.*;
import org.apache.beam.sdk.util.StreamUtils;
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
 * Purpose: Demonstrates converting a schema-aware PCollection<User> (with a nested Game object)
 * into a PCollection<Row> using Beam's Convert.to(Row.class) transform.
 *
 * Apache Beam concepts used in this example:
 * 1. @DefaultSchema(JavaFieldSchema.class) & @SchemaCreate:
 *    Marks Java classes for Beam schema support.
 * 2. Nested Schema & setSchema():
 *    Defines a schema with a nested Row field ("game") and registers User <-> Row converters.
 * 3. Convert.to(Row.class) & RowCoder:
 *    Materializes a typed PCollection<User> as schema-encoded Beam Row objects.
 * 4. Custom Coder<User>:
 *    Serializes User elements before schema conversion.
 */
public class Task {
    private static final Logger LOG = LoggerFactory.getLogger(Task.class);

    // @DefaultSchema(JavaFieldSchema.class) derives a schema from public fields;
    // @SchemaCreate marks the constructor Beam uses when converting back from Row.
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


    /*
     * Creates a 10-element PCollection<User>, defines nested Game and User schemas,
     * converts User elements into Rows via Convert.to(Row.class), logs them, and runs the pipeline.
     */
    public static void main(String[] args) {
        PipelineOptions options = PipelineOptionsFactory.fromArgs(args).create();
        Pipeline pipeline = Pipeline.create(options);

        PCollection<User> input = getProgressPCollection(pipeline);

        // Define explicit nested Schemas: gameSchema is embedded as a Row field inside schema.
        Schema gameSchema = Schema.builder()
                .addStringField("userId")
                .addInt32Field("score")
                .addStringField("gameId")
                .addStringField("date")
                .build();

        Schema schema = Schema.builder()
                .addStringField("userId")
                .addStringField("userName")
                .addRowField("game", gameSchema)
                .build();

        // Register the schema with custom User <-> Row converters, then use Convert.to(Row.class)
        // to materialize the PCollection<User> as a PCollection<Row> encoded with RowCoder.
        PCollection<Row> pCollection = input
                .setSchema(schema,
                        TypeDescriptor.of(User.class), user ->
                        {
                            Game game = user.game;

                            // Build the nested Row first using gameSchema.
                            Row gameRow = Row.withSchema(gameSchema)
                                    .addValues(game.userId, game.score, game.gameId, game.date)
                                    .build();

                            return Row.withSchema(schema)
                                    .addValues(user.userId, user.userName, gameRow).build();
                        },
                        row -> {
                            // Reverse conversion: reconstruct a User object from a Row.
                            String userId = row.getValue("userId");
                            String userName = row.getValue("userName");
                            Row game = row.getValue("game");

                            String gameId = game.getValue("gameId");
                            Integer gameScore = game.getValue("score");
                            String gameDate = game.getValue("date");
                            return new User(userId, userName, new Game(userId, gameScore, gameId, gameDate));
                        })
                .apply(Convert.to(Row.class))
                .setCoder(RowCoder.of(schema));

        pCollection
                .apply("User", ParDo.of(new LogOutput<>("Convert to Result")));

        pipeline.run();
    }
    /*
     * Reads gaming_data.csv from GCS, samples 10 random lines, parses them into Users,
     * and attaches CustomCoder. Input: Pipeline. Output: PCollection<User>.
     */
    public static PCollection<User> getProgressPCollection(Pipeline pipeline) {
        PCollection<String> rides = pipeline.apply(TextIO.read().from("gs://apache-beam-samples/game/small/gaming_data.csv"));
        final PTransform<PCollection<String>, PCollection<Iterable<String>>> sample = Sample.fixedSizeGlobally(10);
        return rides.apply(sample).apply(Flatten.iterables()).apply(ParDo.of(new ExtractUserProgressFn())).setCoder(CustomCoder.of());
    }

    /*
     * DoFn that splits a CSV line on commas and builds a User containing a nested Game.
     * Input: String (CSV row). Output: User.
     */
    static class ExtractUserProgressFn extends DoFn<String, User> {
        @ProcessElement
        public void processElement(ProcessContext c) {
            String[] items = c.element().split(",");
            c.output(new User(items[0], items[1], new Game(items[0], Integer.valueOf(items[2]), items[3], items[4])
            ));
        }
    }

    /*
     * Custom Coder that encodes and decodes User objects (and nested Game fields)
     * as delimited UTF-8 byte streams.
     */
    // Custom Coder<User> for serializing User objects before schema conversion.
    static class CustomCoder extends Coder<User> {
        private static final CustomCoder INSTANCE = new CustomCoder();

        public static CustomCoder of() {
            return INSTANCE;
        }

        @Override
        public void encode(User user, OutputStream outStream) throws IOException {
            String line = user.userId + "," + user.userName + ";" + user.game.score + "," + user.game.gameId + "," + user.game.date;
            outStream.write(line.getBytes());
        }

        @Override
        public User decode(InputStream inStream) throws IOException {
            final String serializedDTOs = new String(StreamUtils.getBytesWithoutClosing(inStream));
            String[] params = serializedDTOs.split(";");
            String[] user = params[0].split(",");
            String[] game = params[1].split(",");
            return new User(user[0], user[1], new Game(user[0], Integer.valueOf(game[0]), game[1], game[2]));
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
     * Generic static DoFn that logs each incoming element with a configurable prefix.
     * Input: T (e.g., Row). Output: none emitted (terminal logging sink).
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
