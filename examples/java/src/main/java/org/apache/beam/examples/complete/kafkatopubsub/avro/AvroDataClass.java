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
package org.apache.beam.examples.complete.kafkatopubsub.avro;

import org.apache.beam.sdk.coders.DefaultCoder;
import org.apache.beam.sdk.extensions.avro.coders.AvroCoder;

/**
 * Example of AVRO serialization class. To configure your AVRO schema, change this class to
 * requirement schema definition
 */
/*
 * Purpose:
 * Defines a sample POJO representing the Avro schema for Kafka-to-Pub/Sub streaming messages.
 * Beginners learn how @DefaultCoder(AvroCoder.class) enables automatic Avro serialization in Beam.
 *
 * concepts used in this file:
 * 1. @DefaultCoder:
 *    Declares the default Coder Beam should use whenever this class appears in a PCollection.
 * 2. AvroCoder:
 *    Encodes and decodes Java POJOs using an inferred Apache Avro schema for worker transport and I/O.
 */
// AvroCoder derives an Avro schema from this POJO so Beam can serialize it between workers and into Pub/Sub.
@DefaultCoder(AvroCoder.class)
public class AvroDataClass {

  String field1;
  Float field2;
  Float field3;

  public AvroDataClass(String field1, Float field2, Float field3) {
    this.field1 = field1;
    this.field2 = field2;
    this.field3 = field3;
  }

  public String getField1() {
    return field1;
  }

  public void setField1(String field1) {
    this.field1 = field1;
  }

  public Float getField2() {
    return field2;
  }

  public void setField2(Float field2) {
    this.field2 = field2;
  }

  public Float getField3() {
    return field3;
  }

  public void setField3(Float field3) {
    this.field3 = field3;
  }
}
