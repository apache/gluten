/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.gluten.substrait.expression;

import org.apache.gluten.substrait.type.TypeBuilder;

import io.substrait.proto.Expression;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

public class QueryContextNodeTest {

  private CastNode cast() {
    return ExpressionBuilder.makeCast(
        TypeBuilder.makeI64(false), ExpressionBuilder.makeIntLiteral(1), false);
  }

  @Test
  public void setsQueryContextIdOnTheWrappedExpressionOnly() {
    CastNode cast = cast();
    Expression proto = ExpressionBuilder.makeQueryContextNode(cast, 3).toProtobuf();
    assertEquals(3, proto.getQueryContextId());
    assertEquals(cast.toProtobuf(), proto.toBuilder().clearQueryContextId().build());
    assertEquals(0, proto.getCast().getInput().getQueryContextId());
  }

  @Test
  public void rejectsNonPositiveQueryContextId() {
    for (int id : new int[] {0, -1, Integer.MIN_VALUE}) {
      assertThrows(
          IllegalArgumentException.class, () -> ExpressionBuilder.makeQueryContextNode(cast(), id));
    }
  }
}
