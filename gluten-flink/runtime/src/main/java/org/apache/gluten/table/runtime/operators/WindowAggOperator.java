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
package org.apache.gluten.table.runtime.operators;

import io.github.zhztheplayer.velox4j.plan.StatefulPlanNode;
import io.github.zhztheplayer.velox4j.type.RowType;

import java.util.Map;

/**
 * Gluten window aggregate operator: the window state lives in the native keyed state backend built
 * from the plan's KeyedStateSpec, so no Java-side state is involved. The native state is
 * initialized by {@link GlutenOneInputOperator#initializeNativeState}, as for every other gluten
 * one-input operator.
 */
public class WindowAggOperator<IN, OUT, W> extends GlutenOneInputOperator<IN, OUT> {

  public WindowAggOperator(
      StatefulPlanNode plan,
      String id,
      RowType inputType,
      Map<String, RowType> outputTypes,
      Class<IN> inClass,
      Class<OUT> outClass,
      String description) {
    super(plan, id, inputType, outputTypes, inClass, outClass, description);
  }

  @Override
  public <NIN, NOUT> WindowAggOperator<NIN, NOUT, W> cloneWithInputOutputClasses(
      StatefulPlanNode plan, Class<NIN> newInClass, Class<NOUT> newOutClass) {
    return new WindowAggOperator<>(
        getPlanNode(),
        getId(),
        getInputType(),
        getOutputTypes(),
        newInClass,
        newOutClass,
        getDescription());
  }

  @Override
  public void setCurrentKey(Object key) {}
}
