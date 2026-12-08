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
package org.apache.gluten.test;

import org.apache.gluten.execution.TaskSerializationCheck$;

import org.apache.spark.SparkContext;
import org.apache.spark.rdd.RDD;
import org.apache.spark.serializer.SerializerInstance;
import org.apache.spark.sql.execution.SparkPlan;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.ClassWriter;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;
import org.scalatest.Outcome;

import java.io.IOException;
import java.io.ObjectOutputStream;
import java.io.OutputStream;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.nio.ByteBuffer;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;

import scala.Function1;
import scala.Tuple2;
import scala.reflect.ClassTag;

/**
 * Detects {@code SparkPlan} references in Spark task payloads during Velox ScalaTest runs.
 *
 * <ul>
 *   <li>{@code SuperEngine.runTestImpl} starts an observation for each test and validates its
 *       outcome.
 *   <li>{@code SparkPlan.execute}, {@code executeColumnar}, and {@code executeWrite} record the
 *       plan ID and returned RDD ID for attribution.
 *   <li>{@code DAGScheduler.submitMissingTasks} enables observation while Spark serializes a
 *       stage's {@code (RDD, func)} or {@code (RDD, shuffleDependency)} payload.
 *   <li>{@code JavaSerializationStream} uses {@link ObservingStream}. Its {@code replaceObject}
 *       collects the RDDs visited during serialization and flags any {@code SparkPlan}, returning
 *       each original object to the serializer.
 * </ul>
 *
 * <p>If the payload contains a {@code SparkPlan}, closing the stream triggers a separate diagnostic
 * pass. That pass stops at each {@code GlutenPlan} operator's input RDDs to isolate references
 * introduced by that operator.
 */
public final class TaskSerializationAgent {
  private static final String SPARK_STREAM = "org/apache/spark/serializer/JavaSerializationStream";
  private static final String SPARK_PLAN = "org/apache/spark/sql/execution/SparkPlan";
  private static final String DAGSCHEDULER = "org/apache/spark/scheduler/DAGScheduler";
  private static final String SERIALIZER = "org/apache/spark/serializer/SerializerInstance";
  private static final String SCALATEST_ENGINE = "org/scalatest/SuperEngine";
  private static final String OUTPUT_STREAM = "java/io/ObjectOutputStream";
  private static final String AGENT = TaskSerializationAgent.class.getName().replace('.', '/');
  private static final String OBSERVING_STREAM = AGENT + "$ObservingStream";
  private static final Set<Observation> ACTIVE = ConcurrentHashMap.newKeySet();
  private static final ThreadLocal<Observation> CURRENT = new ThreadLocal<>();
  private static final ThreadLocal<Set<Observation>> SERIALIZING_TASK = new ThreadLocal<>();

  private TaskSerializationAgent() {}

  public static void premain(String args, Instrumentation instrumentation) {
    instrumentation.addTransformer(
        new ClassFileTransformer() {
          @Override
          public byte[] transform(
              ClassLoader loader,
              String name,
              Class<?> defined,
              ProtectionDomain domain,
              byte[] bytes) {
            if (!SPARK_STREAM.equals(name)
                && !SPARK_PLAN.equals(name)
                && !DAGSCHEDULER.equals(name)
                && !SCALATEST_ENGINE.equals(name)) {
              return null;
            }
            ClassReader reader = new ClassReader(bytes);
            ClassWriter writer = new ClassWriter(reader, ClassWriter.COMPUTE_MAXS);
            reader.accept(
                new ClassVisitor(Opcodes.ASM9, writer) {
                  @Override
                  public MethodVisitor visitMethod(
                      int access, String method, String desc, String signature, String[] errors) {
                    MethodVisitor out = super.visitMethod(access, method, desc, signature, errors);
                    if (SPARK_STREAM.equals(name) && "<init>".equals(method)) {
                      return observeStream(out);
                    }
                    if (SPARK_PLAN.equals(name)
                        && ("execute".equals(method)
                            || "executeColumnar".equals(method)
                            || "executeWrite".equals(method))
                        && desc.endsWith(")Lorg/apache/spark/rdd/RDD;")) {
                      return observeOperatorOutput(out);
                    }
                    if (SCALATEST_ENGINE.equals(name) && "runTestImpl".equals(method)) {
                      return observeTest(out);
                    }
                    if (DAGSCHEDULER.equals(name) && "submitMissingTasks".equals(method)) {
                      return observeTaskSerialization(out);
                    }
                    return out;
                  }
                },
                0);
            return writer.toByteArray();
          }
        });
  }

  private static MethodVisitor observeStream(MethodVisitor out) {
    return new MethodVisitor(Opcodes.ASM9, out) {
      @Override
      public void visitTypeInsn(int opcode, String type) {
        boolean createsStream = opcode == Opcodes.NEW && OUTPUT_STREAM.equals(type);
        super.visitTypeInsn(opcode, createsStream ? OBSERVING_STREAM : type);
      }

      @Override
      public void visitMethodInsn(
          int opcode, String owner, String called, String desc, boolean iface) {
        boolean createsStream =
            opcode == Opcodes.INVOKESPECIAL
                && OUTPUT_STREAM.equals(owner)
                && "<init>".equals(called)
                && "(Ljava/io/OutputStream;)V".equals(desc);
        super.visitMethodInsn(
            opcode, createsStream ? OBSERVING_STREAM : owner, called, desc, iface);
      }
    };
  }

  private static MethodVisitor observeOperatorOutput(MethodVisitor out) {
    return new MethodVisitor(Opcodes.ASM9, out) {
      @Override
      public void visitInsn(int opcode) {
        if (opcode == Opcodes.ARETURN) {
          // Leave the original return value on the stack.
          super.visitInsn(Opcodes.DUP);
          super.visitVarInsn(Opcodes.ALOAD, 0);
          super.visitMethodInsn(
              Opcodes.INVOKESTATIC,
              AGENT,
              "recordOperatorOutput",
              "(Ljava/lang/Object;Ljava/lang/Object;)V",
              false);
        }
        super.visitInsn(opcode);
      }
    };
  }

  private static MethodVisitor observeTest(MethodVisitor out) {
    return new MethodVisitor(Opcodes.ASM9, out) {
      @Override
      public void visitMethodInsn(
          int opcode, String owner, String method, String desc, boolean iface) {
        if (opcode == Opcodes.INVOKEINTERFACE
            && "scala/Function1".equals(owner)
            && "apply".equals(method)
            && "(Ljava/lang/Object;)Ljava/lang/Object;".equals(desc)) {
          // runTestImpl's first two arguments are the suite and the test name.
          super.visitVarInsn(Opcodes.ALOAD, 1);
          super.visitVarInsn(Opcodes.ALOAD, 2);
          super.visitMethodInsn(
              Opcodes.INVOKESTATIC,
              AGENT,
              "runTest",
              "(Lscala/Function1;Ljava/lang/Object;Ljava/lang/Object;"
                  + "Ljava/lang/String;)Ljava/lang/Object;",
              false);
        } else {
          super.visitMethodInsn(opcode, owner, method, desc, iface);
        }
      }
    };
  }

  private static MethodVisitor observeTaskSerialization(MethodVisitor out) {
    return new MethodVisitor(Opcodes.ASM9, out) {
      @Override
      public void visitMethodInsn(
          int opcode, String owner, String method, String desc, boolean iface) {
        if (opcode == Opcodes.INVOKEVIRTUAL
            && SERIALIZER.equals(owner)
            && "serialize".equals(method)
            && "(Ljava/lang/Object;Lscala/reflect/ClassTag;)Ljava/nio/ByteBuffer;".equals(desc)) {
          super.visitMethodInsn(
              Opcodes.INVOKESTATIC,
              AGENT,
              "serializeTask",
              "(L"
                  + SERIALIZER
                  + ";Ljava/lang/Object;Lscala/reflect/ClassTag;)Ljava/nio/ByteBuffer;",
              false);
        } else {
          super.visitMethodInsn(opcode, owner, method, desc, iface);
        }
      }
    };
  }

  private static RDD<?> taskRootRdd(Object value) {
    // Spark writes (rdd, func) or (rdd, shuffleDependency), then writes task metrics separately.
    if (!(value instanceof Tuple2)) {
      return null;
    }
    Object root = ((Tuple2<?, ?>) value)._1();
    return root instanceof RDD ? (RDD<?>) root : null;
  }

  public static <T> ByteBuffer serializeTask(
      SerializerInstance serializer, T value, ClassTag<T> classTag) {
    if (ACTIVE.isEmpty() || taskRootRdd(value) == null) {
      return serializer.serialize(value, classTag);
    }
    Set<Observation> previous = SERIALIZING_TASK.get();
    // The scheduler thread matches task RDDs against the outputs recorded by each active test.
    SERIALIZING_TASK.set(new HashSet<>(ACTIVE));
    try {
      return serializer.serialize(value, classTag);
    } finally {
      if (previous == null) {
        SERIALIZING_TASK.remove();
      } else {
        SERIALIZING_TASK.set(previous);
      }
    }
  }

  public static void recordOperatorOutput(Object output, Object operator) {
    Observation observation = CURRENT.get();
    if (observation == null && ACTIVE.size() == 1) {
      // AQE can build RDDs off the test thread. Use the sole active test in that case.
      observation = ACTIVE.stream().findFirst().orElse(null);
    }
    if (observation != null) {
      TaskSerializationCheck$.MODULE$.recordOutput(
          observation, (SparkPlan) operator, (RDD<?>) output);
    }
  }

  public static Object runTest(
      Function1<Object, Object> body, Object test, Object suite, String testName) {
    Observation observation = new Observation();
    Observation previous = CURRENT.get();
    CURRENT.set(observation);
    ACTIVE.add(observation);
    try {
      Outcome outcome = (Outcome) body.apply(test);
      return TaskSerializationCheck$.MODULE$.validate(
          observation, suite.getClass().getName(), testName, outcome);
    } finally {
      ACTIVE.remove(observation);
      if (previous == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(previous);
      }
    }
  }

  public static final class Observation {
    private final Map<SparkContext, ContextOutputs> outputsByContext = new WeakHashMap<>();
    private final Map<String, Set<String>> captures = new HashMap<>();
    private Throwable diagnosticFailure;

    public synchronized Set<Integer> outputIds(SparkContext context, int operatorId) {
      ContextOutputs outputs = outputsByContext.get(context);
      Set<Integer> ids = outputs == null ? null : outputs.rddsByOperator.get(operatorId);
      return ids == null ? Collections.emptySet() : new HashSet<>(ids);
    }

    public synchronized void recordOutput(
        SparkContext context, int operatorId, int outputId, Owner owner) {
      ContextOutputs outputs =
          outputsByContext.computeIfAbsent(context, key -> new ContextOutputs());
      outputs.rddsByOperator.computeIfAbsent(operatorId, key -> new HashSet<>()).add(outputId);
      if (owner != null) {
        outputs
            .ownersByRdd
            .computeIfAbsent(outputId, key -> new HashMap<>())
            .put(operatorId, owner);
      }
    }

    public synchronized Collection<Owner> owners(SparkContext context, int outputId) {
      ContextOutputs outputs = outputsByContext.get(context);
      Map<Integer, Owner> owners = outputs == null ? null : outputs.ownersByRdd.get(outputId);
      return owners == null ? Collections.emptyList() : new ArrayList<>(owners.values());
    }

    public synchronized void recordCaptures(String operatorClass, Set<String> planClasses) {
      if (!planClasses.isEmpty()) {
        captures.computeIfAbsent(operatorClass, key -> new HashSet<>()).addAll(planClasses);
      }
    }

    public synchronized Map<String, Set<String>> captures() {
      Map<String, Set<String>> snapshot = new HashMap<>();
      captures.forEach((operator, plans) -> snapshot.put(operator, new HashSet<>(plans)));
      return snapshot;
    }

    public synchronized void recordDiagnosticFailure(Throwable failure) {
      if (diagnosticFailure == null) {
        diagnosticFailure = failure;
      }
    }

    public synchronized Throwable diagnosticFailure() {
      return diagnosticFailure;
    }
  }

  private static final class ContextOutputs {
    private final Map<Integer, Set<Integer>> rddsByOperator = new HashMap<>();
    private final Map<Integer, Map<Integer, Owner>> ownersByRdd = new HashMap<>();
  }

  public static final class Owner {
    public final String operatorClass;
    public final Set<Integer> inputIds;

    public Owner(String operatorClass, Set<Integer> inputIds) {
      this.operatorClass = operatorClass;
      this.inputIds = inputIds;
    }
  }

  public static final class ObservingStream extends ObjectOutputStream {
    private final Set<Observation> observations;
    private Set<RDD<?>> rdds;
    private SparkContext context;
    private boolean first = true;
    private boolean hasSparkPlan;

    public ObservingStream(OutputStream out) throws IOException {
      super(out);
      observations = SERIALIZING_TASK.get();
      if (observations != null) {
        enableReplaceObject(true);
      }
    }

    @Override
    protected Object replaceObject(Object value) {
      if (first) {
        RDD<?> root = taskRootRdd(value);
        if (root != null) {
          context = root.context();
          rdds = Collections.newSetFromMap(new IdentityHashMap<>());
        }
        first = false;
      }
      if (rdds != null) {
        if (value instanceof RDD) {
          rdds.add((RDD<?>) value);
        } else if (value instanceof SparkPlan) {
          hasSparkPlan = true;
        }
      }
      return value;
    }

    @Override
    public void close() throws IOException {
      try {
        super.close();
        if (hasSparkPlan) {
          observations.forEach(
              observation ->
                  TaskSerializationCheck$.MODULE$.inspectTask(observation, context, rdds));
        }
      } finally {
        hasSparkPlan = false;
        rdds = null;
        context = null;
      }
    }
  }
}
