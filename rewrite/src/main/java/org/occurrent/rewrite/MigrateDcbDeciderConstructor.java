/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.occurrent.rewrite;

import org.openrewrite.Cursor;
import org.openrewrite.ExecutionContext;
import org.openrewrite.Recipe;
import org.openrewrite.TreeVisitor;
import org.openrewrite.java.JavaParser;
import org.openrewrite.java.JavaTemplate;
import org.openrewrite.java.JavaVisitor;
import org.openrewrite.java.tree.*;

import java.util.List;
import java.util.stream.IntStream;

/**
 * Rewrites a call to the canonical {@code DcbDecider} constructor, {@code new DcbDecider<>(decider, criteria, tags)},
 * into {@code DcbDecider.from(decider, criteria, tags)} (ADR 188). The second component is a
 * {@code Function<C, DecisionBoundary<E>>} now, so a criteria function stops compiling in the constructor, and
 * {@code from} takes the same three arguments and keeps the {@code DcbCriteria} it returns as it is. Explicit type
 * arguments move to the call, {@code DcbDecider.<C, S, E>from(...)}. A record pattern on {@code DcbDecider} is left
 * alone, since what its second binding is used for is a judgement about the code that follows it. A call that already
 * compiles against the 0.35.0 constructor is left as it is too. Java only, a Kotlin caller needs the manual steps in
 * doc/migration/upgrading-to-0.35.0.md.
 */
public class MigrateDcbDeciderConstructor extends Recipe {

    private static final String DCB_DECIDER = "org.occurrent.dsl.dcb.DcbDecider";
    private static final String FUNCTION = "java.util.function.Function";
    private static final String DECISION_BOUNDARY = "org.occurrent.dsl.dcb.DecisionBoundary";

    // JavaTemplate parses the template with its own parser, which doesn't see the classpath of the source being
    // migrated, so DcbDecider.from is taught to it here. The parameters have the real signature's types, because on
    // JDK 25 a from whose S and E appear in no parameter leaves the rewritten call without a type
    private static final String DCB_DECIDER_STUB = """
            package org.occurrent.dsl.dcb;

            import org.occurrent.application.service.dcb.TagGenerator;
            import org.occurrent.dsl.decider.Decider;
            import org.occurrent.eventstore.api.dcb.DcbCriteria;

            import java.util.function.Function;

            public record DcbDecider<C, S, E>(Decider<C, S, E> decider, Function<C, ?> boundary, TagGenerator<E> tags) {
                public static <C, S, E> DcbDecider<C, S, E> from(Decider<C, S, E> decider, Function<C, DcbCriteria> criteria, TagGenerator<E> tags) {
                    return null;
                }
            }
            """;
    private static final String DECIDER_STUB = """
            package org.occurrent.dsl.decider;
            public interface Decider<C, S, E> {
            }
            """;
    private static final String TAG_GENERATOR_STUB = """
            package org.occurrent.application.service.dcb;
            public interface TagGenerator<E> {
            }
            """;
    private static final String DCB_CRITERIA_STUB = """
            package org.occurrent.eventstore.api.dcb;
            public interface DcbCriteria {
            }
            """;

    @Override
    public String getDisplayName() {
        return "Replace the canonical `DcbDecider` constructor with `DcbDecider.from`";
    }

    @Override
    public String getDescription() {
        return "`DcbDecider`'s second component is a `Function<C, DecisionBoundary<E>>` named `boundary` now (ADR 188), so a " +
               "`DcbCriteria` function passed to the canonical constructor stops compiling. This rewrites " +
               "`new DcbDecider<>(decider, criteria, tags)` into `DcbDecider.from(decider, criteria, tags)`, which takes the same " +
               "arguments and reads, appends and keys snapshots with the same `DcbCriteria`. Explicit type arguments move to the " +
               "call. A record pattern on `DcbDecider` is left alone, and a call that already compiles against the 0.35.0 " +
               "constructor is left as it is. See doc/migration/upgrading-to-0.35.0.md. Java only, a Kotlin caller needs the " +
               "manual steps instead.";
    }

    @Override
    public TreeVisitor<?, ExecutionContext> getVisitor() {
        return new JavaVisitor<>() {

            @Override
            public J visitNewClass(J.NewClass newClass, ExecutionContext ctx) {
                J visited = super.visitNewClass(newClass, ctx);
                if (!(visited instanceof J.NewClass n) || !isJavaSource() || n.getBody() != null || n.getArguments().size() != 3) {
                    return visited;
                }
                TypeTree clazz = n.getClazz();
                JContainer<Expression> typeArguments = null;
                JavaType type = clazz == null ? null : clazz.getType();
                if (clazz instanceof J.ParameterizedType parameterized) {
                    type = parameterized.getClazz().getType();
                    typeArguments = parameterized.getPadding().getTypeParameters();
                }
                if (!TypeUtils.isOfClassType(type, DCB_DECIDER) || resolvesToTheBoundaryConstructor(n)) {
                    return n;
                }
                List<Expression> args = n.getArguments();

                // A qualified constructor call stays qualified, since the file may import no DcbDecider or another one
                J rawClazz = clazz instanceof J.ParameterizedType parameterized ? parameterized.getClazz() : clazz;
                String receiver = rawClazz instanceof J.FieldAccess ? DCB_DECIDER : "DcbDecider";
                J.MethodInvocation from = JavaTemplate.builder(receiver + ".from(#{any()}, #{any()}, #{any()})")
                        .imports(DCB_DECIDER)
                        .javaParser(JavaParser.fromJavaVersion().dependsOn(DCB_DECIDER_STUB, DECIDER_STUB, TAG_GENERATOR_STUB, DCB_CRITERIA_STUB))
                        .build()
                        .apply(new Cursor(getCursor().getParentOrThrow(), n), n.getCoordinates().replace(),
                                args.get(0).withPrefix(Space.EMPTY), args.get(1), args.get(2));
                // A diamond has no type arguments to keep, and its empty container would print as DcbDecider.<>from
                if (typeArguments != null && typeArguments.getElements().stream().noneMatch(J.Empty.class::isInstance)) {
                    from = from.getPadding().withTypeParameters(typeArguments);
                }
                return from.withPrefix(n.getPrefix());
            }

            // A call that resolves to the 0.35.0 constructor compiles already, and from doesn't take its boundary. Only
            // the raw class of the Function's return type is read, so this holds whether javac bound C and E or not
            private boolean resolvesToTheBoundaryConstructor(J.NewClass newClass) {
                JavaType.Method constructor = newClass.getConstructorType();
                if (constructor == null || constructor.getParameterTypes().size() != 3) {
                    return false;
                }
                return declaredSignatureOf(constructor).get(1) instanceof JavaType.Parameterized function
                       && TypeUtils.isOfClassType(function, FUNCTION)
                       && function.getTypeParameters().size() == 2
                       && TypeUtils.isAssignableTo(DECISION_BOUNDARY, function.getTypeParameters().get(1));
            }

            // A raw call resolves to the constructor with erased parameters, a bare Function in both 0.34.0 and
            // 0.35.0, so this reads the parameters as the declaring type declares them
            private List<JavaType> declaredSignatureOf(JavaType.Method constructor) {
                List<JavaType> resolved = constructor.getParameterTypes();
                return constructor.getDeclaringType().getMethods().stream()
                        .filter(JavaType.Method::isConstructor)
                        .map(JavaType.Method::getParameterTypes)
                        .filter(declared -> declared.size() == resolved.size())
                        .filter(declared -> IntStream.range(0, declared.size()).allMatch(i -> sameErasure(declared.get(i), resolved.get(i))))
                        .findFirst()
                        .orElse(resolved);
            }

            private boolean sameErasure(JavaType declared, JavaType resolved) {
                JavaType.FullyQualified declaredClass = TypeUtils.asFullyQualified(declared);
                JavaType.FullyQualified resolvedClass = TypeUtils.asFullyQualified(resolved);
                return declaredClass != null && resolvedClass != null
                       && declaredClass.getFullyQualifiedName().equals(resolvedClass.getFullyQualifiedName());
            }

            // rewrite-kotlin represents a Kotlin call with the same J nodes the Java LST uses, and K.CompilationUnit
            // is not a J.CompilationUnit, so this keeps the Java template off a Kotlin source
            private boolean isJavaSource() {
                return getCursor().firstEnclosing(J.CompilationUnit.class) != null;
            }
        };
    }
}
