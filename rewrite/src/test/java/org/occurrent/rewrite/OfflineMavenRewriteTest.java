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

import org.openrewrite.ExecutionContext;
import org.openrewrite.maven.MavenExecutionContextView;
import org.openrewrite.maven.tree.MavenRepository;
import org.openrewrite.test.RewriteTest;
import org.openrewrite.test.SourceSpec;

import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/**
 * A {@link RewriteTest} whose {@code pom.xml} sources resolve only against the stub POMs in
 * {@code src/test/resources/offline-maven-repo}, so no test downloads anything. A test that declares a new
 * dependency needs a stub for it. The stubs use {@code pom} packaging because a {@code file:} repository rejects a
 * jar-packaged POM that has no jar next to it.
 */
interface OfflineMavenRewriteTest extends RewriteTest {

    // Overrides the default context rather than setting one on the RecipeSpec, which keeps the fail-on-error handler
    @Override
    default ExecutionContext defaultExecutionContext(SourceSpec<?>[] sourceSpecs) {
        ExecutionContext ctx = RewriteTest.super.defaultExecutionContext(sourceSpecs);
        MavenExecutionContextView.view(ctx)
                .setRepositories(List.of(stubRepository()))
                .setAddCentralRepository(false)
                .setAddLocalRepository(false);
        return ctx;
    }

    private static MavenRepository stubRepository() {
        URL directory = Objects.requireNonNull(OfflineMavenRewriteTest.class.getResource("/offline-maven-repo"));
        try {
            return MavenRepository.builder()
                    .id("offline-stubs")
                    .uri(Path.of(directory.toURI()).toUri().toString())
                    .build();
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }
}
