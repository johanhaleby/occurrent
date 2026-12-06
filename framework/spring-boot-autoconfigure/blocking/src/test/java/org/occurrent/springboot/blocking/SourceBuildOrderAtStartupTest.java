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

package org.occurrent.springboot.blocking;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.StartupMode;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.StartupWarnings;
import org.occurrent.springboot.blocking.SourceStartupFixture.Application;
import org.occurrent.springboot.blocking.SourceStartupFixture.Feed;
import org.occurrent.springboot.blocking.SourceStartupFixture.FirstReadLatchReader;
import org.occurrent.springboot.blocking.SourceStartupFixture.RecordingSupportConfiguration;
import org.occurrent.springboot.blocking.SourceStartupFixture.StandInSource;
import org.springframework.beans.factory.FactoryBean;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.GenericApplicationContext;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.occurrent.springboot.blocking.SourceStartupFixture.REFUSAL_START;
import static org.occurrent.springboot.blocking.SourceStartupFixture.TIMEOUT;
import static org.occurrent.springboot.blocking.SourceStartupFixture.causeChainOf;
import static org.occurrent.springboot.blocking.SourceStartupFixture.failureOf;
import static org.occurrent.springboot.blocking.SourceStartupFixture.reader;
import static org.occurrent.springboot.blocking.SourceStartupFixture.views;

/**
 * What a source built during the application's startup decides, on a {@code PushSubscriptionModel} and on a
 * {@code DomainEventFeed}. The start asks for the catch-up once every singleton is created, so a source that a
 * non-lazy singleton bean builds has accepted its ready by then, and one built after that, by an
 * {@code ApplicationRunner}, comes after a catch-up that was let through to read the store and is refused.
 * <p>
 * The sources are stand-ins that accept their ready the way the RabbitMQ and Kafka sources do, see
 * {@link SourceStartupFixture}. Container-free.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class SourceBuildOrderAtStartupTest {

    @ParameterizedTest
    @EnumSource(Feed.class)
    void two_sources_built_in_non_lazy_singleton_bean_methods_are_ready_before_a_waiting_start_that_waits_for_the_catch_up_with_no_warning_and_no_refusal(Feed feed) throws Exception {
        try (StartupWarnings warnings = StartupWarnings.capture();
             Application application = application(feed, StartupMode.DEFAULT, context -> {
                 context.registerBean("sourceA", StandInSource.class, () -> new StandInSource("A", feed.liveFeedReady(context)));
                 context.registerBean("sourceB", StandInSource.class, () -> new StandInSource("B", feed.liveFeedReady(context)));
             })) {
            // When
            ConfigurableApplicationContext context = application.start().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // Then
            assertThat(context.getBeansOfType(StandInSource.class)).as("sources built").containsOnlyKeys("sourceA", "sourceB");
            assertThat(views(context).findById("k")).as("state once the context has started, so the start waited for the catch-up").contains(1);
            assertThat(warnings.messages()).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource(Feed.class)
    void two_sources_built_in_non_lazy_singleton_bean_methods_are_ready_before_a_background_start_so_none_is_refused(Feed feed) throws Exception {
        try (StartupWarnings warnings = StartupWarnings.capture();
             Application application = application(feed, StartupMode.BACKGROUND, context -> {
                 context.registerBean("sourceA", StandInSource.class, () -> new StandInSource("A", feed.liveFeedReady(context)));
                 context.registerBean("sourceB", StandInSource.class, () -> new StandInSource("B", feed.liveFeedReady(context)));
             })) {
            // When
            ConfigurableApplicationContext context = application.start().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);

            // Then
            assertThat(context.getBeansOfType(StandInSource.class)).as("sources built").containsOnlyKeys("sourceA", "sourceB");
            await().atMost(TIMEOUT).untilAsserted(() -> assertThat(views(context).findById("k")).as("state of the catch-up in the background").contains(1));
            assertThat(warnings.messages()).isEmpty();
        }
    }

    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_source_built_by_an_ApplicationRunner_after_a_source_bean_was_built_is_refused_because_the_waiting_start_already_let_the_catch_up_read(Feed feed) throws Exception {
        List<String> builtByTheRunner = new CopyOnWriteArrayList<>();
        AtomicInteger readsWhenTheRunnerStarted = new AtomicInteger(-1);
        try (Application application = application(feed, StartupMode.DEFAULT, context -> {
            context.registerBean("sourceA", StandInSource.class, () -> new StandInSource("A", feed.liveFeedReady(context)));
            context.registerBean("sourceRunner", ApplicationRunner.class, () -> args -> {
                readsWhenTheRunnerStarted.set(reader(context).reads.get());
                new StandInSource("B", feed.liveFeedReady(context));
                builtByTheRunner.add("B");
            });
        })) {
            // When
            Throwable failure = failureOf(application.start());

            // Then
            assertThat(causeChainOf(failure)).as("what the application start threw, and its causes").anySatisfy(cause ->
                    assertThat(cause).isExactlyInstanceOf(IllegalStateException.class).hasMessageStartingWith(REFUSAL_START));
            assertThat(builtByTheRunner).as("sources the runner built").isEmpty();
            assertThat(readsWhenTheRunnerStarted).as("reads of the store when the runner started, so the start waited for the catch-up").hasValueGreaterThan(0);
        }
    }

    @ParameterizedTest
    @EnumSource(Feed.class)
    void two_sources_built_in_one_ApplicationRunner_have_the_second_refused_because_the_first_let_the_catch_up_read(Feed feed) throws Exception {
        List<String> builtByTheRunner = new CopyOnWriteArrayList<>();
        try (Application application = application(feed, StartupMode.DEFAULT, context -> context.registerBean("sourceRunner", ApplicationRunner.class, () -> args -> {
            FirstReadLatchReader reader = reader(context);
            new StandInSource("A", feed.liveFeedReady(context));
            builtByTheRunner.add("A");
            // The catch-up that was waiting for a ready reads once A's was accepted
            assertThat(reader.firstRead.await(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)).as("catch-up read the store").isTrue();
            new StandInSource("B", feed.liveFeedReady(context));
            builtByTheRunner.add("B");
        }))) {
            // When
            Throwable failure = failureOf(application.start());

            // Then
            assertThat(causeChainOf(failure)).as("what the application start threw, and its causes").anySatisfy(cause ->
                    assertThat(cause).isExactlyInstanceOf(IllegalStateException.class).hasMessageStartingWith(REFUSAL_START));
            assertThat(builtByTheRunner).as("sources the runner built").containsExactly("A");
        }
    }

    // A source that is the product of a FactoryBean is not created while the singletons are, since nothing asks for it
    // then. "A bean" is therefore not enough to be built before the catch-up, it has to be built during the
    // pre-instantiation of the singletons
    @ParameterizedTest
    @EnumSource(Feed.class)
    void a_source_that_is_the_product_of_a_FactoryBean_only_an_ApplicationRunner_asks_for_is_refused_while_the_eager_source_bean_is_not(Feed feed) throws Exception {
        AtomicInteger builtWhenTheRunnerStarted = new AtomicInteger(-1);
        List<String> builtEagerly = new CopyOnWriteArrayList<>();
        LazySourceFactoryBean lazySource = new LazySourceFactoryBean();
        try (Application application = application(feed, StartupMode.DEFAULT, context -> {
            context.registerBean("sourceA", StandInSource.class, () -> {
                builtEagerly.add("A");
                return new StandInSource("A", feed.liveFeedReady(context));
            });
            context.registerBean("sourceB", LazySourceFactoryBean.class, () -> {
                lazySource.liveFeedReady = feed.liveFeedReady(context);
                return lazySource;
            });
            context.registerBean("sourceRunner", ApplicationRunner.class, () -> args -> {
                builtWhenTheRunnerStarted.set(lazySource.built.get());
                context.getBean("sourceB");
            });
        })) {
            // When
            Throwable failure = failureOf(application.start());

            // Then
            assertThat(builtWhenTheRunnerStarted).as("sources the factory had built when the runner started").hasValue(0);
            assertThat(causeChainOf(failure)).as("what the application start threw, and its causes").anySatisfy(cause ->
                    assertThat(cause).isExactlyInstanceOf(IllegalStateException.class).hasMessageStartingWith(REFUSAL_START));
            assertThat(builtEagerly).as("sources built during the pre-instantiation of the singletons").containsExactly("A");
        }
    }

    private static Application application(Feed feed, StartupMode startupMode, Consumer<GenericApplicationContext> beans) {
        return new Application(List.of(RecordingSupportConfiguration.class, feed.configuration),
                context -> {
                    context.registerBean(feed.projection(startupMode));
                    beans.accept(context);
                });
    }

    private static final class LazySourceFactoryBean implements FactoryBean<StandInSource> {
        final AtomicInteger built = new AtomicInteger();
        volatile Runnable liveFeedReady;

        @Override
        public StandInSource getObject() {
            built.incrementAndGet();
            return new StandInSource("B", liveFeedReady);
        }

        @Override
        public Class<?> getObjectType() {
            return StandInSource.class;
        }
    }
}
