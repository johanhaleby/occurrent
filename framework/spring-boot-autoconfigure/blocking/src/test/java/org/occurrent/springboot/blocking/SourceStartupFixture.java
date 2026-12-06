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

import io.cloudevents.CloudEvent;
import org.occurrent.annotation.Projection;
import org.occurrent.annotation.Source;
import org.occurrent.annotation.StartupMode;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.dsl.projection.blocking.DomainEventFeed;
import org.occurrent.dsl.view.ViewStateRepository;
import org.occurrent.eventstore.api.PositionRange;
import org.occurrent.eventstore.api.blocking.PositionOrderedReader;
import org.occurrent.filter.Filter;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.SupportConfiguration;
import org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.TestEvent;
import org.occurrent.subscription.push.blocking.PushSubscriptionModel;
import org.springframework.boot.Banner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.context.logging.LoggingApplicationListener;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.support.GenericApplicationContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.occurrent.springboot.blocking.LiveFeedReadyStartupFixture.countingInto;

/**
 * What the tests of a source built at, or after, the application's startup share. The application is a
 * {@link SpringApplication}, so an {@code ApplicationRunner} runs after the refresh as it does in a Spring Boot
 * application, and it runs on a thread of its own, so a start that waits for good fails the test on its timeout
 * instead of hanging the build.
 * <p>
 * The RabbitMQ and Kafka sources accept their ready by calling {@code liveFeedReady()} on the model or feed they are
 * built on, and a refused ready fails their build. {@link StandInSource} does the same call and nothing else, which is
 * all the registrar can tell them apart by, so these tests need no broker.
 */
final class SourceStartupFixture {

    static final Duration TIMEOUT = Duration.ofSeconds(10);

    static final String REFUSAL_START = "liveFeedReady() was called after a catch-up";

    private SourceStartupFixture() {
    }

    /**
     * A source that has accepted its ready once its constructor returned, and has thrown what the feed threw when the
     * ready was refused.
     */
    static final class StandInSource {
        final String name;

        StandInSource(String name, Runnable liveFeedReady) {
            this.name = name;
            liveFeedReady.run();
        }
    }

    /**
     * The model or feed a projection catches up from, in the two shapes {@code @Projection(source = PUSH)} takes.
     */
    enum Feed {
        PUSH_SUBSCRIPTION_MODEL("push-model", PushSubscriptionModelConfiguration.class, PushModelProjection.class, BackgroundPushModelProjection.class,
                context -> context.getBean(PushSubscriptionModel.class)::liveFeedReady),
        DOMAIN_EVENT_FEED("domain-feed", DomainEventFeedConfiguration.class, DomainEventFeedProjection.class, BackgroundDomainEventFeedProjection.class,
                context -> context.getBean(DomainEventFeed.class)::liveFeedReady);

        final String projectionId;
        final Class<?> configuration;
        private final Class<?> projection;
        private final Class<?> backgroundProjection;
        private final Function<ApplicationContext, Runnable> liveFeedReady;

        Feed(String projectionId, Class<?> configuration, Class<?> projection, Class<?> backgroundProjection, Function<ApplicationContext, Runnable> liveFeedReady) {
            this.projectionId = projectionId;
            this.configuration = configuration;
            this.projection = projection;
            this.backgroundProjection = backgroundProjection;
            this.liveFeedReady = liveFeedReady;
        }

        Class<?> projection(StartupMode startupMode) {
            return startupMode == StartupMode.BACKGROUND ? backgroundProjection : projection;
        }

        // Resolves the feed when called, so a source can name it from inside its own bean method or runner
        Runnable liveFeedReady(ApplicationContext context) {
            return liveFeedReady.apply(context);
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class PushSubscriptionModelConfiguration {
        @Bean
        PushSubscriptionModel pushModel() {
            return new PushSubscriptionModel();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class DomainEventFeedConfiguration {
        @Bean
        DomainEventFeed<TestEvent> domainEventFeed(PositionOrderedReader reader, CloudEventConverter<TestEvent> converter) {
            return new DomainEventFeed<>(reader, converter, TestEvent::id);
        }
    }

    static class PushModelProjection {
        @Projection(id = "push-model", source = Source.PUSH, subscriptionModelName = "pushModel")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    static class BackgroundPushModelProjection {
        @Projection(id = "push-model", source = Source.PUSH, subscriptionModelName = "pushModel", startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    static class DomainEventFeedProjection {
        @Projection(id = "domain-feed", source = Source.PUSH, subscriptionModelName = "domainEventFeed")
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    static class BackgroundDomainEventFeedProjection {
        @Projection(id = "domain-feed", source = Source.PUSH, subscriptionModelName = "domainEventFeed", startupMode = StartupMode.BACKGROUND)
        org.occurrent.dsl.projection.Projection<Integer, TestEvent, String> projection() {
            return countingInto("k");
        }
    }

    /**
     * The support the other startup tests use, with a reader that tells the test when the catch-up first reads.
     */
    @Configuration(proxyBeanMethods = false)
    static class RecordingSupportConfiguration extends SupportConfiguration {
        @Override
        @Bean
        PositionOrderedReader reader() {
            return new FirstReadLatchReader(LiveFeedReadyStartupFixture.historyOf("history"));
        }
    }

    // Counts down on its first read, which is after the catch-up passed the fence
    static final class FirstReadLatchReader implements PositionOrderedReader {
        private final PositionOrderedReader delegate;
        final CountDownLatch firstRead = new CountDownLatch(1);
        final AtomicInteger reads = new AtomicInteger();

        FirstReadLatchReader(PositionOrderedReader delegate) {
            this.delegate = delegate;
        }

        @Override
        public Stream<CloudEvent> readInPositionOrder(Filter filter, PositionRange range) {
            recordRead();
            return delegate.readInPositionOrder(filter, range);
        }

        @Override
        public long currentPosition() {
            recordRead();
            return delegate.currentPosition();
        }

        @Override
        public boolean writesPosition() {
            return delegate.writesPosition();
        }

        private void recordRead() {
            reads.incrementAndGet();
            firstRead.countDown();
        }
    }

    @SuppressWarnings("unchecked")
    static ViewStateRepository<Integer, String> views(ApplicationContext context) {
        return context.getBean(ViewStateRepository.class);
    }

    static FirstReadLatchReader reader(ApplicationContext context) {
        return (FirstReadLatchReader) context.getBean(PositionOrderedReader.class);
    }

    /**
     * What a failed run threw, taken from the future of {@link Application#start()}.
     */
    static Throwable failureOf(Future<?> run) throws InterruptedException, TimeoutException {
        try {
            run.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (ExecutionException e) {
            return e.getCause();
        }
        throw new AssertionError("The application started, and a failure was expected");
    }

    // The throwable and every cause under it
    static List<Throwable> causeChainOf(Throwable failure) {
        List<Throwable> chain = new ArrayList<>();
        for (Throwable cause = failure; cause != null && !chain.contains(cause); cause = cause.getCause()) {
            chain.add(cause);
        }
        return chain;
    }

    /**
     * A Spring Boot application of the configurations given, without a web server or a logging system of its own, since
     * that would reset the appender a test captures the registrar's warning with.
     */
    static final class Application implements AutoCloseable {
        private final SpringApplication application;
        private final AtomicReference<GenericApplicationContext> context = new AtomicReference<>();
        private final ExecutorService starter = Executors.newSingleThreadExecutor(Thread.ofPlatform().daemon().name("context-start").factory());

        Application(List<Class<?>> configurations, Consumer<GenericApplicationContext> beans) {
            application = new SpringApplication(configurations.toArray(Class<?>[]::new));
            application.setWebApplicationType(WebApplicationType.NONE);
            application.setBannerMode(Banner.Mode.OFF);
            application.setRegisterShutdownHook(false);
            application.setListeners(application.getListeners().stream().filter(listener -> !(listener instanceof LoggingApplicationListener)).toList());
            application.addInitializers(applicationContext -> {
                GenericApplicationContext generic = (GenericApplicationContext) applicationContext;
                generic.registerBean(OccurrentBlockingAnnotationBeanPostProcessor.class, OccurrentBlockingAnnotationBeanPostProcessor::new);
                beans.accept(generic);
                context.set(generic);
            });
        }

        /**
         * Starts the application on a thread of its own, and returns what the start ends with. The runners run before it does.
         */
        Future<ConfigurableApplicationContext> start() {
            Callable<ConfigurableApplicationContext> run = () -> application.run();
            return starter.submit(run);
        }

        /**
         * The context, which has been refreshed once an {@code ApplicationRunner} runs.
         */
        GenericApplicationContext context() {
            return context.get();
        }

        @Override
        public void close() {
            starter.shutdownNow();
            GenericApplicationContext started = context.get();
            if (started != null) {
                started.close();
            }
        }
    }
}
