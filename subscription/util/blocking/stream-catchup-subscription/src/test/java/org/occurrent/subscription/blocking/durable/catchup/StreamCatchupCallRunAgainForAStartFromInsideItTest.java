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

package org.occurrent.subscription.blocking.durable.catchup;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.eventstore.inmemory.InMemoryEventStore;
import org.occurrent.subscription.inmemory.InMemorySubscriptionModel;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A {@code stop()} or a {@code shutdown()} made from inside the wrapped model's {@code start(..)} is run again for the
 * start once the wrapped start has returned. When that call throws, the start's own outcome stands, so the start
 * returns, and the failure is logged at {@code ERROR} naming the model. A shutdown run that way is no longer counted as
 * under way once it has run, so a later start starts the wrapped model again.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(40)
class StreamCatchupCallRunAgainForAStartFromInsideItTest {

    private InMemorySubscriptionModel inMemory;
    private HookedSubscriptionModel wrapped;
    private StreamCatchupSubscriptionModel model;
    private ExecutorService executor;
    private Logger modelLog;
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private final List<String> calls = new CopyOnWriteArrayList<>();
    private final AtomicBoolean acted = new AtomicBoolean();
    private final AtomicBoolean wrappedStartWentOn = new AtomicBoolean();
    private final AtomicReference<@Nullable Throwable> thrownInsideTheStart = new AtomicReference<>();

    @BeforeEach
    void create_a_stopped_model_over_a_wrapped_model() {
        inMemory = new InMemorySubscriptionModel();
        wrapped = new HookedSubscriptionModel(inMemory);
        model = new StreamCatchupSubscriptionModel(wrapped, new InMemoryEventStore(inMemory).withoutStreamPosition(), new CatchupSubscriptionModelConfig(100));
        executor = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "call-on-a-thread");
            thread.setDaemon(true);
            return thread;
        });
        modelLog = (Logger) LoggerFactory.getLogger(AbstractCatchupSubscriptionModel.class);
        logged.list = new CopyOnWriteArrayList<>();
        logged.start();
        modelLog.addAppender(logged);
        model.stop();
        assertThat(model.stopped).as("whether the model is stopped before the start").isTrue();
    }

    @AfterEach
    void shut_down() {
        try {
            modelLog.detachAppender(logged);
            logged.stop();
            executor.shutdownNow();
            wrapped.beforeStart = () -> {
            };
            wrapped.beforeStop = () -> {
            };
            wrapped.beforeShutdown = () -> {
            };
        } finally {
            model.shutdown();
            inMemory.shutdown();
        }
    }

    @Test
    void a_start_made_after_a_start_whose_wrapped_start_shut_the_model_down_starts_the_wrapped_model_again() throws Exception {
        // Given a start whose wrapped start called the model's shutdown, which ran again once that start returned
        wrapped.beforeShutdown = () -> calls.add("shutdown");
        whereTheFirstWrappedStartRuns(model::shutdown);
        assertThat(catchThrowable(this::start)).as("what the start whose wrapped start shut the model down threw").isNull();
        assertThat(thrownInsideTheStart.get()).as("what the shutdown called from inside the wrapped start threw").isNull();
        assertThat(calls).as("the calls the wrapped model got once the first start returned").contains("start").last().isEqualTo("shutdown");

        // When the model is started again
        assertThat(catchThrowable(this::start)).as("what the later start threw").isNull();

        // Then the wrapped model got that start, as the shutdown is no longer under way
        assertThat(calls).as("the calls the wrapped model got once the later start returned, the last of which must be its start").last().isEqualTo("start");
        assertThat(wrapped.starts.get()).as("the starts the wrapped model got from the two starts").isEqualTo(2);
        assertThat(wrapped.isRunning()).as("whether the wrapped model runs once the later start returned").isTrue();
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"stop", "shutdown"})
    void a_call_from_inside_the_wrapped_start_that_throws_when_run_again_for_the_start_leaves_the_start_returning_and_is_logged_at_error(String call) {
        // Given a wrapped start that calls the model's stop or shutdown, and a wrapped model whose stop or shutdown throws once its start went on
        RuntimeException failure = new IllegalStateException(call + " of the wrapped model failed on purpose");
        Runnable throwOnceTheStartWentOn = () -> {
            if (wrappedStartWentOn.get()) {
                throw failure;
            }
        };
        if (call.equals("stop")) {
            wrapped.beforeStop = throwOnceTheStartWentOn;
            whereTheFirstWrappedStartRuns(model::stop);
        } else {
            wrapped.beforeShutdown = throwOnceTheStartWentOn;
            whereTheFirstWrappedStartRuns(model::shutdown);
        }

        // When the model is started
        Throwable thrownByTheStart = catchThrowable(this::start);

        // Then the start returns, and the failure of the call run again for it is logged at ERROR
        assertThat(acted).as("whether the wrapped start called " + call + "()").isTrue();
        assertThat(thrownInsideTheStart.get()).as("what the " + call + "() called from inside the wrapped start threw").isNull();
        assertThat(thrownByTheStart).as("what the start threw, whose own outcome stands though the " + call + "() run again for it threw").isNull();
        assertThat(logged.list.stream()
                .filter(event -> event.getLevel() == Level.ERROR)
                .filter(event -> event.getFormattedMessage().startsWith(call + "() of ") && event.getFormattedMessage().contains("made from inside a start(..) of it"))
                .filter(event -> event.getThrowableProxy() != null && failure.getMessage().equals(event.getThrowableProxy().getMessage())))
                .as("the ERROR logged for the " + call + "() run again for the start, with the failure").hasSize(1);
    }

    private void whereTheFirstWrappedStartRuns(Runnable onTheFirstStart) {
        wrapped.beforeStart = () -> {
            if (acted.compareAndSet(false, true)) {
                try {
                    onTheFirstStart.run();
                } catch (Throwable e) {
                    thrownInsideTheStart.set(e);
                }
            }
            calls.add("start");
            wrappedStartWentOn.set(true);
        };
    }

    private void start() throws Exception {
        executor.submit(() -> model.start(false)).get(10, TimeUnit.SECONDS);
    }
}
