package org.occurrent.subscription.blocking.durable.catchup.lifecycle;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.occurrent.subscription.api.blocking.SubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModelConfig;
import org.occurrent.subscription.blocking.durable.catchup.StartAtTime;
import org.occurrent.subscription.blocking.durable.catchup.StreamCatchupSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.ControllableLiveModel.InjectedStartFailure;
import org.occurrent.subscription.blocking.durable.catchup.lifecycle.LifecycleCall.StartFailure;
import org.occurrent.subscription.inmemory.InMemoryCheckpointStorage;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;
import static org.occurrent.subscription.blocking.durable.catchup.CheckpointStorageConfig.useCheckpointStorage;
import static org.occurrent.subscription.blocking.durable.catchup.lifecycle.GatedHistory.cloudEvent;

/**
 * A model with checkpoint storage resumes the subscriptions its live model holds paused one at a time, since a resume of
 * each may replay from what is stored. It starts the live model without resuming them, so when that start throws after it
 * took effect, the catch-up model itself must resume them, as it does after a start that returns, and still throw.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
@Timeout(60)
class CatchupLifecycleStartThatThrowsAfterItTookEffectTest {

    private static final String A = "a";

    private final InMemoryCheckpointStorage storage = new InMemoryCheckpointStorage();
    private final ControllableLiveModel live = new ControllableLiveModel();
    private final GatedHistory history = new GatedHistory(cloudEvent("1"), cloudEvent("2"));
    private SubscriptionModel model;

    private SubscriptionModel modelOf(boolean composite) {
        DurableSubscriptionModel durable = new DurableSubscriptionModel(live, storage);
        CatchupSubscriptionModelConfig config = new CatchupSubscriptionModelConfig(100, useCheckpointStorage(storage));
        model = composite ? new CatchupSubscriptionModel(durable, history, config) : new StreamCatchupSubscriptionModel(durable, history, config);
        return model;
    }

    @AfterEach
    void shut_down() {
        model.shutdown();
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_that_throws_after_the_live_model_started_resumes_a_subscription_made_through_the_model_that_a_stop_left_paused_and_throws_what_the_live_model_threw(boolean composite) {
        // Given a subscription whose replay has handed over and whose position is stored, and a model that was stopped
        SubscriptionModel model = modelOf(composite);
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(A) && storage.exists(A));
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused after the stop").isTrue();

        // When the live model starts and then throws
        Throwable thrown = startTrueThatThrowsAfterTheLiveModelStarted(model);

        // Then start(true) still reports the live model's failure, and the model and the subscription run
        assertThat(thrown).isInstanceOf(InjectedStartFailure.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning()).as("whether the model runs").isTrue();
            assertThat(model.isRunning(A)).as("whether a runs").isTrue();
        });
    }

    @ParameterizedTest(name = "when the model is a composite: {0}")
    @ValueSource(booleans = {false, true})
    void a_start_true_that_throws_after_the_live_model_started_resumes_a_subscription_made_through_the_model_that_a_pause_left_paused_in_a_model_that_was_stopped(boolean composite) {
        // Given a subscription that was paused while the model ran, and a model that was stopped after it
        SubscriptionModel model = modelOf(composite);
        model.subscribe(A, StartAtTime.beginningOfTime(), event -> {
        });
        await().atMost(Duration.ofSeconds(10)).until(() -> model.isRunning(A) && storage.exists(A));
        model.pauseSubscription(A);
        model.stop();
        assertThat(model.isPaused(A)).as("whether a is held paused").isTrue();

        // When the live model starts and then throws
        Throwable thrown = startTrueThatThrowsAfterTheLiveModelStarted(model);

        // Then start(true) still reports the live model's failure, and the model and the subscription run
        assertThat(thrown).isInstanceOf(InjectedStartFailure.class);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(model.isRunning()).as("whether the model runs").isTrue();
            assertThat(model.isRunning(A)).as("whether a runs").isTrue();
        });
    }

    private Throwable startTrueThatThrowsAfterTheLiveModelStarted(SubscriptionModel model) {
        live.failStartOnThisThread.set(StartFailure.AFTER_EFFECT);
        try {
            return catchThrowable(() -> model.start(true));
        } finally {
            live.failStartOnThisThread.set(StartFailure.NONE);
        }
    }
}
