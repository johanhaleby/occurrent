/*
 *
 *  Copyright 2026 Johan Haleby
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package org.occurrent.springboot.blocking;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.occurrent.annotation.ResumeBehavior;
import org.occurrent.annotation.StartPosition;
import org.occurrent.springboot.blocking.StartPositionSupport.StartPositionToUse;
import org.occurrent.springboot.common.SubscriptionResumePoints;
import org.occurrent.subscription.StartAt;
import org.occurrent.subscription.StartAt.SubscriptionModelContext;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.blocking.competingconsumers.CompetingConsumerSubscriptionModel;
import org.occurrent.subscription.blocking.durable.DurableSubscriptionModel;
import org.occurrent.subscription.blocking.durable.catchup.CatchupSubscriptionModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * A standby node registers its handler once and starts the subscription when it gets the lease, which can be after
 * another node stored a checkpoint. Every start that follows {@code ResumeBehavior.DEFAULT} then has to be the model
 * default, which continues from that checkpoint.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class StartPositionSupportCheckpointStoredAfterRegistrationTest {

    private static final String ID = "registered-early";

    private final AtomicBoolean checkpointStored = new AtomicBoolean();

    private enum FirstStart {
        STREAM_BEGINNING_OF_TIME(support -> support.generateStartAt(ID, new StartPositionToUse.StartAtStartPosition(org.occurrent.annotation.StreamSubscription.StartPosition.BEGINNING_OF_TIME), ResumeBehavior.DEFAULT)),
        STREAM_ISO8601(support -> support.generateStartAt(ID, new StartPositionToUse.StartAtISO8601("2024-01-01T00:00:00Z"), ResumeBehavior.DEFAULT)),
        STREAM_TIME_EPOCH(support -> support.generateStartAt(ID, new StartPositionToUse.StartAtTimeEpoch(1), ResumeBehavior.DEFAULT)),
        AGNOSTIC_BEGINNING(support -> support.generateAgnosticStartAt(ID, StartPosition.BEGINNING, -1, ResumeBehavior.DEFAULT)),
        AGNOSTIC_GLOBAL_POSITION(support -> support.generateAgnosticStartAt(ID, StartPosition.DEFAULT, 3, ResumeBehavior.DEFAULT)),
        DCB_BEGINNING(support -> support.generateDcbStartAt(ID, StartPosition.BEGINNING, -1, ResumeBehavior.DEFAULT).toStartAt()),
        DCB_POSITION(support -> support.generateDcbStartAt(ID, StartPosition.DEFAULT, 3, ResumeBehavior.DEFAULT).toStartAt()),
        STREAM_NOW(support -> support.generateStartAt(ID, new StartPositionToUse.StartAtStartPosition(org.occurrent.annotation.StreamSubscription.StartPosition.NOW), ResumeBehavior.DEFAULT)),
        AGNOSTIC_NOW(support -> support.generateAgnosticStartAt(ID, StartPosition.NOW, -1, ResumeBehavior.DEFAULT)),
        DCB_NOW(support -> support.generateDcbStartAt(ID, StartPosition.NOW, -1, ResumeBehavior.DEFAULT).toStartAt());

        private final Function<StartPositionSupport, StartAt> generate;

        FirstStart(Function<StartPositionSupport, StartAt> generate) {
            this.generate = generate;
        }
    }

    @ParameterizedTest
    @EnumSource(FirstStart.class)
    void a_start_becomes_the_model_default_once_a_checkpoint_is_stored(FirstStart firstStart) {
        // Given
        StartAt startAt = firstStart.generate.apply(support());
        List<@Nullable StartAt> beforeTheCheckpoint = resolveForEveryModel(startAt);

        // When
        checkpointStored.set(true);
        List<@Nullable StartAt> afterTheCheckpoint = resolveForEveryModel(startAt);

        // Then
        assertThat(beforeTheCheckpoint).allSatisfy(resolved -> assertThat(resolved).isInstanceOf(firstStart.name().endsWith("NOW") ? StartAt.Now.class : StartAt.StartAtCheckpoint.class));
        assertThat(afterTheCheckpoint).allSatisfy(resolved -> assertThat(resolved).isInstanceOf(StartAt.Default.class));
    }

    private static List<@Nullable StartAt> resolveForEveryModel(StartAt startAt) {
        return Stream.of(CompetingConsumerSubscriptionModel.class, CatchupSubscriptionModel.class, DurableSubscriptionModel.class, Object.class)
                .<@Nullable StartAt>map(type -> startAt.get(new SubscriptionModelContext(type))).toList();
    }

    @SuppressWarnings("unchecked")
    private StartPositionSupport support() {
        ApplicationContext applicationContext = ContextWithoutBoundaryStore.mocked();
        when(applicationContext.getBeanProvider(SubscriptionResumePoints.class)).thenReturn(mock(ObjectProvider.class));
        CheckpointStorage checkpointStorage = mock(CheckpointStorage.class);
        when(checkpointStorage.exists(ID)).thenAnswer(invocation -> checkpointStored.get());
        when(applicationContext.getBean(CheckpointStorage.class)).thenReturn(checkpointStorage);
        ObjectProvider<CheckpointStorage> checkpointStorages = mock(ObjectProvider.class);
        when(checkpointStorages.getIfUnique()).thenReturn(checkpointStorage);
        when(applicationContext.getBeanProvider(CheckpointStorage.class)).thenReturn(checkpointStorages);
        return new StartPositionSupport(applicationContext);
    }
}
