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

package org.occurrent.dsl.projection.blocking;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.cloudevents.EventMetadata;
import org.occurrent.cloudevents.OccurrentCloudEventExtension;
import org.occurrent.dsl.projection.AppliedAppendStore;
import org.occurrent.dsl.projection.internal.AppliedAppendRecording;
import org.occurrent.eventstore.api.AppendId;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The appends a projection applied and could not write are kept in memory, which a store that stays down would
 * otherwise grow without limit. Lives in this module rather than next to the class because this module has a log
 * backend the test reads the warning from.
 */
@DisplayNameGeneration(ReplaceUnderscores.class)
class AppliedAppendRecordingNotWrittenCapTest {

    private static final String PROJECTION_ID = "orders";
    private static final int CAP = AppliedAppendStore.DEFAULT_IN_MEMORY_MAX_RECORDED_APPENDS_PER_PROJECTION;

    private final Logger recordingLog = (Logger) LoggerFactory.getLogger(AppliedAppendRecording.class);
    private final ListAppender<ILoggingEvent> logged = new ListAppender<>();
    private Level levelBefore;

    @BeforeEach
    void captureLog() {
        levelBefore = recordingLog.getLevel();
        recordingLog.setLevel(Level.DEBUG);
        logged.start();
        recordingLog.addAppender(logged);
    }

    @AfterEach
    void releaseLog() {
        recordingLog.detachAppender(logged);
        logged.stop();
        recordingLog.setLevel(levelBefore);
    }

    @Test
    void the_newest_ten_thousand_appends_are_kept_when_the_store_stays_down_the_oldest_is_dropped_and_dropping_warns_once() {
        DownableStore store = new DownableStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        List<AppendId> applied = new ArrayList<>();
        store.down = true;
        // One past the cap drops the first append and warns. The two after it drop more, which log at DEBUG
        for (int i = 0; i < CAP + 3; i++) {
            AppendId appendId = AppendId.mint();
            applied.add(appendId);
            recording.recordIfReady(metadataWithAppendId(appendId));
        }
        store.down = false;

        recording.pollForClear();

        List<AppendId> kept = applied.subList(applied.size() - CAP, applied.size());
        assertThat(store.written).as("what the poll wrote once the store was back, oldest first, without the three dropped").containsExactlyElementsOf(kept);
        assertThat(store.hasApplied(PROJECTION_ID, applied.get(0))).as("the oldest append, dropped to stay within the cap").isFalse();
        assertThat(logged.list).as("the warnings about dropping appends, one per episode however many were dropped")
                .filteredOn(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains("oldest are being dropped"))
                .hasSize(1);
    }

    @Test
    void ten_thousand_appends_applied_while_the_store_is_down_are_all_kept_and_nothing_warns() {
        DownableStore store = new DownableStore();
        AppliedAppendRecording recording = new AppliedAppendRecording(PROJECTION_ID, store);
        List<AppendId> applied = new ArrayList<>();
        store.down = true;
        for (int i = 0; i < CAP; i++) {
            AppendId appendId = AppendId.mint();
            applied.add(appendId);
            recording.recordIfReady(metadataWithAppendId(appendId));
        }
        store.down = false;

        recording.pollForClear();

        assertThat(store.written).as("what the poll wrote, every append that was applied").containsExactlyElementsOf(applied);
        assertThat(logged.list).as("warnings about dropping appends").filteredOn(event -> event.getLevel() == Level.WARN && event.getFormattedMessage().contains("oldest are being dropped")).isEmpty();
    }

    private static EventMetadata metadataWithAppendId(AppendId appendId) {
        return new EventMetadata(Map.of(OccurrentCloudEventExtension.APPEND_ID, appendId.toString()));
    }

    private static final class DownableStore implements AppliedAppendStore {
        private final AppliedAppendStore delegate = AppliedAppendStore.inMemory();
        private final List<AppendId> written = new ArrayList<>();
        private boolean down;

        @Override
        public void recordApplied(String projectionId, AppendId appendId) {
            if (down) {
                throw new IllegalStateException("the store is down");
            }
            delegate.recordApplied(projectionId, appendId);
            written.add(appendId);
        }

        @Override
        public boolean hasApplied(String projectionId, AppendId appendId) {
            return delegate.hasApplied(projectionId, appendId);
        }

        @Override
        public void clear(String projectionId) {
            delegate.clear(projectionId);
        }
    }
}
