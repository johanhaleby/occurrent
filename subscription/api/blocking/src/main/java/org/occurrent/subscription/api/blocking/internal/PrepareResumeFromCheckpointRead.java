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

package org.occurrent.subscription.api.blocking.internal;

import org.jspecify.annotations.Nullable;
import org.occurrent.subscription.Checkpoint;
import org.occurrent.subscription.api.blocking.CheckpointStorage;
import org.occurrent.subscription.api.blocking.PreparedResumeSubscriptions.PreparedResume;
import org.occurrent.subscription.api.blocking.SubscriptionModelCapability;

/**
 * Lets a catch-up model pass its checkpoint read to the durable model it wraps.
 */
public interface PrepareResumeFromCheckpointRead extends SubscriptionModelCapability {
    /**
     * Records the durable model's last checkpoint write and registration before the read.
     */
    ReadMark markRead(String subscriptionId);

    /**
     * Reuses the read when its storage, write and registration match. Otherwise the durable model reads again.
     */
    PreparedResume prepareResume(String subscriptionId, CheckpointRead read);

    interface ReadMark {
    }

    record CheckpointRead(ReadMark mark, CheckpointStorage storage, @Nullable Checkpoint checkpoint) {
    }
}
