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

package org.occurrent.subscription.mongodb.internal;

/**
 * Internal, not part of the public API. Marks a blocking MongoDB checkpoint storage that settles a first-position race
 * by operation time. It compares an operation-time checkpoint with the one another node stored and keeps the earlier
 * of the two. {@code NativeMongoCheckpointStorage} and {@code SpringMongoCheckpointStorage} implement it, and the
 * blocking MongoDB Spring Boot starter stores an annotated subscription's live start as its first checkpoint only over
 * a storage that does.
 */
public interface OrdersFirstCheckpointsByOperationTime {
}
