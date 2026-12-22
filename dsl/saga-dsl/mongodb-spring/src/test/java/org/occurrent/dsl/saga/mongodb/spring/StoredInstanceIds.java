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

package org.occurrent.dsl.saga.mongodb.spring;

import org.bson.Document;
import org.bson.types.ObjectId;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The instance id of a document the store wrote has a value no committed document can name, so a comparison of the other
 * fields takes it out first.
 */
final class StoredInstanceIds {

    private StoredInstanceIds() {
    }

    static Document withoutInstanceId(Document written) {
        assertThat(written.get("instanceId")).as("the instance id of the document the store wrote").isInstanceOf(ObjectId.class);
        Document rest = new Document(written);
        rest.remove("instanceId");
        return rest;
    }
}
