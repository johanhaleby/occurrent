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

import java.util.List;

/**
 * One pass over a list that moves each kept element up over the dropped ones before it and cuts the gap out once, so
 * no element moves more than once however many are dropped.
 */
final class InOrderCompaction<T> {
    private final List<T> list;
    private int kept;
    private int next;

    InOrderCompaction(List<T> list, int from) {
        this.list = list;
        this.kept = from;
        this.next = from;
    }

    // The element at the cursor
    T peek() {
        return list.get(next);
    }

    int next() {
        return next;
    }

    // How many elements are kept from the start of the list, the ones before the cursor's start included
    int kept() {
        return kept;
    }

    void keep() {
        list.set(kept++, peek());
        next++;
    }

    void drop() {
        next++;
    }

    // Cuts out the dropped elements. The elements from the cursor on stay in place behind the kept ones
    void cut() {
        if (kept < next) {
            list.subList(kept, next).clear();
        }
    }
}
