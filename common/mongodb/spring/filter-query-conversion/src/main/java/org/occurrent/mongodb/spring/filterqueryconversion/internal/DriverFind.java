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

package org.occurrent.mongodb.spring.filterqueryconversion.internal;

import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.model.Collation;
import com.mongodb.client.model.CountOptions;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.springframework.data.mongodb.MongoExpression;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationExpression;
import org.springframework.data.mongodb.core.convert.QueryMapper;
import org.springframework.data.mongodb.core.query.Meta;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.util.BsonUtils;
import org.springframework.util.StringUtils;

import java.util.concurrent.TimeUnit;

/**
 * What a Spring Data template sends for a find of raw documents with a {@link Query}, for a caller that runs the find on a
 * driver collection of its own. The filter and sort are mapped the way the template maps them for {@code Document},
 * and the projection, cursor settings and read settings are the query's. A read preference on the query wins over
 * the template's, as it does in the template.
 *
 * @param filter          the mapped filter
 * @param projection      the mapped projection, empty for every field
 * @param sort            the mapped sort, empty for none
 * @param skip            the documents to skip, 0 for none
 * @param limit           the most documents to return, 0 for no limit
 * @param collation       the query's collation, {@code null} for the collection's
 * @param hint            the index to use as a key document, {@code null} for none
 * @param hintName        the index to use by name, {@code null} for none
 * @param comment         the query's comment, {@code null} for none
 * @param maxTimeMillis   the most time the server spends on the query, {@code null} for no limit
 * @param batchSize       the cursor batch size, {@code null} for the server's
 * @param allowDiskUse    whether the server may write temporary files, {@code null} for the server's default
 * @param noCursorTimeout whether the server keeps an idle cursor open
 * @param partial         whether a sharded cluster returns what the shards it reaches hold
 * @param readConcern     the query's read concern, {@code null} for the collection's
 * @param readPreference  the query's read preference, else the template's, {@code null} for the collection's
 */
public record DriverFind(Document filter, Document projection, Document sort, long skip, int limit, @Nullable Collation collation,
                         @Nullable Document hint, @Nullable String hintName, @Nullable String comment, @Nullable Long maxTimeMillis,
                         @Nullable Integer batchSize, @Nullable Boolean allowDiskUse, boolean noCursorTimeout, boolean partial,
                         @Nullable ReadConcern readConcern, @Nullable ReadPreference readPreference) {

    /**
     * The find a template would send for {@code query}.
     *
     * @param query                  the query
     * @param queryMapper            maps the filter, projection and sort, built on the template's converter
     * @param templateReadPreference the template's read preference, {@code null} when it has none
     */
    public static DriverFind of(Query query, QueryMapper queryMapper, @Nullable ReadPreference templateReadPreference) {
        Document hint = null;
        String hintName = null;
        String queryHint = query.getHint();
        if (StringUtils.hasText(queryHint)) {
            if (BsonUtils.isJsonDocument(queryHint)) {
                hint = Document.parse(queryHint);
            } else {
                hintName = queryHint;
            }
        }
        Meta meta = query.getMeta();
        boolean noCursorTimeout = false;
        boolean partial = false;
        for (Meta.CursorOption option : meta.getFlags()) {
            switch (option) {
                case NO_TIMEOUT -> noCursorTimeout = true;
                case PARTIAL -> partial = true;
                case SECONDARY_READS -> {
                }
                default -> throw new IllegalArgumentException(option + " is not a supported cursor option");
            }
        }
        return new DriverFind(
                queryMapper.getMappedObject(query.getQueryObject(), (org.springframework.data.mongodb.core.mapping.MongoPersistentEntity<?>) null),
                projection(query.getFieldsObject()),
                queryMapper.getMappedSort(query.getSortObject(), null),
                query.getSkip(),
                query.getLimit(),
                query.getCollation().map(org.springframework.data.mongodb.core.query.Collation::toMongoCollation).orElse(null),
                hint,
                hintName,
                meta.getComment(),
                meta.getMaxTimeMsec(),
                meta.getCursorBatchSize(),
                meta.getAllowDiskUse(),
                noCursorTimeout,
                partial,
                query.hasReadConcern() ? query.getReadConcern() : null,
                query.hasReadPreference() ? query.getReadPreference() : templateReadPreference);
    }

    /**
     * The options a template's {@code count} sends for the query, which are the collation, limit, skip, the maximum time, the comment and the
     * index hint, each only when the query sets it. The cursor settings of a find have no meaning for a count.
     */
    public CountOptions countOptions() {
        CountOptions options = new CountOptions().collation(collation);
        if (limit > 0) {
            options.limit(limit);
        }
        if (skip > 0) {
            options.skip((int) skip);
        }
        if (maxTimeMillis != null && maxTimeMillis > 0) {
            options.maxTime(maxTimeMillis, TimeUnit.MILLISECONDS);
        }
        if (comment != null) {
            options.comment(comment);
        }
        if (hint != null) {
            options.hint(hint);
        } else if (hintName != null) {
            options.hintString(hintName);
        }
        return options;
    }

    // Each computed field written as its aggregation expression, as the template sends the projection of a find for Document
    private static Document projection(Document fields) {
        Document projection = new Document();
        fields.forEach((field, value) -> projection.put(field, value instanceof MongoExpression expression
                ? AggregationExpression.from(expression).toDocument(Aggregation.DEFAULT_CONTEXT)
                : value));
        return projection;
    }
}
