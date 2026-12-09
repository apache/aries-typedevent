/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.aries.typedevent.bus.impl;

import java.util.Map;

import org.osgi.service.typedevent.TypedEventHandler;
import org.osgi.service.typedevent.UnhandledEventHandler;
import org.osgi.service.typedevent.UntypedEventHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Notifies every handler of a bucket, for buckets where each event goes to all
 * of them. The publisher then creates one task per bucket, not one per handler.
 * Each handler is notified in isolation, as with one task per handler.
 */
abstract class BucketEventTask<T> extends EventTask {

    private static final Logger _log = LoggerFactory.getLogger(BucketEventTask.class);

    final String topic;
    final EventConverter eventData;
    private final HandlerBucket.Entry<T>[] entries;

    BucketEventTask(String topic, EventConverter eventData, HandlerBucket.Entry<T>[] entries) {
        this.topic = topic;
        this.eventData = eventData;
        this.entries = entries;
    }

    @Override
    protected void unsafeNotify() {
        for (HandlerBucket.Entry<T> entry : entries) {
            try {
                notify(entry);
            } catch (Exception | StackOverflowError e) {
                // One failing handler must not prevent the others in the bucket from being notified
                _log.error("The event delivery failed for handler {}.", entry.handler, e);
            }
        }
    }

    abstract void notify(HandlerBucket.Entry<T> entry) throws Exception;

    static final class Typed extends BucketEventTask<TypedEventHandler<?>> {

        Typed(String topic, EventConverter eventData, HandlerBucket.Entry<TypedEventHandler<?>>[] entries) {
            super(topic, eventData, entries);
        }

        @Override
        @SuppressWarnings("unchecked")
        void notify(HandlerBucket.Entry<TypedEventHandler<?>> entry) {
            ((TypedEventHandler<Object>) entry.handler).notify(topic, eventData.toTypedEvent(entry.typeData));
        }
    }

    static final class Untyped extends BucketEventTask<UntypedEventHandler> {

        Untyped(String topic, EventConverter eventData, HandlerBucket.Entry<UntypedEventHandler>[] entries) {
            super(topic, eventData, entries);
        }

        @Override
        void notify(HandlerBucket.Entry<UntypedEventHandler> entry) {
            Map<String, Object> untyped = eventData.tryUntypedEvent();
            if (untyped != null) {
                entry.handler.notifyUntyped(topic, untyped);
            }
        }
    }

    static final class Unhandled extends BucketEventTask<UnhandledEventHandler> {

        Unhandled(String topic, EventConverter eventData, HandlerBucket.Entry<UnhandledEventHandler>[] entries) {
            super(topic, eventData, entries);
        }

        @Override
        void notify(HandlerBucket.Entry<UnhandledEventHandler> entry) {
            Map<String, Object> untyped = eventData.tryUntypedEvent();
            if (untyped != null) {
                entry.handler.notifyUnhandled(topic, untyped);
            }
        }
    }
}
