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

package org.apache.aries.typedevent.perf.workload;

import org.osgi.service.typedevent.TypedEventHandler;

/**
 * A fast handler that counts its notifications. The count is only written by
 * the thread that runs the delivery tasks.
 */
public class CountingHandler implements TypedEventHandler<SmallEvent> {

    private final int id;
    private int notifications;

    public CountingHandler(final int id) {
        this.id = id;
    }

    @Override
    public void notify(final String topic, final SmallEvent event) {
        notifications++;
    }

    public int id() {
        return id;
    }

    public int notifications() {
        return notifications;
    }

    public void reset() {
        notifications = 0;
    }
}
