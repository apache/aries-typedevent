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

/**
 * A small event, as a DTO so that the bus can flatten it for event filters
 */
public class SmallEvent {

    public long id;
    public double value;
    public String name;
    public boolean flag;
    public int count;

    /**
     * Create the event with an index
     *
     * @param index the index, also used to vary the field values
     * @return the event
     */
    public static SmallEvent of(final int index) {
        final SmallEvent event = new SmallEvent();
        event.id = index;
        event.value = 1.5 + index;
        event.name = "event-" + index;
        event.flag = (index & 1) == 0;
        event.count = index % 7;
        return event;
    }
}
