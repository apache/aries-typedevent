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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mock.Strictness.LENIENT;
import static org.osgi.framework.Constants.SERVICE_ID;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_FILTER;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_HISTORY;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_TOPICS;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_TYPE;
import static org.osgi.util.converter.Converters.standardConverter;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatcher;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.osgi.framework.Bundle;
import org.osgi.framework.Constants;
import org.osgi.service.typedevent.TypedEventHandler;
import org.osgi.service.typedevent.TypedEventPublisher;
import org.osgi.service.typedevent.UnhandledEventHandler;
import org.osgi.service.typedevent.UntypedEventHandler;

@ExtendWith(MockitoExtension.class)
public class TypedEventBusImplTest {

    private static final String SPECIAL_TEST_EVENT_TOPIC = SpecialTestEvent.class.getName().replace(".", "/");

    private static final String TEST_EVENT_TOPIC = TestEvent.class.getName().replace(".", "/");
    private static final String TEST_EVENT_ML_WILDCARD_TOPIC = "org/apache/aries/typedevent/*";
    private static final String BASE_ML_WILDCARD_TOPIC = "*";
    
    private static final String TEST_EVENT_SL_WILDCARD_TOPIC = "org/apache/+/typedevent/bus/impl/TypedEventBusImplTest$TestEvent";
    private static final String BASE_SL_WILDCARD_TOPIC = "+";

    public static class TestEvent {
        public String message;
    }

    public static class TestEvent2 {
        public int count;
    }
    
    public static class SpecialTestEvent extends TestEvent {
        
    }

    @Mock(strictness = LENIENT)
    Bundle registeringBundle;

    @Mock(strictness = LENIENT)
    TypedEventHandler<Object> handlerA, handlerB;

    @Mock(strictness = LENIENT)
    UntypedEventHandler untypedHandlerA, untypedHandlerB;

    @Mock(strictness = LENIENT)
    UnhandledEventHandler unhandledHandler;

    Semaphore semA = new Semaphore(0), semB = new Semaphore(0), untypedSemA = new Semaphore(0),
            untypedSemB = new Semaphore(0), unhandledSem = new Semaphore(0);

    TypedEventBusImpl impl;
    TypedEventMonitorImpl monitorImpl;

    @BeforeEach
    public void start() throws ClassNotFoundException {

        Mockito.doAnswer(i -> TestEvent.class.getClassLoader().loadClass(i.getArgument(0, String.class)))
        	.when(registeringBundle).loadClass(Mockito.anyString());
        
        Mockito.doAnswer(i -> {
            semA.release();
            return null;
        }).when(handlerA).notify(Mockito.anyString(), Mockito.any());

        Mockito.doAnswer(i -> {
            semB.release();
            return null;
        }).when(handlerB).notify(Mockito.anyString(), Mockito.any());

        Mockito.doAnswer(i -> {
            untypedSemA.release();
            return null;
        }).when(untypedHandlerA).notifyUntyped(Mockito.anyString(), Mockito.any());

        Mockito.doAnswer(i -> {
            untypedSemB.release();
            return null;
        }).when(untypedHandlerB).notifyUntyped(Mockito.anyString(), Mockito.any());

        Mockito.doAnswer(i -> {
            unhandledSem.release();
            return null;
        }).when(unhandledHandler).notifyUnhandled(Mockito.anyString(), Mockito.any());

        Map<String, Object> config = Collections.emptyMap();
        
        monitorImpl = new TypedEventMonitorImpl(config);

        impl = new TypedEventBusImpl(monitorImpl, config);
        impl.start();
    }
    
    @AfterEach
    public void stop() throws Exception {
        impl.stop();
        monitorImpl.destroy();
    }
    
    /**
     * Tests that null topics and filters are disallowed
     * 
     * @throws InterruptedException
     */
    @Test
    public void testNullTopicsAndFilters() throws InterruptedException {
    	assertThrows(NullPointerException.class, () -> impl.createPublisher((String) null));
    	assertThrows(NullPointerException.class, () -> impl.createPublisher(null, TestEvent.class));
    	assertThrows(NullPointerException.class, () -> impl.deliver(null, new TestEvent()));
    	assertThrows(NullPointerException.class, () -> impl.deliverUntyped(null, new HashMap<>()));
    }

    /**
     * Tests that illegal topics and filters are disallowed
     * 
     * @throws InterruptedException
     */
    @Test
    public void testIllegalTopicsAndFilters() throws InterruptedException {
    	assertThrows(IllegalArgumentException.class, () -> impl.createPublisher("//"));
    	assertThrows(IllegalArgumentException.class, () -> impl.createPublisher("//", TestEvent.class));
    	assertThrows(IllegalArgumentException.class, () -> impl.deliver("//", new TestEvent()));
    	assertThrows(IllegalArgumentException.class, () -> impl.deliverUntyped("//", null));
    	assertThrows(IllegalArgumentException.class, () -> impl.createPublisher("+"));
    	assertThrows(IllegalArgumentException.class, () -> impl.createPublisher("+", TestEvent.class));
    	assertThrows(IllegalArgumentException.class, () -> impl.deliver("+", new TestEvent()));
    	assertThrows(IllegalArgumentException.class, () -> impl.deliverUntyped("+", null));
    }
    
    /**
     * Tests that events are delivered to Smart Behaviours based on type
     * 
     * @throws InterruptedException
     */
    @Test
    public void testEventSending() throws InterruptedException {

        TestEvent event = new TestEvent();
        event.message = "boo";

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace(".", "/"));
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent2.class.getName());
        serviceProperties.put(SERVICE_ID, 43L);

        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(SERVICE_ID, 44L);

        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace(".", "/"));
        serviceProperties.put(SERVICE_ID, 45L);

        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        impl.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("boo")));

        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("boo")));

        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

    }

    /**
     * Tests that events are delivered with Wildcarding
     * 
     * @throws InterruptedException
     */
    @Test
    public void testMultiLevelWildcardEventReceiving() throws InterruptedException {
    	
    	TestEvent event = new TestEvent();
    	event.message = "boo";
    	
    	Map<String, Object> serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_ML_WILDCARD_TOPIC);
    	serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
    	serviceProperties.put(SERVICE_ID, 42L);
    	
    	impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, BASE_ML_WILDCARD_TOPIC);
    	serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
    	serviceProperties.put(SERVICE_ID, 43L);
    	
    	impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_ML_WILDCARD_TOPIC);
    	serviceProperties.put(SERVICE_ID, 44L);
    	
    	impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, BASE_ML_WILDCARD_TOPIC);
    	serviceProperties.put(SERVICE_ID, 45L);
    	
    	impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);
    	
    	impl.deliver(event);
    	
    	assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isTestEventWithMessage("boo")));
    	
    	assertTrue(semB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isTestEventWithMessage("boo")));
    	
    	assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));
    	
    	assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));

    	impl.deliver("some/other/topic", event);
    	
    	assertFalse(semA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	assertTrue(semB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isTestEventWithMessage("boo")));
    	
    	assertFalse(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));
    }

    /**
     * Tests that events are delivered with Single Level wildcards
     * 
     * @throws InterruptedException
     */
    @Test
    public void testSingleLevelWildcardEventReceiving() throws InterruptedException {
    	
    	TestEvent event = new TestEvent();
    	event.message = "boo";
    	
    	Map<String, Object> serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_SL_WILDCARD_TOPIC);
    	serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
    	serviceProperties.put(SERVICE_ID, 42L);
    	
    	impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, BASE_SL_WILDCARD_TOPIC);
    	serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
    	serviceProperties.put(SERVICE_ID, 43L);
    	
    	impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_SL_WILDCARD_TOPIC);
    	serviceProperties.put(SERVICE_ID, 44L);
    	
    	impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);
    	
    	serviceProperties = new HashMap<>();
    	
    	serviceProperties.put(TYPED_EVENT_TOPICS, BASE_SL_WILDCARD_TOPIC);
    	serviceProperties.put(SERVICE_ID, 45L);
    	
    	impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);
    	
    	impl.deliver(event);
    	
    	assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isTestEventWithMessage("boo")));
    	
    	assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));
    	
    	assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	String topic = "org/apache/taurus/typedevent/bus/impl/TypedEventBusImplTest$TestEvent";
		impl.deliver(topic, event);
    	
    	assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerA).notify(Mockito.eq(topic),
    			Mockito.argThat(isTestEventWithMessage("boo")));

    	assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

    	Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(topic),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));
    	
    	assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

    	topic = "org";
    	impl.deliver(topic, event);
    	
    	assertFalse(semA.tryAcquire(1, TimeUnit.SECONDS));

    	assertTrue(semB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(handlerB).notify(Mockito.eq(topic),
    			Mockito.argThat(isTestEventWithMessage("boo")));
    	
    	assertFalse(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

    	assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
    	
    	Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(topic),
    			Mockito.argThat(isUntypedTestEventWithMessage("boo")));
    	
    }
    
    public static class TestEventHandler implements TypedEventHandler<TestEvent> {

        @Override
        public void notify(String topic, TestEvent event) {
            // No op
        }
    }

    public static interface TestEventHandlerIface extends TypedEventHandler<TestEvent> {
        
    }
    
    /**
     * Tests that reified typedEventHandlers are properly processed
     * 
     * @throws InterruptedException
     */
    @Test
    public void testGenericTypeInference() throws InterruptedException {
        
        TypedEventHandler<TestEvent> handler = Mockito.spy(TestEventHandler.class);
        TypedEventHandler<TestEvent> handler2 = Mockito.spy(TestEventHandler.class);
        TypedEventHandler<TestEvent> handler3 = Mockito.mock(TestEventHandlerIface.class);
        
        TestEvent event = new TestEvent();
        event.message = "boo";
        
        Map<String, Object> serviceProperties = new HashMap<>();
        serviceProperties.put(SERVICE_ID, 42L);
        
        impl.addTypedEventHandler(registeringBundle, handler, serviceProperties);
        
        serviceProperties = new HashMap<>();
        
        serviceProperties.put(TYPED_EVENT_TYPE, SpecialTestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 43L);
        
        impl.addTypedEventHandler(registeringBundle, handler2, serviceProperties);

        serviceProperties = new HashMap<>();
        
        serviceProperties.put(SERVICE_ID, 44L);
        
        impl.addTypedEventHandler(registeringBundle, handler3, serviceProperties);
        
        impl.deliver(event);
        
        Mockito.verify(handler, Mockito.timeout(1000)).notify(eq(TEST_EVENT_TOPIC), argThat(isTestEventWithMessage("boo")));
        Mockito.verify(handler3, Mockito.timeout(1000)).notify(eq(TEST_EVENT_TOPIC), argThat(isTestEventWithMessage("boo")));
        
        Mockito.verify(handler2, Mockito.after(1000).never()).notify(Mockito.anyString(), Mockito.any());

        
        event = new SpecialTestEvent();
        event.message = "far";
        impl.deliver(event);
        
        Mockito.verify(handler, Mockito.after(1000).never()).notify(eq(SPECIAL_TEST_EVENT_TOPIC), Mockito.any());
        Mockito.verify(handler3, Mockito.after(1000).never()).notify(eq(SPECIAL_TEST_EVENT_TOPIC), Mockito.any());
        
        Mockito.verify(handler2, Mockito.timeout(1000)).notify(eq(SPECIAL_TEST_EVENT_TOPIC), 
                argThat(isSpecialTestEventWithMessage("far")));
        
        
        
    }

    /**
     * Tests that events are delivered to Event Handlers based on type
     * 
     * @throws InterruptedException
     */
    @Test
    public void testUntypedEventSending() throws InterruptedException {

        TestEvent event = new TestEvent();
        event.message = "boo";

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent.class.getName().replace('.', '/'));
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace('.', '/'));
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent2.class.getName());
        serviceProperties.put(SERVICE_ID, 43L);

        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent.class.getName().replace('.', '/'));
        serviceProperties.put(SERVICE_ID, 44L);

        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace('.', '/'));
        serviceProperties.put(SERVICE_ID, 45L);

        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        impl.deliver(event.getClass().getName().replace('.', '/'), standardConverter().convert(event).to(Map.class));

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("boo")));

        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("boo")));

        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

    }

    /**
     * Tests that filtering is applied to message sending/receiving
     * 
     * @throws InterruptedException
     */
    @Test
    public void testEventFiltering() throws InterruptedException {

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=foo)");
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=bar)");
        serviceProperties.put(SERVICE_ID, 43L);

        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=foo)");
        serviceProperties.put(SERVICE_ID, 44L);

        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=bar)");
        serviceProperties.put(SERVICE_ID, 45L);

        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        TestEvent event = new TestEvent();
        event.message = "foo";

        impl.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("foo")));

        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("foo")));

        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

        event = new TestEvent();
        event.message = "bar";

        impl.deliver(event);

        assertTrue(semB.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("bar")));

        assertFalse(semA.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("bar")));

        assertFalse(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
    }

    /**
     * Tests that filtering is applied to message sending/receiving
     * 
     * @throws InterruptedException
     */
    @Test
    public void testEventFilteringWithEmptyStringFilter() throws InterruptedException {

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "");
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        TestEvent event = new TestEvent();
        event.message = "foo";

        impl.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
    }

    /**
     * Tests that the consumer of last resort gets called appropriately
     * 
     * @throws InterruptedException
     */
    @Test
    public void testUnhandledEventHandlers() throws InterruptedException {

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=foo)");
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(Constants.SERVICE_ID, 45L);

        impl.addUnhandledEventHandler(unhandledHandler, serviceProperties);

        TestEvent event = new TestEvent();
        event.message = "foo";

        impl.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("foo")));

        assertFalse(unhandledSem.tryAcquire(1, TimeUnit.SECONDS));

        event = new TestEvent();
        event.message = "bar";

        impl.deliver(event);

        assertTrue(unhandledSem.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(unhandledHandler).notifyUnhandled(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("bar")));

        assertFalse(semA.tryAcquire(1, TimeUnit.SECONDS));

    }
    
    /**
     * Tests that events are delivered correctly using a publisher
     * 
     * @throws InterruptedException
     */
    @Test
    public void testEventPublisher() throws InterruptedException {

        TestEvent event = new TestEvent();
        event.message = "boo";

        Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace(".", "/"));
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent2.class.getName());
        serviceProperties.put(SERVICE_ID, 43L);

        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(SERVICE_ID, 44L);

        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TestEvent2.class.getName().replace(".", "/"));
        serviceProperties.put(SERVICE_ID, 45L);

        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        TypedEventPublisher<TestEvent> publisher = impl.createPublisher(TestEvent.class);
        
        assertThrows(NullPointerException.class, () -> publisher.deliver(null));
        assertThrows(NullPointerException.class, () -> publisher.deliverUntyped(null));
        
        publisher.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("boo")));

        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("boo")));

        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
        
        
        Map<String, Object> eventMap = Map.of("message", "far");
        publisher.deliverUntyped(eventMap);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("far")));

        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("far")));

        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));        
        
        assertTrue(publisher.isOpen());
        publisher.close();
        assertFalse(publisher.isOpen());
        
        assertThrows(IllegalStateException.class, () -> publisher.deliver(event));
        assertThrows(IllegalStateException.class, () -> publisher.deliverUntyped(eventMap));
    }

    /**
     * Tests that filtering is applied when delivering historical events
     * 
     * @throws InterruptedException
     */
    @Test
    public void testEventHistoryFiltering() throws InterruptedException {

    	TestEvent event = new TestEvent();
    	event.message = "foo";
    	
    	impl.deliver(event);
    	
    	event = new TestEvent();
        event.message = "bar";

        impl.deliver(event);
        
        event = new TestEvent();
        event.message = "foobar";

        impl.deliver(event);

        event = new TestEvent();
        event.message = "barfoo";
        
        impl.deliver(event);
    	
    	Map<String, Object> serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=foo*)");
        serviceProperties.put(TYPED_EVENT_HISTORY, 4);
        serviceProperties.put(SERVICE_ID, 42L);

        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);
        
        assertTrue(semA.tryAcquire(2, 1, TimeUnit.SECONDS));
        assertFalse(semA.tryAcquire(1, TimeUnit.SECONDS));
        
        InOrder order = Mockito.inOrder(handlerA);
        order.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isTestEventWithMessage("foo")));
        order.verify(handlerA).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isTestEventWithMessage("foobar")));

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(TYPED_EVENT_FILTER, "(|(message=bar*)(message=foo*))");
        serviceProperties.put(TYPED_EVENT_HISTORY, 3);
        serviceProperties.put(SERVICE_ID, 43L);

        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        assertTrue(semB.tryAcquire(3, 1, TimeUnit.SECONDS));
        assertFalse(semB.tryAcquire(1, TimeUnit.SECONDS));
        
        order = Mockito.inOrder(handlerB);
        order.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isTestEventWithMessage("bar")));
        order.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isTestEventWithMessage("foobar")));
        order.verify(handlerB).notify(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isTestEventWithMessage("barfoo")));
        
        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_FILTER, "(|(message=foo)(message=bar))");
        serviceProperties.put(TYPED_EVENT_HISTORY, 4);
        serviceProperties.put(SERVICE_ID, 44L);

        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        assertTrue(untypedSemA.tryAcquire(2, 1, TimeUnit.SECONDS));
        assertFalse(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
        
        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isUntypedTestEventWithMessage("foo")));
        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
        		Mockito.argThat(isUntypedTestEventWithMessage("bar")));

        serviceProperties = new HashMap<>();

        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=*)");
        serviceProperties.put(TYPED_EVENT_HISTORY, 1);
        serviceProperties.put(SERVICE_ID, 45L);

        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
        assertFalse(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));

        Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(TestEvent.class.getName().replace('.', '/')),
                Mockito.argThat(isUntypedTestEventWithMessage("barfoo")));
    }

    ArgumentMatcher<TestEvent> isTestEventWithMessage(String message) {
        return new ArgumentMatcher<TestEvent>() {

            @Override
            public boolean matches(TestEvent argument) {
                return argument instanceof TestEvent && message.equals(((TestEvent) argument).message);
            }
        };
    }
    
    ArgumentMatcher<SpecialTestEvent> isSpecialTestEventWithMessage(String message) {
        return new ArgumentMatcher<SpecialTestEvent>() {
            
            @Override
            public boolean matches(SpecialTestEvent argument) {
                return argument instanceof SpecialTestEvent && message.equals(((SpecialTestEvent) argument).message);
            }
        };
    }

    ArgumentMatcher<Map<String, Object>> isUntypedTestEventWithMessage(String message) {
        return new ArgumentMatcher<Map<String, Object>>() {

            @Override
            public boolean matches(Map<String, Object> argument) {
                return argument != null && message.equals(argument.get("message"));
            }
        };
    }

    public static class CyclicTestEvent {
        public String message;
        public CyclicTestEvent other;
    }

    public static class CyclicTestEventCopy {
        public String message;
        public CyclicTestEventCopy other;
    }

    /**
     * An event that is not a tree must not affect the delivery of later events
     */
    @Test
    public void testCyclicEventDoesNotAffectLaterEvents() throws InterruptedException {

        String cyclicTopic = CyclicTestEvent.class.getName().replace(".", "/");

        CyclicTestEvent cyclic = new CyclicTestEvent();
        cyclic.message = "boo";
        cyclic.other = cyclic;

        // A typed handler of the same type, which needs no conversion
        Map<String, Object> serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, cyclicTopic);
        serviceProperties.put(TYPED_EVENT_TYPE, CyclicTestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 42L);
        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        // A typed handler of another type, which cannot be given a cyclic event
        serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, cyclicTopic);
        serviceProperties.put(TYPED_EVENT_TYPE, CyclicTestEventCopy.class.getName());
        serviceProperties.put(SERVICE_ID, 43L);
        impl.addTypedEventHandler(registeringBundle, handlerB, serviceProperties);

        // An untyped handler with a filter, which is evaluated by the sending thread
        serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, cyclicTopic);
        serviceProperties.put(TYPED_EVENT_FILTER, "(message=boo)");
        serviceProperties.put(SERVICE_ID, 44L);
        impl.addUntypedEventHandler(untypedHandlerA, serviceProperties);

        // A handler for the later event
        serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(SERVICE_ID, 45L);
        impl.addUntypedEventHandler(untypedHandlerB, serviceProperties);

        impl.deliver(cyclic);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
        Mockito.verify(handlerA).notify(Mockito.eq(cyclicTopic), Mockito.same(cyclic));

        assertTrue(untypedSemA.tryAcquire(1, TimeUnit.SECONDS));
        Mockito.verify(untypedHandlerA).notifyUntyped(Mockito.eq(cyclicTopic),
                Mockito.argThat(m -> m != null && m.get("other") == m));

        assertFalse(semB.tryAcquire(500, TimeUnit.MILLISECONDS));

        TestEvent event = new TestEvent();
        event.message = "after";
        impl.deliver(event);

        assertTrue(untypedSemB.tryAcquire(1, TimeUnit.SECONDS));
        Mockito.verify(untypedHandlerB).notifyUntyped(Mockito.eq(TEST_EVENT_TOPIC),
                Mockito.argThat(isUntypedTestEventWithMessage("after")));
    }

    /**
     * A handler that overflows the stack must not stop delivery of later events
     */
    @Test
    public void testStackOverflowInHandlerDoesNotStopDelivery() throws InterruptedException {

        Mockito.doThrow(new StackOverflowError()).doAnswer(i -> {
            semA.release();
            return null;
        }).when(handlerA).notify(Mockito.anyString(), Mockito.any());

        Map<String, Object> serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, 42L);
        impl.addTypedEventHandler(registeringBundle, handlerA, serviceProperties);

        TestEvent event = new TestEvent();
        event.message = "first";
        impl.deliver(event);

        // The first delivery fails
        assertFalse(semA.tryAcquire(500, TimeUnit.MILLISECONDS));

        event = new TestEvent();
        event.message = "second";
        impl.deliver(event);

        assertTrue(semA.tryAcquire(1, TimeUnit.SECONDS));
        Mockito.verify(handlerA).notify(Mockito.eq(TEST_EVENT_TOPIC),
                Mockito.argThat(isTestEventWithMessage("second")));
    }

    /**
     * Events published by one thread must reach every handler in the order they
     * were published, however many threads are publishing
     */
    @Test
    public void testEventsFromOneThreadAreDeliveredInOrderToEveryHandler() throws Exception {

        int publishers = 4;
        int eventsEach = 500;
        int handlers = 3;

        CountDownLatch delivered = new CountDownLatch(publishers * eventsEach * handlers);
        // For each handler the last event number seen from each publisher
        List<Map<String, Integer>> lastSeen = new ArrayList<>();
        AtomicInteger outOfOrder = new AtomicInteger();

        for (int h = 0; h < handlers; h++) {
            Map<String, Integer> last = new HashMap<>();
            lastSeen.add(last);

            Map<String, Object> serviceProperties = new HashMap<>();
            serviceProperties.put(TYPED_EVENT_TOPICS, TEST_EVENT_TOPIC);
            serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
            serviceProperties.put(SERVICE_ID, 100L + h);

            // All handlers are called by the delivery thread, so the map needs no locking
            impl.addTypedEventHandler(registeringBundle, (TypedEventHandler<Object>) (topic, event) -> {
                String[] parts = ((TestEvent) event).message.split(":");
                int number = Integer.parseInt(parts[1]);
                Integer previous = last.put(parts[0], number);
                if (previous != null && previous >= number) {
                    outOfOrder.incrementAndGet();
                }
                delivered.countDown();
            }, serviceProperties);
        }

        ExecutorService executor = Executors.newFixedThreadPool(publishers);
        try {
            for (int p = 0; p < publishers; p++) {
                String name = "publisher" + p;
                executor.submit(() -> {
                    for (int i = 0; i < eventsEach; i++) {
                        TestEvent event = new TestEvent();
                        event.message = name + ":" + i;
                        impl.deliver(event);
                    }
                });
            }

            assertTrue(delivered.await(30, TimeUnit.SECONDS));
        } finally {
            executor.shutdownNow();
        }

        assertEquals(0, outOfOrder.get());
        for (Map<String, Integer> last : lastSeen) {
            assertEquals(publishers, last.size());
            last.values().forEach(n -> assertEquals(eventsEach - 1, n));
        }
    }

    private static final String SENTINEL_TOPIC = "sentinel";

    private Map<String, Object> topicProperties(long serviceId, String... topics) {
        Map<String, Object> serviceProperties = new HashMap<>();
        serviceProperties.put(TYPED_EVENT_TOPICS, topics);
        serviceProperties.put(TYPED_EVENT_TYPE, TestEvent.class.getName());
        serviceProperties.put(SERVICE_ID, serviceId);
        return serviceProperties;
    }

    /**
     * Events from one thread are delivered in order, so once the sentinel has been seen
     * by handlerB every earlier event has been delivered to every other handler.
     */
    private void awaitDelivery() throws InterruptedException {
        TestEvent event = new TestEvent();
        event.message = "sentinel";
        impl.deliver(SENTINEL_TOPIC, event);
        assertTrue(semB.tryAcquire(5, TimeUnit.SECONDS));
    }

    private void send(String topic) {
        TestEvent event = new TestEvent();
        event.message = "boo";
        impl.deliver(topic, event);
    }

    private void addSentinelHandler() {
        impl.addTypedEventHandler(registeringBundle, handlerB, topicProperties(1000L, SENTINEL_TOPIC));
    }

    private void verifyTypedDeliveries(TypedEventHandler<Object> handler, String topic, int times) {
        Mockito.verify(handler, Mockito.times(times)).notify(Mockito.eq(topic), Mockito.any());
    }

    /**
     * Two single level wildcards with the same literal prefix must both be honoured
     */
    @Test
    public void testSharedPrefixSingleLevelWildcardsOnOneTypedHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA,
                topicProperties(42L, "LIFECYCLE/model/+", "LIFECYCLE/model/+/service", "LIFECYCLE/model/+/service/resource"));

        send("LIFECYCLE/model/before");
        send("LIFECYCLE/model/before/service");
        send("LIFECYCLE/model/before/service/resource");
        send("LIFECYCLE/model/before/other");
        awaitDelivery();

        verifyTypedDeliveries(handlerA, "LIFECYCLE/model/before", 1);
        verifyTypedDeliveries(handlerA, "LIFECYCLE/model/before/service", 1);
        verifyTypedDeliveries(handlerA, "LIFECYCLE/model/before/service/resource", 1);
        verifyTypedDeliveries(handlerA, "LIFECYCLE/model/before/other", 0);
    }

    @Test
    public void testSharedPrefixMixedWildcardsOnOneTypedHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA, topicProperties(42L, "x/+/y", "x/*"));

        send("x/a/y");
        send("x/a/z");
        send("x/a/y/z");
        send("w/a/y");
        awaitDelivery();

        // x/a/y matches both selectors but must be delivered once
        verifyTypedDeliveries(handlerA, "x/a/y", 1);
        verifyTypedDeliveries(handlerA, "x/a/z", 1);
        verifyTypedDeliveries(handlerA, "x/a/y/z", 1);
        verifyTypedDeliveries(handlerA, "w/a/y", 0);
    }

    /**
     * Selectors under different prefixes, and exact topics, may overlap
     */
    @Test
    public void testOverlappingSelectorsDeliverOncePerHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA,
                topicProperties(42L, "a/*", "a/b/+", "a/b/c", "*", "a/b/c"));

        send("a/b/c");
        send("a/b/d");
        send("a/x");
        awaitDelivery();

        verifyTypedDeliveries(handlerA, "a/b/c", 1);
        verifyTypedDeliveries(handlerA, "a/b/d", 1);
        verifyTypedDeliveries(handlerA, "a/x", 1);
    }

    /**
     * A handler matched by an exact topic and a wildcard is notified once, and
     * deduplication of one handler does not affect another
     */
    @Test
    public void testExactTopicAndWildcardDeliverOncePerHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA, topicProperties(42L, "a/b", "a/+", "a/*"));
        impl.addUntypedEventHandler(untypedHandlerA, topicProperties(43L, "a/b", "a/+"));
        impl.addUntypedEventHandler(untypedHandlerB, topicProperties(44L, "a/b"));

        send("a/b");
        awaitDelivery();

        verifyTypedDeliveries(handlerA, "a/b", 1);
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/b"), Mockito.any());
        Mockito.verify(untypedHandlerB, Mockito.times(1)).notifyUntyped(Mockito.eq("a/b"), Mockito.any());
    }

    @Test
    public void testSharedPrefixWildcardsOnOneUntypedHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addUntypedEventHandler(untypedHandlerA,
                topicProperties(42L, "a/+", "a/+/b", "c/+/d", "c/*"));

        send("a/1");
        send("a/1/b");
        send("a/1/c");
        send("c/1/d");
        awaitDelivery();

        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/1/b"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.never()).notifyUntyped(Mockito.eq("a/1/c"), Mockito.any());
        // matches both c/+/d and c/*
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("c/1/d"), Mockito.any());
    }

    @Test
    public void testSharedPrefixWildcardsOnOneUnhandledHandler() throws InterruptedException {
        addSentinelHandler();
        impl.addUnhandledEventHandler(unhandledHandler,
                topicProperties(42L, "a/+", "a/+/b", "c/+/d", "c/*"));

        send("a/1");
        send("a/1/b");
        send("a/1/c");
        send("c/1/d");
        awaitDelivery();

        Mockito.verify(unhandledHandler, Mockito.times(1)).notifyUnhandled(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(unhandledHandler, Mockito.times(1)).notifyUnhandled(Mockito.eq("a/1/b"), Mockito.any());
        Mockito.verify(unhandledHandler, Mockito.never()).notifyUnhandled(Mockito.eq("a/1/c"), Mockito.any());
        Mockito.verify(unhandledHandler, Mockito.times(1)).notifyUnhandled(Mockito.eq("c/1/d"), Mockito.any());
    }

    @Test
    public void testUnhandledHandlerMatchedByExactTopicAndWildcardIsNotifiedOnce() throws InterruptedException {
        addSentinelHandler();
        impl.addUnhandledEventHandler(unhandledHandler, topicProperties(42L, "a/b", "a/*"));

        send("a/b");
        awaitDelivery();

        Mockito.verify(unhandledHandler, Mockito.times(1)).notifyUnhandled(Mockito.eq("a/b"), Mockito.any());
    }

    @Test
    public void testUnhandledHandlerMatchedThroughTwoPrefixesIsNotifiedOnce() throws InterruptedException {
        addSentinelHandler();
        impl.addUnhandledEventHandler(unhandledHandler, topicProperties(42L, "a/+", "+/b"));

        send("a/b");
        awaitDelivery();

        Mockito.verify(unhandledHandler, Mockito.times(1)).notifyUnhandled(Mockito.eq("a/b"), Mockito.any());
    }

    @Test
    public void testRemovingHandlerWithSharedPrefixWildcardsStopsDelivery() throws InterruptedException {
        addSentinelHandler();
        Map<String, Object> properties = topicProperties(42L, "a/+", "a/+/b", "a/*");
        impl.addTypedEventHandler(registeringBundle, handlerA, properties);
        impl.addUntypedEventHandler(untypedHandlerA, topicProperties(43L, "a/+", "a/+/b"));
        impl.addUnhandledEventHandler(unhandledHandler, topicProperties(44L, "a/+", "a/+/b"));

        impl.removeTypedEventHandler(handlerA, properties);
        impl.removeUntypedEventHandler(untypedHandlerA, topicProperties(43L));
        impl.removeUnhandledEventHandler(unhandledHandler, topicProperties(44L));

        send("a/1");
        send("a/1/b");
        awaitDelivery();

        Mockito.verifyNoInteractions(handlerA, untypedHandlerA, unhandledHandler);
    }

    @Test
    public void testRemovingOneHandlerLeavesOtherWithSamePrefixes() throws InterruptedException {
        addSentinelHandler();
        Map<String, Object> propertiesA = topicProperties(42L, "a/+", "a/+/b");
        impl.addTypedEventHandler(registeringBundle, handlerA, propertiesA);
        impl.addUntypedEventHandler(untypedHandlerA, topicProperties(43L, "a/+", "a/+/b"));

        impl.removeTypedEventHandler(handlerA, propertiesA);

        send("a/1");
        send("a/1/b");
        awaitDelivery();

        Mockito.verifyNoInteractions(handlerA);
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/1/b"), Mockito.any());
    }

    @Test
    public void testUpdatingTopicsLeavesNoStaleDelivery() throws InterruptedException {
        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA, topicProperties(42L, "a/+", "a/+/b", "c/+"));
        impl.addUntypedEventHandler(untypedHandlerA, topicProperties(43L, "a/+", "a/+/b", "c/+"));
        impl.addUnhandledEventHandler(unhandledHandler, topicProperties(44L, "a/+", "a/+/b", "c/+"));

        impl.updatedTypedEventHandler(registeringBundle, topicProperties(42L, "a/+/b", "d/+"));
        impl.updatedUntypedEventHandler(topicProperties(43L, "a/+/b", "d/+"));
        impl.updatedUnhandledEventHandler(topicProperties(44L, "a/+/b", "d/+"));

        send("a/1");
        send("a/1/b");
        send("c/1");
        send("d/1");
        awaitDelivery();

        verifyTypedDeliveries(handlerA, "a/1", 0);
        verifyTypedDeliveries(handlerA, "a/1/b", 1);
        verifyTypedDeliveries(handlerA, "c/1", 0);
        verifyTypedDeliveries(handlerA, "d/1", 1);

        Mockito.verify(untypedHandlerA, Mockito.never()).notifyUntyped(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("a/1/b"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.never()).notifyUntyped(Mockito.eq("c/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("d/1"), Mockito.any());

        // The unhandled handler only sees events that nobody handled: all of
        // these are handled by the typed and untyped handlers except a/1 and c/1
        Mockito.verify(unhandledHandler, Mockito.never()).notifyUnhandled(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(unhandledHandler, Mockito.never()).notifyUnhandled(Mockito.eq("c/1"), Mockito.any());
    }

    /**
     * Handlers without an event filter that share a topic filter are notified by one
     * task: a failing handler must not prevent the others in it from being notified
     */
    @Test
    public void testFailingHandlerInBucketTaskDoesNotStopOtherHandlers() throws InterruptedException {
        @SuppressWarnings("unchecked")
        TypedEventHandler<Object> handlerC = Mockito.mock(TypedEventHandler.class);
        Semaphore semC = new Semaphore(0);

        // Every handler fails after counting, so the test holds whatever the order in the bucket
        Mockito.doAnswer(i -> {
            semA.release();
            throw new IllegalStateException("handler A failed");
        }).when(handlerA).notify(Mockito.anyString(), Mockito.any());
        Mockito.doAnswer(i -> {
            semC.release();
            throw new StackOverflowError();
        }).when(handlerC).notify(Mockito.anyString(), Mockito.any());
        Mockito.doAnswer(i -> {
            untypedSemA.release();
            throw new IllegalStateException("untyped handler A failed");
        }).when(untypedHandlerA).notifyUntyped(Mockito.anyString(), Mockito.any());
        Mockito.doAnswer(i -> {
            untypedSemB.release();
            throw new IllegalStateException("untyped handler B failed");
        }).when(untypedHandlerB).notifyUntyped(Mockito.anyString(), Mockito.any());

        addSentinelHandler();
        impl.addTypedEventHandler(registeringBundle, handlerA, topicProperties(42L, "a/+"));
        impl.addTypedEventHandler(registeringBundle, handlerC, topicProperties(43L, "a/+"));
        impl.addUntypedEventHandler(untypedHandlerA, topicProperties(44L, "a/+"));
        impl.addUntypedEventHandler(untypedHandlerB, topicProperties(45L, "a/+"));

        send("a/1");
        send("a/2");
        awaitDelivery();

        // Both events reach every handler
        assertTrue(semA.tryAcquire(2, 1, TimeUnit.SECONDS));
        assertTrue(semC.tryAcquire(2, 1, TimeUnit.SECONDS));
        assertTrue(untypedSemA.tryAcquire(2, 1, TimeUnit.SECONDS));
        assertTrue(untypedSemB.tryAcquire(2, 1, TimeUnit.SECONDS));
    }

    /**
     * History replay for an exact topic must only replay events on that topic
     */
    @Test
    public void testExactTopicsReplayOnlyTheirOwnHistory() throws InterruptedException {
        addSentinelHandler();
        send("a/1");
        send("a/2");
        send("a/1");
        send("b/1");
        send("c/1");
        awaitDelivery();

        Map<String, Object> typedProperties = topicProperties(42L, "a/1");
        typedProperties.put(TYPED_EVENT_HISTORY, 10);
        impl.addTypedEventHandler(registeringBundle, handlerA, typedProperties);

        Map<String, Object> untypedProperties = topicProperties(43L, "a/1", "b/+");
        untypedProperties.put(TYPED_EVENT_HISTORY, 10);
        impl.addUntypedEventHandler(untypedHandlerA, untypedProperties);

        // The replays are queued before this event, so they are complete when it arrives
        awaitDelivery();

        verifyTypedDeliveries(handlerA, "a/1", 2);
        Mockito.verify(handlerA, Mockito.times(2)).notify(Mockito.anyString(), Mockito.any());

        Mockito.verify(untypedHandlerA, Mockito.times(2)).notifyUntyped(Mockito.eq("a/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(1)).notifyUntyped(Mockito.eq("b/1"), Mockito.any());
        Mockito.verify(untypedHandlerA, Mockito.times(3)).notifyUntyped(Mockito.anyString(), Mockito.any());
    }

    @Test
    public void testSharedPrefixWildcardsReplayHistory() throws InterruptedException {
        addSentinelHandler();
        send("a/1");
        send("a/1/b");
        send("a/1/c");
        awaitDelivery();

        Map<String, Object> properties = topicProperties(42L, "a/+", "a/+/b");
        properties.put(TYPED_EVENT_HISTORY, 10);
        impl.addTypedEventHandler(registeringBundle, handlerA, properties);

        assertTrue(semA.tryAcquire(2, 5, TimeUnit.SECONDS));
        verifyTypedDeliveries(handlerA, "a/1", 1);
        verifyTypedDeliveries(handlerA, "a/1/b", 1);
        verifyTypedDeliveries(handlerA, "a/1/c", 0);
    }

}
