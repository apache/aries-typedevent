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

import static java.util.stream.Collectors.toList;
import static org.osgi.namespace.implementation.ImplementationNamespace.IMPLEMENTATION_NAMESPACE;
import static org.osgi.namespace.service.ServiceNamespace.SERVICE_NAMESPACE;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_FILTER;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_HISTORY;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_IMPLEMENTATION;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_SPECIFICATION_VERSION;
import static org.osgi.service.typedevent.TypedEventConstants.TYPED_EVENT_TOPICS;
import static org.osgi.util.converter.Converters.standardConverter;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedTransferQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;

import org.apache.aries.typedevent.bus.spi.AriesTypedEvents;
import org.apache.aries.typedevent.bus.spi.CustomEventConverter;
import org.apache.aries.typedevent.bus.spi.TypeData;
import org.osgi.annotation.bundle.Capability;
import org.osgi.framework.Bundle;
import org.osgi.framework.Constants;
import org.osgi.framework.Filter;
import org.osgi.framework.FrameworkUtil;
import org.osgi.framework.InvalidSyntaxException;
import org.osgi.service.typedevent.TypedEventBus;
import org.osgi.service.typedevent.TypedEventConstants;
import org.osgi.service.typedevent.TypedEventHandler;
import org.osgi.service.typedevent.TypedEventPublisher;
import org.osgi.service.typedevent.UnhandledEventHandler;
import org.osgi.service.typedevent.UntypedEventHandler;
import org.osgi.util.converter.TypeReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Capability(namespace=SERVICE_NAMESPACE, attribute="objectClass:List<String>=org.osgi.service.typedevent.TypedEventBus", uses=TypedEventBus.class)
@Capability(namespace=SERVICE_NAMESPACE, attribute="objectClass:List<String>=org.apache.aries.typedevent.bus.spi.AriesTypedEvents", uses=AriesTypedEvents.class)
@Capability(namespace=IMPLEMENTATION_NAMESPACE, name=TYPED_EVENT_IMPLEMENTATION, version=TYPED_EVENT_SPECIFICATION_VERSION, uses=TypedEventBus.class)
public class TypedEventBusImpl implements TypedEventBus, AriesTypedEvents {

	private static final Logger _log = LoggerFactory.getLogger(TypedEventBusImpl.class);
	
    private static final TypeReference<List<String>> LIST_OF_STRINGS = new TypeReference<List<String>>() {
    };

    private final Object lock = new Object();

    private final TypedEventMonitorImpl monitorImpl;

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     * <p>
     * A handler may register several topic filters with the same literal prefix, so
     * each handler maps to all of its selectors for that prefix.
     */
    private final Map<String, HandlerBucket<TypedEventHandler<?>>> topicsToTypedHandlers = new HashMap<>();
  
    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final TopicTrie<TypedEventHandler<?>> wildcardTopicsToTypedHandlers = new TopicTrie<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<TypedEventHandler<?>, TypeData> typedHandlersToTargetClasses = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<String, HandlerBucket<UntypedEventHandler>> topicsToUntypedHandlers = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final TopicTrie<UntypedEventHandler> wildcardTopicsToUntypedHandlers = new TopicTrie<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<String, HandlerBucket<UnhandledEventHandler>> topicsToUnhandledHandlers = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final TopicTrie<UnhandledEventHandler> wildcardTopicsToUnhandledHandlers = new TopicTrie<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<Long, List<String>> knownHandlers = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<Long, TypedEventHandler<?>> knownTypedHandlers = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<Long, UntypedEventHandler> knownUntypedHandlers = new HashMap<>();

    /**
     * Map access and mutation must be synchronized on {@link #lock}. Values from
     * the map should be copied as the contents are not thread safe.
     */
    private final Map<Long, UnhandledEventHandler> knownUnhandledHandlers = new HashMap<>();

    /**
     * For each kind of handler, the number of buckets that hold each handler.
     * Only a handler in more than one bucket can be matched twice for one event.
     * Map access and mutation must be synchronized on {@link #lock}.
     */
    private final Map<Object, Integer> typedBucketCounts = new IdentityHashMap<>();
    private final Map<Object, Integer> untypedBucketCounts = new IdentityHashMap<>();
    private final Map<Object, Integer> unhandledBucketCounts = new IdentityHashMap<>();

    // Lock free, so cheaper than a LinkedBlockingQueue when several threads publish
    private final BlockingQueue<EventTask> queue = new LinkedTransferQueue<>();

    /**
     * 
     * Field access must be synchronized on {@link #threadLock}
     */
    private EventThread thread;

    private final Object threadLock = new Object();

    /**
     * Access and mutation must be synchronized on {@link #lock}.
     */
	private CustomEventConverter customEventConverter;

    public TypedEventBusImpl(TypedEventMonitorImpl monitorImpl, Map<String, ?> config) {
        this.monitorImpl = monitorImpl;
    }

    public void registerGlobalEventConverter(CustomEventConverter converter, boolean force) {
    	synchronized (lock) {
    		if(customEventConverter != null && !force) {
    			throw new IllegalStateException("A custom converter is already set");
    		}
    		customEventConverter = converter;
		}
    	if(_log.isInfoEnabled()) {
    		_log.info("A Custom Event Converter was registered");
    	}
    }

    void addTypedEventHandler(Bundle registeringBundle, TypedEventHandler<?> handler, Map<String, Object> properties) {
        TypeData genType = discoverTypeForTypedHandler(registeringBundle, handler, properties);
        
        String defaultTopic = genType == null ? null : genType.getRawType().getName().replace(".", "/");

        // This function must only ever be called while holding #lock
        BiFunction<List<EventSelector>, Integer, ? extends EventTask> replayTaskFactory = 
        		(l,i) -> new TypedHistoryReplayTask(monitorImpl, customEventConverter, handler, genType, l, i);
        
		doAddEventHandler(topicsToTypedHandlers, wildcardTopicsToTypedHandlers, knownTypedHandlers, typedBucketCounts, handler, defaultTopic, properties,
        		replayTaskFactory);
    }

    private TypeData discoverTypeForTypedHandler(Bundle registeringBundle, TypedEventHandler<?> handler, Map<String, Object> properties) {
        Type genType = null;
        Object type = properties.get(TypedEventConstants.TYPED_EVENT_TYPE);
        if (type != null) {
            try {
                 genType = registeringBundle.loadClass(String.valueOf(type));
            } catch (ClassNotFoundException e) {
                _log.error("Unable to load the declared event type {} from bundle {}", type, registeringBundle, e);
            }
        } else {
            Class<?> toCheck = handler.getClass();
            outer: while(genType == null && toCheck != null) {
            	genType = findDirectlyImplemented(toCheck);
                
                if(genType != null) {
                    break outer;
                }
                
                genType = processInterfaceHierarchyForClass(toCheck);

                if(genType != null) {
                    break outer;
                }
                
                toCheck = toCheck.getSuperclass();
            }
        }

        if (genType != null) {
            TypeData typeData = new TypeData(genType, properties);
            synchronized (lock) {
				typedHandlersToTargetClasses.put(handler, typeData);
            }
            return typeData;
        } else {
        	_log.error("Unable to determine the declared event type for service {} from bundle {}", getServiceId(properties), registeringBundle);
        	throw new IllegalArgumentException("Unable to determine handled type for " + handler);
        }
    }

    private Type processInterfaceHierarchyForClass(Class<?> toCheck) {
        Type type = null;
        for (Class<?> iface : toCheck.getInterfaces()) {
            type = findDirectlyImplemented(iface);
            
            if(type != null) {
                break;
            }
            
            type = processInterfaceHierarchyForClass(iface); 

            if(type != null) {
                break;
            }
        }
        return type;
    }

    private Type findDirectlyImplemented(Class<?> toCheck) {
        return Arrays.stream(toCheck.getGenericInterfaces())
            .filter(ParameterizedType.class::isInstance)
            .map(ParameterizedType.class::cast)
            .filter(t -> TypedEventHandler.class.equals(t.getRawType())).map(t -> t.getActualTypeArguments()[0])
            .findFirst().orElse(null);
    }

    void addUntypedEventHandler(UntypedEventHandler handler, Map<String, Object> properties) {
        doAddEventHandler(topicsToUntypedHandlers, wildcardTopicsToUntypedHandlers, knownUntypedHandlers, untypedBucketCounts, handler, null, properties,
        		(l,i) -> new UntypedHistoryReplayTask(monitorImpl, handler, l, i));
    }

    private <T> void doAddEventHandler(Map<String, HandlerBucket<T>> map, TopicTrie<T> wildcardMap, 
    		Map<Long, T> idMap, Map<Object, Integer> bucketCounts, T handler, String defaultTopic, Map<String, Object> properties,
    		BiFunction<List<EventSelector>, Integer, ? extends EventTask> historicalEvents) {

        Object prop = properties.get(TypedEventConstants.TYPED_EVENT_TOPICS);

        List<String> topicList;
        if (prop == null) {
            if (defaultTopic == null) {
            	_log.error("Unable to determine the registered topics for service {} from service {}", getServiceId(properties));
                return;
            } else {
                topicList = Collections.singletonList(defaultTopic);
            }
        } else {
            topicList = standardConverter().convert(prop).to(LIST_OF_STRINGS);
        }
        
        topicList = topicList.stream()
        		.filter(s -> {
        			String msg = checkTopicSyntax(s, true);
        			if(msg != null) {
        				_log.warn("The topic filter string {} from service {} is not valid: {}", s, getServiceId(properties), msg);
        			}
        			return msg == null;
        		})
        		.distinct()
        		.collect(toList());
        
        Long serviceId = getServiceId(properties);

        Filter f;
        try {
            f = getFilter(serviceId, properties);
        } catch (IllegalArgumentException e) {
        	_log.error("The event filter from service {} is not valid", getServiceId(properties), e);
            return;
        }

        Integer history = 0;
        prop = properties.get(TYPED_EVENT_HISTORY);
        if(prop != null) {
        	try {
        		history = Integer.parseInt(String.valueOf(prop));
        	} catch (NumberFormatException nfe) {
        		// TODO log a bad history property
        	}
        }
        
        synchronized (lock) {
            knownHandlers.put(serviceId, topicList);
            idMap.put(serviceId, handler);
        
            List<EventSelector> selectors = new ArrayList<>(topicList.size());
            
            for(String s : topicList) {
            	EventSelector selector;
            	HandlerBucket<T> bucket;
            	if(isWildcard(s)) {
            		selector = new EventSelector(s, f);
            		bucket = wildcardMap.bucket(selector);
            	} else {
            		selector = new EventSelector(null, f);
            		bucket = map.computeIfAbsent(s, x1 -> new HandlerBucket<>());
            	}
            	if(!bucket.containsKey(handler)) {
            		changeBucketCount(map, wildcardMap, bucketCounts, handler, 1);
            	}
            	bucket.computeIfAbsent(handler, x1 -> new ArrayList<>(1)).add(selector);
            	bucket.invalidate();
            	// The bucket key gives an exact selector its topic for delivery, but history replay
            	// matches events against the selectors alone, so it needs the topic in the selector
            	selectors.add(isWildcard(s) ? selector : new EventSelector(s, f));
            }
            if(history > 0) {
            	queue.add(historicalEvents.apply(selectors, history));
            }
        }
        if(_log.isDebugEnabled()) {
        	_log.debug("Added service {} as an event handler for topics {}", serviceId, topicList);
        }
    }

    void removeTypedEventHandler(TypedEventHandler<?> handler, Map<String, Object> properties) {

        Long serviceId = getServiceId(properties);

        doRemoveEventHandler(topicsToTypedHandlers, wildcardTopicsToTypedHandlers, knownTypedHandlers, typedBucketCounts, handler, serviceId);

        synchronized (lock) {
            typedHandlersToTargetClasses.remove(handler);
        }
    }

    void removeUntypedEventHandler(UntypedEventHandler handler, Map<String, Object> properties) {

        Long serviceId = getServiceId(properties);

        doRemoveEventHandler(topicsToUntypedHandlers, wildcardTopicsToUntypedHandlers, knownUntypedHandlers, untypedBucketCounts, handler, serviceId);
    }

    private Long getServiceId(Map<String, Object> properties) {
        return standardConverter().convert(properties.get(Constants.SERVICE_ID)).to(Long.class);
    }

    private Filter getFilter(Long serviceId, Map<String, Object> properties) throws IllegalArgumentException {
        String key = TYPED_EVENT_FILTER;
        return getFilter(serviceId, key, properties.get(key));
    }

    private Filter getFilter(Long serviceId, String key, Object o) throws IllegalArgumentException {
        if (o == null || "".equals(o)) {
            return null;
        } else {
            try {
                return FrameworkUtil.createFilter(String.valueOf(o));
            } catch (InvalidSyntaxException ise) {
                throw new IllegalArgumentException("The filter associated with property " + key + "for service with id "
                        + serviceId + " is invalid", ise);
            }
        }
    }

    /**
     * Snapshots record whether each handler is in more than one bucket, so all of
     * them are rebuilt when a handler crosses that line (registration is rare)
     */
    private static <T> void changeBucketCount(Map<String, HandlerBucket<T>> map, TopicTrie<T> wildcardMap,
    		Map<Object, Integer> bucketCounts, T handler, int delta) {
    	int before = bucketCounts.getOrDefault(handler, 0);
    	int after = before + delta;
    	if(after <= 0) {
    		bucketCounts.remove(handler);
    	} else {
    		bucketCounts.put(handler, after);
    	}
    	if((before > 1) != (after > 1)) {
    		map.values().forEach(HandlerBucket::invalidate);
    		wildcardMap.forEachBucket(HandlerBucket::invalidate);
    	}
    }

    private <T> void doRemoveEventHandler(Map<String, HandlerBucket<T>> map, TopicTrie<T> wildcardMap, Map<Long, T> idMap, 
            Map<Object, Integer> bucketCounts, T handler, Long serviceId) {
    	List<String> loggable;
        synchronized (lock) {
            List<String> consumed = knownHandlers.remove(serviceId);
            idMap.remove(serviceId);
            if (consumed != null) {
                consumed.forEach(s -> {
                	EventSelector selector = isWildcard(s) ? new EventSelector(s, null) : null;
                	HandlerBucket<T> subMap = selector == null ? map.get(s) : wildcardMap.existing(selector);
                    if (subMap != null) {
                    	if(subMap.remove(handler) != null) {
                    		changeBucketCount(map, wildcardMap, bucketCounts, handler, -1);
                    	}
                    	subMap.invalidate();
                        if (selector != null) {
                        	wildcardMap.removeIfEmpty(selector);
                        } else if (subMap.isEmpty()) {
                            map.remove(s);
                        }
                    }
                });
                loggable = new ArrayList<String>(consumed);
            } else {
            	loggable = Collections.emptyList();
            }
        }
        if(_log.isDebugEnabled()) {
        	_log.debug("Removed service {} as an event handler for topics {}", serviceId, loggable);
        }
    }

    void updatedTypedEventHandler(Bundle registeringBundle, Map<String, Object> properties) {
        Long serviceId = getServiceId(properties);
        TypedEventHandler<?> handler;
        synchronized (lock) {
            handler = knownTypedHandlers.get(serviceId);
        }
        
        TypeData genType = discoverTypeForTypedHandler(registeringBundle, handler, properties);
        
        String defaultTopic = genType == null ? null : genType.getRawType().getName().replace(".", "/");
        
        doUpdatedEventHandler(topicsToTypedHandlers, wildcardTopicsToTypedHandlers, knownTypedHandlers, typedBucketCounts, defaultTopic, properties);
    }

    void updatedUntypedEventHandler(Map<String, Object> properties) {
        doUpdatedEventHandler(topicsToUntypedHandlers, wildcardTopicsToUntypedHandlers, knownUntypedHandlers, untypedBucketCounts, null, properties);
    }

    private <T> void doUpdatedEventHandler(Map<String, HandlerBucket<T>> map, TopicTrie<T> wildcardMap, Map<Long,T> idToHandler,
            Map<Object, Integer> bucketCounts, String defaultTopic,
            Map<String, Object> properties) {
        Long serviceId = getServiceId(properties);

        synchronized (lock) {
            T handler = idToHandler.get(serviceId);
            doRemoveEventHandler(map, wildcardMap, idToHandler, bucketCounts, handler, serviceId);
            doAddEventHandler(map, wildcardMap, idToHandler, bucketCounts, handler, defaultTopic, properties,
            		(a,b) -> new EventTask() {
						@Override
						protected void unsafeNotify() {
							// no-op as history will already have been played
						}
					});
        }
    }

    void addUnhandledEventHandler(UnhandledEventHandler handler, Map<String, Object> properties) {
    	properties = clearHistoryAndAddTopic(properties);
    	
    	doAddEventHandler(topicsToUnhandledHandlers, wildcardTopicsToUnhandledHandlers, knownUnhandledHandlers, unhandledBucketCounts, handler, null, properties, null);
    }

	private Map<String, Object> clearHistoryAndAddTopic(Map<String, Object> properties) {
		if(properties.containsKey(TYPED_EVENT_HISTORY) || !properties.containsKey(TYPED_EVENT_TOPICS)) {
    		// TODO log warning
    		properties = new HashMap<>(properties);
    		properties.remove(TYPED_EVENT_HISTORY);
    		properties.put(TYPED_EVENT_TOPICS, "*");
    	}
		return properties;
	}
    
    void updatedUnhandledEventHandler(Map<String, Object> properties) {
    	properties = clearHistoryAndAddTopic(properties);
    	
        doUpdatedEventHandler(topicsToUnhandledHandlers, wildcardTopicsToUnhandledHandlers, knownUnhandledHandlers, unhandledBucketCounts, null, properties);
    }

    void removeUnhandledEventHandler(UnhandledEventHandler handler, Map<String, Object> properties) {
    	Long serviceId = getServiceId(properties);

        doRemoveEventHandler(topicsToUnhandledHandlers, wildcardTopicsToUnhandledHandlers, knownUnhandledHandlers, unhandledBucketCounts, handler, serviceId);
    }

    void start() {

        EventThread thread = new EventThread();

        synchronized (threadLock) {
            this.thread = thread;
        }

        thread.start();
    }

    void stop() {
        EventThread thread;

        synchronized (threadLock) {
            thread = this.thread;
            this.thread = null;
        }

        thread.shutdown();

        try {
            thread.join(2000);
        } catch (InterruptedException e) {
            // This is not an error, it just means that we should stop
            // waiting and let the interrupt propagate
            Thread.currentThread().interrupt();
        }
        monitorImpl.destroy();
    }

    @Override
    public void deliver(Object event) {
    	Objects.requireNonNull(event, "The event object must not be null");
        String topicName = event.getClass().getName().replace('.', '/');
        deliver(topicName, event);
    }

    @Override
    public void deliver(String topic, Object event) {
    	checkTopicSyntax(topic);
    	Objects.requireNonNull(event, "The event object must not be null");
        deliver(topic, event, EventConverter::forTypedEvent);
    }

    @Override
    public void deliverUntyped(String topic, Map<String, ?> eventData) {
    	checkTopicSyntax(topic);
    	Objects.requireNonNull(eventData, "The event object must not be null");
        deliver(topic, eventData, EventConverter::forUntypedEvent);
    }

    private <T> void deliver(String topic, T event, 
    		BiFunction<T, CustomEventConverter, EventConverter> eventConversionFactory) {

        List<EventTask> deliveryTasks;

        EventConverter convertibleEventData;
        synchronized (lock) {
			convertibleEventData = eventConversionFactory.apply(event, customEventConverter);
        	
        	// One list for the whole walk: most buckets add nothing
        	deliveryTasks = new ArrayList<>();
        	Seen typedSeen = new Seen();
        	Seen untypedSeen = new Seen();
        	addTypedTasks(deliveryTasks, typedSeen, topicsToTypedHandlers.get(topic), topic, convertibleEventData);
        	addUntypedTasks(deliveryTasks, untypedSeen, topicsToUntypedHandlers.get(topic), topic, convertibleEventData);
        	List<HandlerBucket<TypedEventHandler<?>>> typedBuckets = wildcardTopicsToTypedHandlers.collect(topic);
        	for(int i = 0; typedBuckets != null && i < typedBuckets.size(); i++) {
        		addTypedTasks(deliveryTasks, typedSeen, typedBuckets.get(i), topic, convertibleEventData);
        	}
        	List<HandlerBucket<UntypedEventHandler>> untypedBuckets = wildcardTopicsToUntypedHandlers.collect(topic);
        	for(int i = 0; untypedBuckets != null && i < untypedBuckets.size(); i++) {
        		addUntypedTasks(deliveryTasks, untypedSeen, untypedBuckets.get(i), topic, convertibleEventData);
        	}
            
            if (deliveryTasks.isEmpty()) {
				if(_log.isDebugEnabled()) {
					_log.debug("Unhandled Event Handlers are being used for event sent to topic {}", topic);
				}
                Seen unhandledSeen = new Seen();
                addUnhandledTasks(deliveryTasks, unhandledSeen, topicsToUnhandledHandlers.get(topic), topic, convertibleEventData);
                List<HandlerBucket<UnhandledEventHandler>> unhandledBuckets = wildcardTopicsToUnhandledHandlers.collect(topic);
                for(int i = 0; unhandledBuckets != null && i < unhandledBuckets.size(); i++) {
                	addUnhandledTasks(deliveryTasks, unhandledSeen, unhandledBuckets.get(i), topic, convertibleEventData);
                }
            }
            // This occurs inside the lock to ensure history replay doesn't miss events
            // The tasks for one event are queued together, which costs one queue operation instead of one each
            queue.add(new EventBatchTask(new MonitorEventTask(topic, convertibleEventData, monitorImpl), deliveryTasks));
        }
    }

    private void addTypedTasks(List<EventTask> tasks, Seen seen, HandlerBucket<TypedEventHandler<?>> bucket,
    		String topic, EventConverter convertibleEventData) {
    	if(bucket == null) {
    		return;
    	}
    	HandlerBucket.Entry<TypedEventHandler<?>>[] entries = bucket.entries(typedHandlersToTargetClasses::get, typedBucketCounts);
    	if(bucket.notifiesAll()) {
    		// One task for the bucket in place of one per handler
    		tasks.add(new BucketEventTask.Typed(topic, convertibleEventData, entries));
    		return;
    	}
    	for(HandlerBucket.Entry<TypedEventHandler<?>> e : entries) {
    		if(e.matchesFilter(convertibleEventData) && seen.firstTime(e)) {
    			tasks.add(new TypedEventTask(topic, convertibleEventData, e.handler, e.typeData));
    		}
    	}
    }

    private void addUntypedTasks(List<EventTask> tasks, Seen seen, HandlerBucket<UntypedEventHandler> bucket,
    		String topic, EventConverter convertibleEventData) {
    	if(bucket == null) {
    		return;
    	}
    	HandlerBucket.Entry<UntypedEventHandler>[] entries = bucket.entries(h -> null, untypedBucketCounts);
    	if(bucket.notifiesAll()) {
    		// One task for the bucket in place of one per handler
    		tasks.add(new BucketEventTask.Untyped(topic, convertibleEventData, entries));
    		return;
    	}
    	for(HandlerBucket.Entry<UntypedEventHandler> e : entries) {
    		if(e.matchesFilter(convertibleEventData) && seen.firstTime(e)) {
    			tasks.add(new UntypedEventTask(topic, convertibleEventData, e.handler));
    		}
    	}
    }

    private void addUnhandledTasks(List<EventTask> tasks, Seen seen, HandlerBucket<UnhandledEventHandler> bucket,
    		String topic, EventConverter convertibleEventData) {
    	if(bucket == null) {
    		return;
    	}
    	HandlerBucket.Entry<UnhandledEventHandler>[] entries = bucket.entries(h -> null, unhandledBucketCounts);
    	if(bucket.notifiesAll()) {
    		// One task for the bucket in place of one per handler
    		tasks.add(new BucketEventTask.Unhandled(topic, convertibleEventData, entries));
    		return;
    	}
    	for(HandlerBucket.Entry<UnhandledEventHandler> e : entries) {
    		if(e.matchesFilter(convertibleEventData) && seen.firstTime(e)) {
    			tasks.add(new UnhandledEventTask(topic, convertibleEventData, e.handler));
    		}
    	}
    }

    /**
     * A handler may be matched by selectors in several buckets (the exact topic and
     * any number of wildcard prefixes) but must only be notified once per kind of
     * handler. Only handlers held by more than one bucket need checking, so the set
     * is created for the first of those that matches.
     */
    private static final class Seen {
    	private Set<Object> handlers;

    	boolean firstTime(HandlerBucket.Entry<?> e) {
    		if(!e.shared) {
    			return true;
    		}
    		if(handlers == null) {
    			// Identity, as a handler's own equals and hashCode are not ours to call under the lock
    			handlers = Collections.newSetFromMap(new IdentityHashMap<>());
    		}
    		return handlers.add(e.handler);
    	}
    }

    static void checkTopicSyntax(String topic) {
    	Objects.requireNonNull(topic, "The topic name must not be null");
    	String msg = checkTopicSyntax(topic, false);
    	if(msg != null) {
    		throw new IllegalArgumentException(msg);
    	}
    }

    static void checkTopicFilterSyntax(String topic) {
    	Objects.requireNonNull(topic, "The topic filter must not be null");
    	String msg = checkTopicSyntax(topic, true);
    	if(msg != null) {
    		throw new IllegalArgumentException(msg);
    	}
    }
    
    private static String checkTopicSyntax(String topic, boolean wildcardPermitted) {
    	
    	if(topic == null) {
    		throw new IllegalArgumentException("The topic name is not permitted to be null");
    	}
    	
    	boolean slashPermitted = false;
    	for(int i = 0; i < topic.length(); i++) {
    		int c = topic.codePointAt(i);
    		if(c >= Character.MIN_SUPPLEMENTARY_CODE_POINT) {
    			// handle unicode characters greater than OxFFFF
    			i++;
    		}
    		if('*' == c) {
    			if(!wildcardPermitted) {
    				return "Multi-Level Wildcard topics may not be used for sending events";
    			}
    			if(topic.length() != i + 1) {
    				return "The wildcard * is only permitted at the end of the topic";
    			}
    			if(topic.length() > 1 && topic.codePointAt(i - 1) != '/') {
    				return "The wildcard must be preceded by a / unless it is the only character in the topic string";
    			}
    			continue;
    		}

    		if('+' == c) {
    			if(!wildcardPermitted) {
    				return "Single Level Wildcard topics may not be used for sending events";
    			}
    			if(i > 0 && topic.codePointAt(i - 1) != '/') {
    				return "The single level wildcard must be preceded by a / unless it is the first character in the topic string";
    			}
    			if(topic.length() > i + 1) {
    				if(topic.codePointAt(i + 1) != '/') {
    					return "The single level wildcard must be followed by a / unless it is the last character in the topic string";
    				} else {
    					// We have already checked the next '/' so skip it
    					i++;
    				}
    			}
    			continue;
    		}
    		
    		if('/' == c) {
    			if(slashPermitted && i != (topic.length() - 1)) {
    				slashPermitted = false;
    				continue;
    			}
    		} else if ('-' == c || Character.isJavaIdentifierPart(c)) {
    			slashPermitted = true;
    			continue;
    		}
    		return "Illegal character " + c + " at index " + i + " of topic string: " + topic;
    	}
    	return null;
    }
    
    /**
     * This method assumes that the topic is valid
     * @param topic
     * @return
     */
    private static boolean isWildcard(String topic) {
    	return topic.indexOf('+') >= 0 || topic.indexOf('*') >= 0;
    }
    
    private class EventThread extends Thread {

        private final AtomicBoolean running = new AtomicBoolean(true);

        public EventThread() {
            super("Apache Aries TypedEventBus Delivery Thread");
        }

        public void shutdown() {
            running.set(false);
            interrupt();
        }

        public void run() {

            while (running.get()) {

                EventTask take;
                try {
                    take = queue.take();
                } catch (InterruptedException e) {
                    _log.info("The {} was interrupted while waiting for events", e);
                    continue;
                }

                take.notifyListener();
            }

        }

    }

	@Override
	public <T> TypedEventPublisher<T> createPublisher(Class<T> eventType) {
		Objects.requireNonNull(eventType, "The event type must not be null");
        String topicName = eventType.getName().replace('.', '/');
        checkTopicSyntax(topicName);
		return new TypedEventPublisherImpl<>(topicName);
	}

	@Override
	public <T> TypedEventPublisher<T> createPublisher(String topic, Class<T> eventType) {
		checkTopicSyntax(topic);
		Objects.requireNonNull(eventType, "The event type must not be null");
		return new TypedEventPublisherImpl<>(topic);
	}

	@Override
	public TypedEventPublisher<Object> createPublisher(String topic) {
		checkTopicSyntax(topic);
		return new TypedEventPublisherImpl<>(topic);
	}
	
	private class TypedEventPublisherImpl<T> implements TypedEventPublisher<T> {

		private final String topic;
		
		private final AtomicBoolean open = new AtomicBoolean(true);
		
		public TypedEventPublisherImpl(String topic) {
			this.topic = topic;
		}

		private void checkOpen() {
			if(!open.get()) {
				throw new IllegalStateException("The TypedEventPublisher for topic " + topic + " is closed.");
			}
		}
		
		@Override
		public void deliver(T event) {
			checkOpen();
			Objects.requireNonNull(event);
			TypedEventBusImpl.this.deliver(topic, event, EventConverter::forTypedEvent);
		}

		@Override
		public void deliverUntyped(Map<String, ?> event) {
			checkOpen();
			Objects.requireNonNull(event);
			TypedEventBusImpl.this.deliver(topic, event, EventConverter::forUntypedEvent);
		}

		@Override
		public String getTopic() {
			return topic;
		}

		@Override
		public void close() {
			open.set(false);
		}

		@Override
		public boolean isOpen() {
			return open.get();
		}
	}
}
