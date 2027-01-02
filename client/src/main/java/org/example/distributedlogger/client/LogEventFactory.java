package org.example.distributedlogger.client;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.example.distributedlogger.common.LogEvent;
import org.example.distributedlogger.common.LogEventLimits;
import org.example.distributedlogger.common.LogLevel;
import org.slf4j.event.KeyValuePair;

/*
  Turns Logback's events into ours. Whatever is too long is cut, because the server refuses the whole
  batch if one event in it is not valid.
 */
class LogEventFactory {

    private static final String CUT = "... (cut)";

    private final String service;
    private final String instance;

    LogEventFactory(String service, String instance) {
        this.service = cut(service, LogEventLimits.SERVICE);
        this.instance = cut(instance, LogEventLimits.INSTANCE);
    }

    String service() {
        return service;
    }

    String instance() {
        return instance;
    }

    LogEvent create(ILoggingEvent event) {
        Map<String, String> context = event.getMDCPropertyMap();
        String stackTrace = event.getThrowableProxy() == null ? null
                : ThrowableProxyUtil.asString(event.getThrowableProxy());
        return new LogEvent(
                UUID.randomUUID(),
                event.getInstant(),
                LogLevel.valueOf(event.getLevel().toString()),
                service,
                instance,
                cut(String.valueOf(event.getFormattedMessage()), LogEventLimits.MESSAGE),
                cut(context.get(TraceIds.MDC_KEY), LogEventLimits.TRACE_ID),
                cut(stackTrace, LogEventLimits.STACK_TRACE),
                attributes(event, context));
    }

    private static Map<String, String> attributes(ILoggingEvent event, Map<String, String> context) {
        Map<String, String> attributes = new LinkedHashMap<>();
        put(attributes, "logger", event.getLoggerName());
        put(attributes, "thread", event.getThreadName());
        if (event.getKeyValuePairs() != null) {
            for (KeyValuePair pair : event.getKeyValuePairs()) {
                put(attributes, pair.key, String.valueOf(pair.value));
            }
        }
        context.forEach((name, value) -> {
            if (!TraceIds.MDC_KEY.equals(name))
                put(attributes, name, value);

        });
        return attributes;
    }

    private static void put(Map<String, String> attributes, String name, String value) {
        if (name != null && !name.isBlank() && attributes.size() < LogEventLimits.ATTRIBUTES) {
            String key = name.length() > LogEventLimits.ATTRIBUTE_NAME ? name.substring(0, LogEventLimits.ATTRIBUTE_NAME) : name;
            if (!key.isBlank())
                attributes.putIfAbsent(key, cut(value, LogEventLimits.ATTRIBUTE_VALUE));
        }
    }

    private static String cut(String text, int max) {
        return text == null || text.length() <= max ? text : text.substring(0, max - CUT.length()) + CUT;
    }

}
