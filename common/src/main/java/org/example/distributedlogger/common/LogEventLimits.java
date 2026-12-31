package org.example.distributedlogger.common;

/*
  The largest values the server accepts, in characters unless stated otherwise. Together they keep an
  event below Kafka's limit of 1 MB per message, even if every character is escaped as six bytes.
 */
public final class LogEventLimits {

    public static final int SERVICE = 100;
    public static final int INSTANCE = 200;
    public static final int MESSAGE = 32 * 1024;
    public static final int TRACE_ID = 100;
    public static final int STACK_TRACE = 64 * 1024;
    /** How many attributes one event may have. */
    public static final int ATTRIBUTES = 50;
    public static final int ATTRIBUTE_NAME = 100;
    public static final int ATTRIBUTE_VALUE = 1000;

    private LogEventLimits() {
    }

}
