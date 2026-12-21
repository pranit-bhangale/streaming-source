# streaming-source

# improvement

``
public enum Stage {

    // Session lifecycle
    OPENED("SSE session opened"),
    PRODUCER_STARTED("Producer virtual thread started"),
    SOURCE_OPENED("Event source successfully opened"),
    WRITER_STARTED("Writer virtual thread started"),

    // Producer operations
    PRODUCER_EVENT("Event received from the source"),
    EVENT_MAPPED("Source item mapped to SSE event"),
    QUEUE_ENQUEUED("Event added to the delivery queue"),
    PRODUCER_COMPLETED("Source exhausted successfully"),
    PRODUCER_INTERRUPTED("Producer thread interrupted"),
    PRODUCER_EXITED("Producer thread terminated"),

    // Consumer operations
    QUEUE_DEQUEUED("Event removed from the delivery queue"),
    SSE_SENT("Event successfully handed to SSE output"),
    HEARTBEAT_SENT("SSE heartbeat sent"),
    WRITER_EXITED("Writer thread terminated"),

    // Cancellation and errors
    CANCEL_REQUESTED("Stream cancellation requested"),
    CLIENT_DISCONNECTED("SSE client disconnected"),
    SOURCE_FAILED("Source processing failed"),
    WRITER_FAILED("SSE output processing failed"),
    CANCELLATION_COMPLETED("Stream cancellation completed"),

    // Final lifecycle
    SOURCE_CLOSED("Event source closed"),
    SESSION_CLOSED("Both producer and writer threads terminated");

    private final String description;

    Stage(String description) {
        this.description = description;
    }

    public String description() {
        return description;
    }

}
``