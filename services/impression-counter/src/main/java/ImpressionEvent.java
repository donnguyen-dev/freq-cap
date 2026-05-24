/**
 * ImpressionEvent.java
 * POJO representing a raw impression event from Kafka.
 */
public class ImpressionEvent {
    public String impressionId;
    public String userId;
    public String adId;
    public String campaignId;
    public String householdId;
    public String advertiserId;
    public long   eventTimeMs;
    public long   serverTimeMs;
    public String region;

    // Set by pipeline operators — not in the Kafka payload
    public boolean isDuplicate = false;
    public boolean isLate      = false;
}
