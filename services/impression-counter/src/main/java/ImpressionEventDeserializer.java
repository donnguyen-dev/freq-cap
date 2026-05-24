/**
 * ImpressionEventDeserializer.java
 * Kafka value deserializer for ImpressionEvent JSON payloads.
 */

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;

public class ImpressionEventDeserializer implements DeserializationSchema<ImpressionEvent> {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public ImpressionEvent deserialize(byte[] message) throws IOException {
        return MAPPER.readValue(message, ImpressionEvent.class);
    }

    @Override
    public boolean isEndOfStream(ImpressionEvent event) {
        return false;
    }

    @Override
    public TypeInformation<ImpressionEvent> getProducedType() {
        return TypeInformation.of(ImpressionEvent.class);
    }
}
