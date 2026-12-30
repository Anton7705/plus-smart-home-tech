package ru.yandex.practicum.kafka.serialization;

import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public final class BinaryAvroSerializer implements Serializer<SpecificRecord> {
    @Override
    public byte[] serialize(String topic, SpecificRecord event) {
        if (event == null) {
            return null;
        }

        ByteArrayOutputStream data = new ByteArrayOutputStream();
        var encoder = EncoderFactory.get().directBinaryEncoder(data, null);
        try {
            // One Kafka record value contains one datum. Hub Router supplies the schema.
            new SpecificDatumWriter<SpecificRecord>(event.getSchema()).write(event, encoder);
            encoder.flush();
            return data.toByteArray();
        } catch (IOException | RuntimeException exception) {
            throw new SerializationException("Cannot encode Avro event for " + topic, exception);
        }
    }
}
