package com.pado.source;

import com.pado.config.KafkaSourceConfig;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

import java.util.Locale;

/**
 * {@link KafkaSourceConfig}로부터 String 값을 읽는 {@link KafkaSource}를 만든다.
 *
 * <p>역직렬화는 {@link SimpleStringSchema}로 raw value만 받아 절대 실패하지 않게 하고,
 * 파싱/검증은 이후 process 단계에 위임한다(poison message 내성, DLQ 라우팅 여지).
 */
public final class KafkaSourceFactory {

    private KafkaSourceFactory() {
    }

    public static KafkaSource<String> create(KafkaSourceConfig config) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(config.bootstrapServers())
                .setTopics(config.topics())
                .setGroupId(config.groupId())
                .setStartingOffsets(resolveOffsets(config.startingOffsets()))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperties(config.security().toProperties())
                .build();
    }

    private static OffsetsInitializer resolveOffsets(String mode) {
        return switch (mode.toLowerCase(Locale.ROOT)) {
            case "latest" -> OffsetsInitializer.latest();
            case "committed" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            default -> OffsetsInitializer.earliest();
        };
    }
}
