package com.pado.config;

import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaSourceConfigTest {

    @Test
    void parsesTopicsAndAppliesDefaults() {
        ParameterTool p = ParameterTool.fromMap(Map.of(
                "kafka.bootstrap.servers", "broker:9092",
                "kafka.topics", "a, b ,c"));

        KafkaSourceConfig config = KafkaSourceConfig.fromParameters(p);

        assertThat(config.bootstrapServers()).isEqualTo("broker:9092");
        assertThat(config.topics()).containsExactly("a", "b", "c");
        assertThat(config.groupId()).isEqualTo("flink-practice2");
        assertThat(config.startingOffsets()).isEqualTo("earliest");
        assertThat(config.security().securityProtocol()).isEqualTo("PLAINTEXT");
    }

    @Test
    void overridesGroupAndOffsets() {
        ParameterTool p = ParameterTool.fromMap(Map.of(
                "kafka.bootstrap.servers", "broker:9092",
                "kafka.topics", "events",
                "kafka.group.id", "my-group",
                "kafka.offsets", "latest"));

        KafkaSourceConfig config = KafkaSourceConfig.fromParameters(p);

        assertThat(config.groupId()).isEqualTo("my-group");
        assertThat(config.startingOffsets()).isEqualTo("latest");
    }

    @Test
    void failsWhenRequiredParamsMissing() {
        ParameterTool p = ParameterTool.fromMap(Map.of("kafka.topics", "events"));

        assertThatThrownBy(() -> KafkaSourceConfig.fromParameters(p))
                .isInstanceOf(RuntimeException.class);
    }
}
