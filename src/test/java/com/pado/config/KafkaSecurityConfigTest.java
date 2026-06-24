package com.pado.config;

import org.apache.flink.util.ParameterTool;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaSecurityConfigTest {

    @Test
    void plaintextOnlyExposesProtocol() {
        Properties props = KafkaSecurityConfig.plaintext().toProperties();

        assertThat(props).containsOnly(Map.entry("security.protocol", "PLAINTEXT"));
    }

    @Test
    void mapsSaslSslFieldsToKafkaClientKeys() {
        KafkaSecurityConfig config = new KafkaSecurityConfig(
                "SASL_SSL", "SCRAM-SHA-512", "the-jaas",
                "/t.jks", "tpw",
                null, null, null);

        assertThat(config.toProperties())
                .containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-512")
                .containsEntry("sasl.jaas.config", "the-jaas")
                .containsEntry("ssl.truststore.location", "/t.jks")
                .containsEntry("ssl.truststore.password", "tpw")
                .doesNotContainKey("ssl.keystore.location");
    }

    @Test
    void buildsScramJaasFromUsernameAndPassword() {
        ParameterTool p = ParameterTool.fromMap(Map.of(
                "kafka.security.protocol", "SASL_SSL",
                "kafka.sasl.mechanism", "SCRAM-SHA-512",
                "kafka.sasl.username", "alice",
                "kafka.sasl.password", "secret"));

        String jaas = KafkaSecurityConfig.fromParameters(p).saslJaasConfig();

        assertThat(jaas)
                .startsWith("org.apache.kafka.common.security.scram.ScramLoginModule required")
                .contains("username=\"alice\"")
                .contains("password=\"secret\"");
    }

    @Test
    void buildsPlainJaasForPlainMechanism() {
        String jaas = KafkaSecurityConfig.buildJaas("PLAIN", "alice", "secret");

        assertThat(jaas).startsWith("org.apache.kafka.common.security.plain.PlainLoginModule required");
    }

    @Test
    void explicitJaasOverridesUsernameAndPassword() {
        ParameterTool p = ParameterTool.fromMap(Map.of(
                "kafka.sasl.mechanism", "PLAIN",
                "kafka.sasl.jaas.config", "explicit-jaas;",
                "kafka.sasl.username", "alice",
                "kafka.sasl.password", "secret"));

        assertThat(KafkaSecurityConfig.fromParameters(p).saslJaasConfig()).isEqualTo("explicit-jaas;");
    }

    @Test
    void noJaasWhenCredentialsMissing() {
        assertThat(KafkaSecurityConfig.buildJaas("PLAIN", "alice", null)).isNull();
    }
}
