package com.pado.config;

import org.apache.flink.util.ParameterTool;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;

import java.util.Properties;

/**
 * Kafka 클라이언트 인증/암호화 설정.
 *
 * <p>SASL_SSL(JAAS + truststore), mTLS(keystore), 평문(PLAINTEXT)을 하나의 값 객체로 표현한다.
 * 모든 필드는 nullable이며 채워진 값만 Kafka 클라이언트 프로퍼티로 변환되므로,
 * 평문/SSL/SASL 어떤 조합이든 같은 방식으로 다룰 수 있다.
 */
public record KafkaSecurityConfig(
        String securityProtocol,
        String saslMechanism,
        String saslJaasConfig,
        String truststoreLocation,
        String truststorePassword,
        String keystoreLocation,
        String keystorePassword,
        String keyPassword) {

    /** 인증 없는 평문 연결 (주로 로컬/테스트). */
    public static KafkaSecurityConfig plaintext() {
        return new KafkaSecurityConfig("PLAINTEXT", null, null, null, null, null, null, null);
    }

    /** 채워진 필드만 Kafka 클라이언트 프로퍼티 키로 변환한다. */
    public Properties toProperties() {
        Properties props = new Properties();
        put(props, CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
        put(props, SaslConfigs.SASL_MECHANISM, saslMechanism);
        put(props, SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);
        put(props, SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, truststoreLocation);
        put(props, SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, truststorePassword);
        put(props, SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, keystoreLocation);
        put(props, SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, keystorePassword);
        put(props, SslConfigs.SSL_KEY_PASSWORD_CONFIG, keyPassword);
        return props;
    }

    public static KafkaSecurityConfig fromParameters(ParameterTool p) {
        String mechanism = p.get("kafka.sasl.mechanism", null);
        // 명시적 JAAS가 없으면 username/password로 PLAIN/SCRAM JAAS를 생성한다.
        String jaas = p.get("kafka.sasl.jaas.config",
                buildJaas(mechanism, p.get("kafka.sasl.username", null), p.get("kafka.sasl.password", null)));
        return new KafkaSecurityConfig(
                p.get("kafka.security.protocol", "PLAINTEXT"),
                mechanism,
                jaas,
                p.get("kafka.ssl.truststore.location", null),
                p.get("kafka.ssl.truststore.password", null),
                p.get("kafka.ssl.keystore.location", null),
                p.get("kafka.ssl.keystore.password", null),
                p.get("kafka.ssl.key.password", null));
    }

    /**
     * username/password로 PLAIN/SCRAM 로그인 모듈 JAAS 문자열을 만든다.
     * (Kerberos/GSSAPI 등은 {@code kafka.sasl.jaas.config}로 직접 지정한다.)
     */
    static String buildJaas(String mechanism, String username, String password) {
        if (mechanism == null || username == null || password == null) {
            return null;
        }
        String loginModule = mechanism.startsWith("SCRAM")
                ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                : "org.apache.kafka.common.security.plain.PlainLoginModule";
        return "%s required username=\"%s\" password=\"%s\";".formatted(loginModule, username, password);
    }

    private static void put(Properties props, String key, String value) {
        if (value != null && !value.isBlank()) {
            props.setProperty(key, value);
        }
    }
}
