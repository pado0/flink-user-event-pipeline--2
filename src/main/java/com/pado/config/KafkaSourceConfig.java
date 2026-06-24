package com.pado.config;

import org.apache.flink.util.ParameterTool;

import java.util.Arrays;
import java.util.List;

/**
 * Kafka 소스 설정 값 객체: 접속 정보 + 구독 토픽 + 오프셋 정책 + 보안.
 *
 * <p>Flink 타입에 의존하지 않는 순수 값 객체라 단위테스트가 쉽다.
 * 오프셋 문자열을 실제 {@code OffsetsInitializer}로 변환하는 일은
 * {@code KafkaSourceFactory}가 담당한다.
 */
public record KafkaSourceConfig(
        String bootstrapServers,
        List<String> topics,
        String groupId,
        String startingOffsets,
        KafkaSecurityConfig security) {

    public static KafkaSourceConfig fromParameters(ParameterTool p) {
        return new KafkaSourceConfig(
                p.getRequired("kafka.bootstrap.servers"),
                splitTopics(p.getRequired("kafka.topics")),
                p.get("kafka.group.id", "flink-practice2"),
                p.get("kafka.offsets", "earliest"),
                KafkaSecurityConfig.fromParameters(p));
    }

    private static List<String> splitTopics(String csv) {
        return Arrays.stream(csv.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }
}
