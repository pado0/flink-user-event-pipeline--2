package com.pado;

import com.pado.config.KafkaSourceConfig;
import com.pado.source.KafkaSourceFactory;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.util.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Kafka 소스에서 메시지를 소비해 그대로 출력하는 데모 잡.
 *
 * <p>소스 구현을 실제(또는 로컬) 클러스터 대상으로 눈으로 확인하기 위한 실행 진입점이다.
 * 소비되는 이벤트는 {@code print()}를 통해 표준 출력(TaskManager 로그)에 찍힌다.
 *
 * <pre>
 * 예시:
 *   --kafka.bootstrap.servers host:9092 --kafka.topics events
 *   # SASL_SSL (JAAS + truststore)
 *   --kafka.security.protocol SASL_SSL --kafka.sasl.mechanism SCRAM-SHA-512
 *   --kafka.sasl.username u --kafka.sasl.password p
 *   --kafka.ssl.truststore.location /etc/kafka/truststore.jks
 *   --kafka.ssl.truststore.password ***
 * </pre>
 */
public final class KafkaConsumeApp {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        KafkaSourceConfig config = KafkaSourceConfig.fromParameters(params);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(params);

        KafkaSource<String> source = KafkaSourceFactory.create(config);
        env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source")
                .print("consumed");

        env.execute("kafka-source-consume");
    }

    private KafkaConsumeApp() {
    }
}
