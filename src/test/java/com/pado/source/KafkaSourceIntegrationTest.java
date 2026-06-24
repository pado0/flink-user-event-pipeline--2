package com.pado.source;

import com.pado.config.KafkaSecurityConfig;
import com.pado.config.KafkaSourceConfig;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * KafkaSourceFactory가 만든 소스가 Kafka에서 실제로 메시지를 소비하는지 검증한다.
 * (Docker가 없으면 자동으로 건너뛴다.)
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaSourceIntegrationTest {

    @Container
    static final ConfluentKafkaContainer KAFKA =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    @Test
    void consumesAllProducedRecords() throws Exception {
        String topic = "events";
        List<String> expected = List.of("e1", "e2", "e3");
        produce(topic, expected);

        KafkaSourceConfig config = new KafkaSourceConfig(
                KAFKA.getBootstrapServers(),
                List.of(topic),
                "it-group-" + System.nanoTime(),
                "earliest",
                KafkaSecurityConfig.plaintext());
        KafkaSource<String> source = KafkaSourceFactory.create(config);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        DataStream<String> stream =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source");

        List<String> consumed = new ArrayList<>();
        try (CloseableIterator<String> it = stream.executeAndCollect()) {
            while (consumed.size() < expected.size() && it.hasNext()) {
                consumed.add(it.next());
            }
        }

        assertThat(consumed).containsExactlyInAnyOrderElementsOf(expected);
    }

    private static void produce(String topic, List<String> values) {
        Properties props = new Properties();
        props.put("bootstrap.servers", KAFKA.getBootstrapServers());
        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props, new StringSerializer(), new StringSerializer())) {
            for (String value : values) {
                producer.send(new ProducerRecord<>(topic, value));
            }
            producer.flush();
        }
    }
}
