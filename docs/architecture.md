# 아키텍처 / 상세 설계

Kafka → JSON 역직렬화 → 조건 필터(process) → File Sink 스트리밍 파이프라인.

## 1. 개요 및 요구사항

자체 관리(self-managed) Kafka에서 이벤트를 수신해, 지정한 이벤트 포맷으로 JSON 역직렬화한 뒤
`ProcessFunction`에서 비즈니스 조건을 만족하는 이벤트만 골라 파일로 적재하는
스트리밍 잡을 production 퀄리티로 구성한다.

| 항목 | 결정 |
| --- | --- |
| API | **DataStream API** (Table/SQL 아님 — `process` 필터 + exactly-once FileSink에 가장 적합) |
| 배포 대상 | 자체 관리 클러스터 (Kubernetes Flink Operator / standalone) |
| 소스 | 자체 관리 Apache Kafka |
| 싱크 | File Sink — 운영 S3/HDFS, 로컬 개발 시 local FS |
| 출력 포맷 | **JSON Lines** (newline-delimited JSON, row format) |
| 처리 보장 | **Exactly-once** (checkpointing + FileSink 2-phase commit) |
| 이벤트/조건 | 대표 예시로 스캐폴딩, 실제 스키마/조건은 쉽게 교체 가능하게 설계 |
| 런타임 | Apache Flink 2.2.x, Java 21 |

## 2. 데이터 흐름

```
KafkaSource<String>            raw value 그대로 수신 (절대 실패하지 않는 디시리얼라이저)
  → ParseEventFunction         JSON → Event 파싱; 파싱 실패는 DLQ side output으로 (poison pill 내성)
  → EventFilterFunction        EventPredicate 통과분만 main 출력; 탈락분은 reject side output(선택)
  → FileSink<Event>            JSON Lines, S3/HDFS/local, exactly-once 커밋
  ⌐ (선택) DLQ / reject 스트림 → 별도 FileSink 또는 Kafka 토픽
```

### 설계 결정: 소스에서 바로 역직렬화하지 않는 이유

소스에서 곧바로 `Event`로 역직렬화하지 않고 **raw `String`을 읽어 `ProcessFunction`에서 파싱**한다.
`DeserializationSchema`는 side output을 쓸 수 없어 poison message(깨진 JSON)를 만나면 그냥 버리거나
잡(job)을 죽게 만든다. 반면 `ProcessFunction`에서 파싱하면 다음을 모두 확보한다.

- **DLQ 라우팅** — 깨진 원문을 side output으로 분리해 별도 저장/재처리
- **메트릭** — 파싱 성공/실패 카운터
- **잡 안정성** — 단일 poison message로 파이프라인이 죽지 않음

## 3. 컴포넌트별 책임 (패키지 구조)

```
com.pado
├── StreamingJob.java              # main(): 환경 설정 + 파이프라인 조립 + execute
├── config/
│   └── AppConfig.java             # ParameterTool 기반 타입드 설정 (args/파일/env)
├── model/
│   └── Event.java                 # 대표 이벤트 POJO (교체 지점)
├── serde/
│   ├── EventParser.java           # JSON String → Event (Jackson, 순수 함수 / 테스트 용이)
│   └── EventJsonEncoder.java      # Event → JSON 한 줄(+\n)  (FileSink Encoder<Event>)
├── source/
│   └── KafkaSourceFactory.java    # KafkaSource<String> 빌더
├── process/
│   ├── ParseEventFunction.java    # ProcessFunction<String,Event> + DLQ side output + 메트릭
│   ├── EventPredicate.java        # 비즈니스 조건 (순수 Predicate<Event>, 교체 지점)
│   └── EventFilterFunction.java   # ProcessFunction<Event,Event> + reject side output + 메트릭
└── sink/
    └── FileSinkFactory.java       # FileSink<Event> (row format, JSON Lines, 롤링/버킷)
```

### 3.1 `model/Event`
- 대표 스키마: `eventId(String)`, `userId(String)`, `eventType(String)`, `amount(double)`, `eventTime(long, epoch ms)`.
- **POJO 규칙 준수**: public no-arg 생성자 + getter/setter → Flink `PojoSerializer` 사용(Kryo 회피).
- 개발 중 `pipeline.generic-types=false`로 Kryo fallback을 조기에 검출.

### 3.2 `serde/EventParser`, `serde/EventJsonEncoder`
- 공유 `ObjectMapper` 1개: `JavaTimeModule` 등록, `FAIL_ON_UNKNOWN_PROPERTIES=false`(전방 호환).
- `EventParser.parse(String) → Event`: 실패 시 예외/`Optional`. 순수 함수라 단위테스트가 쉬움.
- `EventJsonEncoder`: `org.apache.flink.api.common.serialization.Encoder<Event>` 구현.
  `mapper.writeValueAsBytes(event)` + `'\n'`을 `OutputStream`에 write → JSON Lines.

### 3.3 `source/KafkaSourceFactory`
`KafkaSource.<String>builder()` 사용:
- `setBootstrapServers`, `setTopics`(또는 `setTopicPattern`), `setGroupId`
- `setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))`
- `setValueOnlyDeserializer(new SimpleStringSchema())`
- 보안 설정은 `KafkaSecurityConfig.toProperties()`로 만들어 `setProperties`에 주입(아래 3.3.1).
- `env.fromSource(..., WatermarkStrategy.noWatermarks(), "kafka-source")`로 등록.
- KafkaSource는 오프셋을 체크포인트 상태로 관리 → **exactly-once 소스**.

값 객체와 팩토리를 분리해 관리한다.
- `KafkaSourceConfig`(record) — bootstrap/topics/groupId/offsets + `KafkaSecurityConfig`. Flink 타입에
  의존하지 않는 순수 값 객체(단위테스트 용이). `fromParameters(ParameterTool)`로 생성.
- `KafkaSecurityConfig`(record) — 인증/암호화 설정.
- `KafkaSourceFactory.create(KafkaSourceConfig)` — `KafkaSource<String>` 빌드. offset 문자열을
  `OffsetsInitializer`로 변환.
- `KafkaConsumeApp` — 소스 → `print("consumed")` → execute. 소비 이벤트 육안 확인용 데모 진입점.

#### 3.3.1 클러스터 인증 (truststore / JAAS / SASL_SSL)

`KafkaSecurityConfig`가 평문 / SSL(mTLS) / SASL_SSL을 하나의 값 객체로 표현하고, 채워진 값만
Kafka 클라이언트 프로퍼티 키로 변환한다(`security.protocol`, `sasl.mechanism`, `sasl.jaas.config`,
`ssl.truststore.*`, `ssl.keystore.*`). 권장 운영 모드는 **SASL_SSL**(전송 암호화 = TLS truststore +
인증 = SASL/SCRAM 또는 PLAIN).

| ParameterTool 키 | 설명 |
| --- | --- |
| `kafka.security.protocol` | `PLAINTEXT`(기본) / `SSL` / `SASL_SSL` / `SASL_PLAINTEXT` |
| `kafka.sasl.mechanism` | `SCRAM-SHA-512` / `PLAIN` / `GSSAPI` 등 |
| `kafka.sasl.username`, `kafka.sasl.password` | 주면 PLAIN/SCRAM `sasl.jaas.config`를 자동 생성 |
| `kafka.sasl.jaas.config` | JAAS 직접 지정(우선). Kerberos/GSSAPI는 이 키로 전체 지정 |
| `kafka.ssl.truststore.location`, `kafka.ssl.truststore.password` | 브로커 인증서 검증용 truststore |
| `kafka.ssl.keystore.location`, `kafka.ssl.keystore.password`, `kafka.ssl.key.password` | mTLS 클라이언트 키 |

> **시크릿 취급**: 비밀번호를 CLI 인자로 평문 노출하지 말고 K8s Secret/파일/환경변수로 주입하고,
> truststore/keystore 파일은 TaskManager에 마운트한 뒤 경로만 참조한다.

### 3.4 `process/*`
- `EventPredicate`: 대표 조건 = `eventType.equals("PURCHASE") && amount > threshold`.
  임계값은 설정 주입, 순수 `Predicate<Event>`로 분리해 교체/테스트가 쉬움.
- `ParseEventFunction`: `OutputTag<String> DLQ`로 파싱 실패 원문 라우팅, `Counter`(parsed/parseErrors)
  등록, 실패 로그는 샘플링.
- `EventFilterFunction`: predicate 통과분 `collect`, 탈락분 `OutputTag<Event> REJECTED`(선택),
  `Counter`(matched/filtered).
- 상태가 없으므로 일반 `ProcessFunction` 사용. 조건이 상태기반으로 커지면 `KeyedProcessFunction`로 전환.

### 3.5 `sink/FileSinkFactory`
```java
FileSink.forRowFormat(new Path(basePath), new EventJsonEncoder())
    .withBucketAssigner(new DateTimeBucketAssigner<>("yyyy-MM-dd--HH", zoneId))
    .withRollingPolicy(DefaultRollingPolicy.builder()
        .withRolloverInterval(Duration.ofMinutes(15))
        .withInactivityInterval(Duration.ofMinutes(5))
        .withMaxPartSize(MemorySize.ofMebiBytes(128))
        .build())
    .withOutputFileConfig(OutputFileConfig.builder()
        .withPartPrefix("events").withPartSuffix(".json").build())
    .build();
```
- `basePath`: 로컬 `file:///tmp/...`, 운영 `s3a://bucket/path`(또는 `hdfs://`).

### 3.6 `StreamingJob` (환경 설정)
- `StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();`
- 체크포인트: `env.enableCheckpointing(60_000, CheckpointingMode.EXACTLY_ONCE);`
  - `CheckpointConfig`: minPauseBetweenCheckpoints, timeout, `setTolerableCheckpointFailureNumber`,
    `setExternalizedCheckpointRetention(RETAIN_ON_CANCELLATION)`.
- State backend: 상태가 작으므로 `HashMapStateBackend` + checkpoint storage(S3/HDFS 경로).
  상태가 커지면 RocksDB(`EmbeddedRocksDBStateBackend`).
- Restart strategy: `exponentialDelayRestart`(또는 K8s Operator 재시작에 위임).
- `ParameterTool`로 설정 로드 후 `env.getConfig().setGlobalJobParameters(params)`(Flink UI 노출).
- 소스 → 파싱 → 필터 → 싱크 조립 후 `env.execute("event-filter-pipeline")`.

### 3.7 `config/AppConfig`
- `ParameterTool.fromArgs(args)` + (선택) `fromPropertiesFile`/`fromSystemProperties` 머지.
- 외부화 항목: bootstrap servers, topic, groupId, sink basePath, checkpoint interval,
  롤링 정책, filter threshold, parallelism, DLQ 활성화 여부.

## 4. Exactly-once 동작 원리

end-to-end exactly-once는 다음 3개가 맞물려 성립한다.

1. **소스** — `KafkaSource`가 컨슈머 오프셋을 Flink 체크포인트 상태로 관리. 장애 시 마지막
   성공 체크포인트의 오프셋부터 재개한다(외부에 커밋된 오프셋이 아니라 자체 상태 기준).
2. **체크포인팅** — `CheckpointingMode.EXACTLY_ONCE`로 정렬된 배리어 기반 스냅샷.
3. **싱크** — `FileSink`는 2-phase commit으로 동작한다. 파일은
   `in-progress → pending → finished` 상태를 거치며, **체크포인트가 완료될 때 pending이 커밋(finished)** 된다.

> **중요**: 따라서 **checkpointing이 켜져 있어야** 파일이 최종화되고 exactly-once가 성립한다.
> 체크포인팅이 꺼져 있으면 파일이 영원히 in-progress 상태로 남는다.

> **S3 사용 시 함정**: S3 FileSink의 recoverable writer는 `flink-s3-fs-presto`가 아닌
> **`flink-s3-fs-hadoop`** 플러그인이 필요하다. 이 플러그인은 job jar에 번들하지 말고
> 클러스터 `plugins/` 디렉터리에 배치한다.

## 5. 의존성 / 버전

> 2026-06 기준 Maven Central에서 확인 완료.

| 아티팩트 | 버전 | scope | 비고 |
| --- | --- | --- | --- |
| `org.apache.flink:flink-streaming-java` | 2.2.1 | provided | 클러스터 제공 |
| `org.apache.flink:flink-clients` | 2.2.1 | provided | 클러스터 제공 |
| `org.apache.flink:flink-connector-files` | 2.2.1 | provided* | 배포본 `lib/`에 포함되면 provided, 없으면 compile |
| `org.apache.flink:flink-connector-kafka` | 5.0.0-2.2 | compile | job jar에 번들 |
| `com.fasterxml.jackson.core:jackson-databind` | (관리됨) | compile | 커스텀 JSON 파싱 |
| `com.fasterxml.jackson.datatype:jackson-datatype-jsr310` | (관리됨) | compile | java.time 지원 |
| `org.slf4j:slf4j-api` | (관리됨) | provided | 클러스터가 log4j2 제공 |
| `org.apache.flink:flink-s3-fs-hadoop` | 2.2.1 | — | **번들 금지**, 클러스터 `plugins/`에 배치 |
| `org.apache.flink:flink-test-utils` | 2.2.1 | test | MiniCluster |

- **Java 21**: Flink 2.0+에서 공식 지원하므로 프로젝트 JDK 21 유지. (리스크 최소화가 필요하면
  Java 17로 낮출 수 있으며, 이 경우 **TaskManager JVM도 동일 버전**이어야 한다.)
- Kafka connector 버전 표기 `5.0.0-2.2`는 "connector 5.0.0 / Flink 2.2 대응"을 의미한다.

## 6. 빌드 · 패키징 (`pom.xml`)

- `maven.compiler.source/target` = 21.
- Flink core는 `provided`(클러스터 제공), connector/Jackson은 `compile`(번들).
- **maven-shade-plugin**으로 fat jar 생성:
  - `ServicesResourceTransformer` — Flink 팩토리 `META-INF/services` 병합(필수).
  - `ManifestResourceTransformer` — `Main-Class = com.pado.StreamingJob`.
  - 서명 파일(`*.SF` / `*.DSA` / `*.RSA`) 제외. provided 스코프는 자동 제외.
- 로깅: 앱은 slf4j API만 사용(클러스터가 log4j2 제공). 로컬 실행/테스트용 `log4j2.xml`은
  `src/test/resources`에만 둔다.

## 7. 테스트 전략

JUnit 5 + AssertJ + Mockito 컨벤션 사용.

- **단위 테스트**
  - `EventPredicate` — 조건 경계값
  - `EventParser` — 정상 JSON / 깨진 JSON / 필드 누락
  - `EventJsonEncoder` — 출력 JSON Lines 포맷
- **연산자 테스트** — `ProcessFunctionTestHarnesses`
  - `ParseEventFunction` — DLQ side output 분기 검증
  - `EventFilterFunction` — 통과/탈락 분기 + 메트릭
- **통합 테스트** — `flink-test-utils`의 MiniCluster + Testcontainers Kafka로
  end-to-end(Kafka → 임시 디렉터리 JSON 파일) 검증.

## 8. 운영 메모

- Kafka 파티션 수 ≥ source 병렬도로 정렬.
- 무중단 배포는 `stop-with-savepoint` 후 savepoint에서 재시작.
- 메트릭: Prometheus reporter를 `config.yaml`(flink-conf)에 설정 →
  parsed / parseErrors / matched / filtered 노출.
- S3 사용 시 `flink-s3-fs-hadoop`를 `plugins/`에 배치(번들 금지), 경로는 `s3a://`.

## 9. 로컬 검증 절차 (end-to-end)

1. **빌드/테스트**: `mvn clean verify` (단위 + 통합 테스트 통과 확인).
2. **로컬 실행**:
   - `docker compose`로 Kafka 1개 기동(또는 Testcontainers), 토픽 생성.
   - 샘플 JSON 이벤트 produce: PURCHASE/amount>threshold 통과분 + 탈락분 + 깨진 JSON 1건.
   - `StreamingJob`을 IDE에서 실행(`getExecutionEnvironment`가 로컬 MiniCluster로 동작),
     sink = `file:///tmp/flink-out`.
   - 결과: `/tmp/flink-out/<버킷>/events-*.json`에 **통과분만** JSON Lines로 적재되고,
     깨진 JSON은 DLQ 경로/사이드아웃에만 존재함을 확인. 체크포인트 발생 후 파일이 finished로
     최종화되는지 확인.
3. **fat jar 검증**: `mvn package` 후 `flink run -c com.pado.StreamingJob target/<jar>`로 standalone 제출.

## 10. 확장 포인트

- DLQ/reject 스트림의 목적지(파일 vs Kafka 토픽) — 기본은 파일 sink.
- 이벤트-타임 버킷이 필요하면 `WatermarkStrategy.forBoundedOutOfOrderness` +
  이벤트타임 BucketAssigner로 전환.
- 실제 이벤트 스키마/조건 확정 시 `Event` POJO와 `EventPredicate`만 교체.
