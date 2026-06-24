# flink-practice2 — 문서

Kafka 소스 → JSON 역직렬화 → 조건 필터(process) → File Sink 파이프라인을
production 퀄리티로 구성하기 위한 설계 문서 모음.

## 목차

- [architecture.md](./architecture.md) — 전체 아키텍처 / 상세 설계
  - 개요 및 요구사항
  - 데이터 흐름
  - 컴포넌트별 책임(패키지 구조)
  - Exactly-once 동작 원리
  - 의존성 / 버전
  - 빌드 · 패키징
  - 테스트 전략
  - 운영 메모
  - 로컬 검증 절차

## 한 줄 요약

Apache Flink **DataStream API**(Flink 2.2.x, Java 21)로 자체 관리 Kafka에서 이벤트를 읽어
JSON으로 역직렬화하고, `ProcessFunction`에서 조건에 맞는 이벤트만 골라
**JSON Lines** 형식으로 File Sink(S3/HDFS/local)에 **exactly-once**로 적재한다.
