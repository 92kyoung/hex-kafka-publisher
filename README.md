# kafka_publisher

헥사고날 아키텍처 + 트랜잭셔널 아웃박스 패턴으로 만든 블록체인 명령 릴레이 예제 (Kotlin + Spring Boot).

## 핵심 개념

이 애플리케이션은 명령을 직접 만들지 않는다. `tmgr_blockchain_outbox` 테이블은
**다른 프로세스가 INSERT하는 외부 관리 테이블**이며, 이 앱은 그 테이블을 폴링해서
`PENDING` 상태의 명령을 Kafka로 릴레이하는 역할만 한다.

1. `OutboxPollingScheduler`가 일정 주기(기본 3초)마다 `RelayOutboxCommandsUseCase`를 호출한다.
2. `OutboxRelayService`가
   - `PENDING` 행을 오래된 순으로 최대 batch-size개만큼 `PROCESSING`으로 **선점(claim)**하고 (`FOR UPDATE SKIP LOCKED`, 짧은 트랜잭션)
   - 선점한 행마다 트랜잭션 밖에서 Kafka로 발행을 시도한다.
3. 발행에 성공하면 `DONE`, 실패하면 재시도 횟수를 올려 `PENDING`(재시도 대기)으로 되돌리거나
   `max-retry`에 도달하면 최종 `FAILED`로 저장한다.

`tmgr_blockchain_outbox`는 **payload를 갖지 않는다** — Kafka Consumer가 `aggregateId`(eid)로
remittance를 조회해서 실행 인자를 구성하는 구조이기 때문에, 이 앱은 `aggregateId`와
`commandType`만 담아 메시지를 만들고 key를 `aggregateId`로 지정해 같은 대상에 대한 명령이
같은 파티션에 순서대로 들어가도록 한다.

## 패키지 구조 (헥사고날)

```
domain/                    도메인 모델 (BlockchainOutbox, OutboxStatus) - 프레임워크 의존 없음
application/
  port/in/                 인바운드 포트 (RelayOutboxCommandsUseCase)
  port/out/                아웃바운드 포트 (OutboxCommandPersistencePort, PublishOutboxCommandPort)
  service/                 유스케이스 구현체 (OutboxRelayService)
adapter/
  in/scheduler/            인바운드 어댑터 - 스케줄러가 트리거가 되어 유스케이스를 호출
  out/persistence/         OutboxCommandPersistencePort 구현체 - JPA로 claim/save
  out/kafka/                PublishOutboxCommandPort 구현체 - 실제 Kafka 발행 + 토픽 설정
config/                    Jackson 등 공통 설정
```

## 실행 방법

### 1. Kafka 로컬 실행

Docker가 설치되어 있다면:

```bash
docker compose up -d
```

- Kafka: `localhost:9092`
- Kafka UI (토픽/메시지 확인용): http://localhost:8081

`docker-compose.yml`에는 Postgres가 포함되어 있지 않다. DB는 환경에 따라(dev/local 등)
별도로 준비하고 아래 환경변수로 연결 정보를 주입한다.

### 2. 환경변수 설정

`src/main/resources/application.yml`은 DB 연결 정보를 환경변수로만 받는다 (기본값 없음).

```
DB_URL              예: jdbc:postgresql://localhost:5432/outbox
DB_USERNAME
DB_PASSWORD
KAFKA_BOOTSTRAP_SERVERS   기본값 localhost:9092 (생략 가능)
```

`ddl-auto: validate`이므로 스키마(`tmgr_blockchain_outbox` 포함)는 마이그레이션 등으로
미리 준비되어 있어야 한다.

### 3. 애플리케이션 실행

```bash
./gradlew bootRun
```

### 4. 동작 확인

- 외부 프로세스(또는 직접 SQL)로 `tmgr_blockchain_outbox`에 `status = PENDING` 행을 INSERT
- 최대 3초 이내에 `status`가 `PROCESSING` → `DONE`으로 바뀌는 것을 확인
- Kafka UI(http://localhost:8081)에서 `onchain.outbox.command` 토픽에 메시지가 들어온 것을 확인
- 애플리케이션 로그에서 `아웃박스 명령 발행 성공` 로그 확인

### Kafka 없이 동작만 확인하고 싶다면

Kafka가 안 떠 있어도 폴링 자체는 정상 동작한다. 다만 발행 시도가 실패하면서
재시도 카운트가 올라가고, `outbox.relay.max-retry`(기본 5)회 실패 시 `FAILED` 상태로
바뀐다. 이 재시도 동작 자체가 아웃박스 패턴이 주는 안정성을 보여주는 부분이다.

## 설정값 (`outbox.relay.*`)

| 키 | 기본값 | 설명 |
|---|---|---|
| `poll-interval-ms` | 3000 | 폴링 주기 |
| `batch-size` | 100 | 한 번에 선점할 최대 행 수 |
| `max-retry` | 5 | 최종 `FAILED` 처리 전까지 허용할 재시도 횟수 |
| `topic` | `onchain.outbox.command` | 발행 대상 Kafka 토픽 |

## 확장 아이디어

- 폴링 대신 Debezium CDC로 outbox 테이블 변경 감지 → Kafka Connect로 발행 (폴링 부하 제거)
- `tmgr_blockchain_outbox`에 오래 지난 `DONE`/`FAILED` 행을 주기적으로 삭제하는 클린업 배치 추가
- Kafka Consumer 쪽도 동일하게 헥사고날로 구성 (inbound adapter로 Kafka Listener 추가)
