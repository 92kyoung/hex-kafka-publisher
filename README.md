# publisher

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

### 1. Docker로 전체 스택 실행

`docker-compose.yml`은 이 애플리케이션(`publisher`)만 띄운다. Postgres는
`docker-compose.db.yml`, Kafka/Kafka UI는 `docker-compose.kafka.yml`로 분리되어 있는데,
`publisher`가 나중에 다른 Postgres/Kafka(예: 사내 공용 클러스터)에 붙을 수도 있어서 로컬
인프라 없이도 뜰 수 있게 하기 위함이다 (그럴 땐 `.env`의 `DB_URL`/`KAFKA_BOOTSTRAP_SERVERS`만
그 주소로 바꾸면 된다). `publisher`는 `Dockerfile`로 매번 새로 빌드된다.

로컬 Postgres/Kafka까지 전부 같이 띄우려면 세 파일을 합쳐서 실행:

```bash
docker compose -f docker-compose.yml -f docker-compose.db.yml -f docker-compose.kafka.yml up -d --build
```

<<<<<<< Updated upstream
- Kafka: `localhost:9092`
- Kafka UI (토픽/메시지 확인용): http://localhost:8081

`docker-compose.yml`에는 Postgres가 포함되어 있지 않다. DB는 환경에 따라(dev/local 등)
별도로 준비하고 아래 환경변수로 연결 정보를 주입한다.
=======
이미 다른 Postgres/Kafka에 붙이는 경우(로컬 인프라 불필요)라면 기본 파일만, 필요한 것만
골라서 합쳐도 된다(예: db만 로컬로 쓰고 Kafka는 외부):

```bash
docker compose up -d --build
# 또는
docker compose -f docker-compose.yml -f docker-compose.db.yml up -d --build
```

- 앱(publisher): http://localhost:18080
- Kafka(로컬 실행 시): `localhost:19092`
- Kafka UI(로컬 실행 시, 토픽/메시지 확인용): http://localhost:18081
- Postgres(postgres18, 로컬 실행 시): `localhost:15432`

앱 코드만 바꿔서 이미지를 다시 빌드하고 싶으면:

```bash
docker compose up -d --build publisher
docker compose logs -f publisher
```

`postgres18`은 컨테이너 밖에서 이미 쓰던 볼륨(`postgres18-data`, `external: true`)을 그대로
재사용하므로 기존 데이터가 유지된다.

### ddl 실행

`sql/ddl.sql`로 `tmgr_blockchain_outbox` 테이블을 생성한다 (`ddl-auto: validate`라 스키마는
마이그레이션 등으로 미리 준비되어 있어야 함).
>>>>>>> Stashed changes

### 2. 환경변수 설정 (Docker 없이 직접 실행할 때만)

`docker-compose.yml`을 쓰면 아래 값이 이미 컨테이너 환경변수로 채워져 있으므로 신경 쓸 필요
없다. `./gradlew bootRun`처럼 Docker 밖에서 직접 띄울 때만 필요하다.

```
DB_URL              기본값 jdbc:postgresql://localhost:5432/postgres
DB_USERNAME         기본값 postgres
DB_PASSWORD         기본값 hanati1!
KAFKA_BOOTSTRAP_SERVERS   기본값 localhost:9092
```

### 3. 동작 확인

<<<<<<< Updated upstream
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
=======
- `sql/sample-data.sql` 실행 — `aggregate_id`를 랜덤 UUID로, `command_type`을 `MINT`로 해서
  `tmgr_blockchain_outbox`에 `status = PENDING` 행 3건을 INSERT하고, 방금 넣은 행만 골라서
  보여주는 SELECT까지 같이 실행된다.
- 최대 3초 이내(`poll-interval-ms`)에 `status`가 `PROCESSING` → `DONE`으로 바뀌는 것을 확인
- Kafka UI(http://localhost:18081)에서 `onchain.outbox.command` 토픽에 메시지가 들어온 것을 확인
- 애플리케이션 로그(`docker compose logs -f publisher`)에서 `아웃박스 명령 발행 성공` 로그 확인
  - 로그 앞의 `[traceId-spanId]`로 같은 폴링 배치(traceId 동일)와, 그 안의 각 행 처리(spanId 별개)를
    구분해서 볼 수 있다 (Micrometer Tracing + Brave, 아래 참고)

이 정도 지연 안에 상태가 바뀌는 것 자체가 아웃박스 패턴이 주는 안정성을 보여주는 부분이다.

## 관찰성 (Micrometer Tracing)

`OutboxRelayService`는 폴링 배치 전체를 span 하나로 감싸고, 그 안에서 처리하는 행마다 자식
span을 하나씩 붙인다. 로그의 `traceId`로 "이번 폴링에서 무슨 일이 있었는지"를, `spanId`로
"이 행 하나는 어떻게 됐는지"를 grep할 수 있다.

기본 샘플링율(10%)이면 로그에 거의 안 잡히므로 `application.yml`에서 전부 샘플링하도록
설정해뒀다:

```yaml
management:
  tracing:
    sampling:
      probability: 1.0
```

## 테스트

```bash
./gradlew test
```

- `domain/BlockchainOutboxTest` — `markDone`/`markRetryOrFailed` 상태 전이를 순수 단위 테스트로 검증
- `application/service/OutboxRelayServiceTest` — `OutboxCommandPersistencePort`/`PublishOutboxCommandPort`를
  `mockito-kotlin`으로 mock해서, 성공/실패/재시도/최종 FAILED 전환/부분 실패 시 나머지 행 처리가
  막히지 않는지를 검증

결과 리포트는 `build/reports/tests/test/index.html`.
>>>>>>> Stashed changes

## 설정값 (`outbox.relay.*`)

| 키 | 환경 변수 | 기본값 | 설명 |
|---|---|---|---|
| `poll-interval-ms` | `OUTBOX_POLL_INTERVAL_MS` | 3000 | 폴링 주기 |
| `batch-size` | `OUTBOX_BATCH_SIZE` | 100 | 한 번에 선점할 최대 행 수 |
| `max-retry` | `OUTBOX_MAX_RETRY` | 5 | 최종 `FAILED` 처리 전까지 허용할 재시도 횟수 |
| `topic` | `OUTBOX_TOPIC` | `onchain.outbox.command` | 발행 대상 Kafka 토픽 |

## 확장 아이디어

- 폴링 대신 Debezium CDC로 outbox 테이블 변경 감지 → Kafka Connect로 발행 (폴링 부하 제거)
- `tmgr_blockchain_outbox`에 오래 지난 `DONE`/`FAILED` 행을 주기적으로 삭제하는 클린업 배치 추가
- Kafka Consumer 쪽도 동일하게 헥사고날로 구성 (inbound adapter로 Kafka Listener 추가)
