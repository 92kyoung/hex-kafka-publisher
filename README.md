# publisher

헥사고날 아키텍처 + 트랜잭셔널 아웃박스 패턴으로 만든 블록체인 명령 릴레이 예제 (Kotlin + Spring Boot).

## 핵심 개념

이 애플리케이션은 명령을 직접 만들지 않는다. `tmgr_blockchain_outbox` 테이블은
**다른 프로세스가 INSERT하는 테이블**이며, 이 앱은 그 테이블을 폴링해서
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

## 아키텍처 & 흐름

```mermaid
flowchart LR
    subgraph EXT1["외부 프로세스"]
        P["다른 프로세스"]
    end

    subgraph DB["Postgres"]
        T[("tmgr_blockchain_outbox")]
    end

    subgraph ADAPTER_IN["adapter/in"]
        S["OutboxPollingScheduler<br/>(3초 주기)"]
    end

    subgraph CORE["application / domain"]
        U["RelayOutboxCommandsUseCase<br/>(port/in)"]
        SV["OutboxRelayService"]
        PP["OutboxCommandPersistencePort<br/>(port/out)"]
        KP["PublishOutboxCommandPort<br/>(port/out)"]
    end

    subgraph ADAPTER_OUT["adapter/out"]
        PA["BlockchainOutboxPersistenceAdapter<br/>(persistence)"]
        KA["OutboxKafkaPublisherAdapter<br/>(kafka)"]
    end

    subgraph KAFKA["Kafka"]
        K{{"onchain.outbox.command"}}
    end

    subgraph EXT2["외부 Consumer"]
        C["Kafka Consumer"]
    end

    P -->|"INSERT status=PENDING"| T
    S -->|호출| U
    U --> SV
    SV -->|"claim: PENDING→PROCESSING<br/>(FOR UPDATE SKIP LOCKED)"| PP
    PP --> PA
    PA <--> T
    SV -->|발행 시도| KP
    KP --> KA
    KA -->|"key = aggregateId"| K
    PA -.->|"성공: DONE<br/>실패: retry++ 또는 FAILED"| SV
    K --> C
    C -->|"aggregateId로 remittance 조회"| T
```

- 왼쪽(다른 프로세스)이 `tmgr_blockchain_outbox`에 `PENDING` 행을 넣는 것부터 시작
- `adapter/in`(스케줄러)이 트리거 → `application`(유스케이스/서비스)이 흐름을 조립 → `adapter/out`(persistence, kafka)이 실제 DB/Kafka I/O 수행
- 오른쪽(Kafka Consumer)은 이 앱 밖의 별도 프로세스 — payload 없이 `aggregateId`만 받아 직접 조회

## 재시도 정책

```mermaid
stateDiagram-v2
    [*] --> PENDING : 외부 프로세스가 INSERT
    PENDING --> PROCESSING : claim (FOR UPDATE SKIP LOCKED)
    PROCESSING --> DONE : 발행 성공
    PROCESSING --> PENDING : 발행 실패, retryCount < max-retry
    PROCESSING --> FAILED : 발행 실패, retryCount >= max-retry
    DONE --> [*]
    FAILED --> [*]
```

- 재시도에 별도 backoff/지연은 없다 — `PENDING`으로 되돌아간 행은 다음 폴링 주기(`poll-interval-ms`, 기본 3초)에 다시 claim 대상이 될 뿐이다.
- `retryCount`는 `BlockchainOutbox.markRetryOrFailed`에서 실패할 때마다 1씩 증가하며, 증가시킨 값이 `max-retry` 이상이면 그 시점에 바로 `FAILED`로 확정된다.
- `FAILED`는 최종 상태다 — 앱이 자동으로 재시도하지 않으므로, 복구하려면 운영자가 직접 해당 행의 `status`를 `PENDING`으로 되돌려야 한다.
- 한 배치 안에서 한 행의 발행 실패가 다른 행 처리를 막지 않는다 — `relayOne`이 행 단위로 try/catch 처리하기 때문에, 실패한 행만 재시도/FAILED로 빠지고 나머지 행은 계속 진행된다.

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

### 1. 환경변수 설정

예시 파일을 복사하고 환경에 맞게 값을 수정한다.

```bash
cp .env.example .env
```

### 2. Docker로 전체 스택 실행

- `docker-compose.yml` — 애플리케이션(`publisher`)
- `docker-compose.db.yml` — Postgres(`postgres18`)
- `docker-compose.kafka.yml` — Kafka/Kafka UI

<!-- `publisher`가 나중에 다른 Postgres/Kafka(예: 사내 공용 클러스터)에 붙을 수도 있어서 파일을
나눠뒀다. 그럴 땐 로컬 db/kafka 파일 없이 기본 파일만 띄우고 `.env`의
`DB_URL`/`KAFKA_BOOTSTRAP_SERVERS`만 그 주소로 바꾸면 된다. -->

로컬 Postgres/Kafka까지 전부 같이 띄우려면 세 파일을 합쳐서 실행:

```bash
docker compose -f docker-compose.yml -f docker-compose.db.yml -f docker-compose.kafka.yml up -d --build
```
<!-- 
이미 다른 Postgres/Kafka에 붙이는 경우(로컬 인프라 불필요)라면 기본 파일만, 필요한 것만
골라서 합쳐도 된다(예: db만 로컬로 쓰고 Kafka는 외부):

```bash
docker compose up -d --build
# 또는
docker compose -f docker-compose.yml -f docker-compose.db.yml up -d --build
``` -->

- 앱(publisher): http://localhost:18080
- Kafka(로컬 실행 시): `localhost:19092`
- Kafka UI(로컬 실행 시, 토픽/메시지 확인용): http://localhost:18081
- Postgres(postgres18, 로컬 실행 시): `localhost:15432`

### 3. ddl 실행

`sql/ddl.sql`로 `tmgr_blockchain_outbox` 테이블을 생성한다 (`ddl-auto: validate`라 스키마는
마이그레이션 등으로 미리 준비되어 있어야 함).

### 4. 동작 확인

- `sql/sample-data.sql` 실행 — `aggregate_id`를 랜덤 UUID로, `command_type`을 `MINT`로 해서
  `tmgr_blockchain_outbox`에 `status = PENDING` 행 3건을 INSERT
- 최대 3초 이내(`poll-interval-ms`)에 `status`가 `PROCESSING` → `DONE`으로 바뀌는 것을 확인
- Kafka UI(<http://localhost:18081>)에서 `onchain.outbox.command` 토픽에 메시지가 들어온 것을 확인
- 애플리케이션 로그(`docker compose logs -f publisher`)에서 `아웃박스 명령 발행 성공` 로그 확인

## 테스트

```bash
./gradlew test
```

- `domain/BlockchainOutboxTest` — `markDone`/`markRetryOrFailed` 상태 전이를 순수 단위 테스트로 검증
- `application/service/OutboxRelayServiceTest` — `OutboxCommandPersistencePort`/`PublishOutboxCommandPort`를
  `mockito-kotlin`으로 mock해서, 성공/실패/재시도/최종 FAILED 전환/부분 실패 시 나머지 행 처리가
  막히지 않는지를 검증

결과 리포트는 `build/reports/tests/test/index.html`.

## 설정값 (`outbox.relay.*`)

| 키 | 환경 변수 | 기본값 | 설명 |
|---|---|---|---|
| `poll-interval-ms` | `OUTBOX_POLL_INTERVAL_MS` | 3000 | 폴링 주기 |
| `batch-size` | `OUTBOX_BATCH_SIZE` | 100 | 한 번에 선점할 최대 행 수 |
| `max-retry` | `OUTBOX_MAX_RETRY` | 5 | 최종 `FAILED` 처리 전까지 허용할 재시도 횟수 |
| `topic` | `OUTBOX_TOPIC` | `onchain.outbox.command` | 발행 대상 Kafka 토픽 |
