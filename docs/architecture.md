# 아키텍처 구조 (헥사고날)

`publisher`는 `tmgr_blockchain_outbox` 테이블을 폴링해서 Kafka로 릴레이하는
단방향 애플리케이션이다. 육각형(포트/어댑터) 모양으로 표현하면 아래와 같다 —
가운데 코어(도메인 + 유스케이스)는 Postgres도 Kafka도 모른 채 포트 인터페이스만
바라보고, 실제 기술은 바깥쪽 어댑터가 담당한다.

```mermaid
flowchart LR
    TIMER["⏱️ 스케줄 타이머\n(3초 주기)"]
    OTHER_PROC(["다른 프로세스\n(INSERT status=PENDING)"])

    subgraph CORE["애플리케이션 코어 (헥사고날 육각형)"]
        direction TB

        ADP_IN["adapter/in/scheduler\nOutboxPollingScheduler"]
        PORT_IN{{"port/in\nRelayOutboxCommandsUseCase"}}
        SERVICE["application/service\nOutboxRelayService"]
        DOMAIN[("domain\nBlockchainOutbox / OutboxStatus")]
        PORT_OUT1{{"port/out\nOutboxCommandPersistencePort"}}
        PORT_OUT2{{"port/out\nPublishOutboxCommandPort"}}

        ADP_IN --> PORT_IN --> SERVICE
        SERVICE --> DOMAIN
        SERVICE --> PORT_OUT1
        SERVICE --> PORT_OUT2
    end

    ADP_OUT1["adapter/out/persistence\nBlockchainOutboxPersistenceAdapter"]
    ADP_OUT2["adapter/out/kafka\nOutboxKafkaPublisherAdapter"]
    PG[("Postgres\nkafka-publisher.tmgr_blockchain_outbox")]
    KAFKA[["Kafka topic\nonchain.outbox.command"]]
    CONSUMER(["Kafka Consumer\n(aggregateId로 remittance 조회 후 실행)"])

    TIMER --> ADP_IN
    OTHER_PROC -.INSERT.-> PG

    PORT_OUT1 --> ADP_OUT1 --> PG
    PORT_OUT2 --> ADP_OUT2 --> KAFKA
    ADP_OUT1 -.claim/save.-> PG
    KAFKA -.consume.-> CONSUMER

    classDef core fill:#2b3a55,stroke:#7fa8ff,color:#fff;
    classDef port fill:#3d2b55,stroke:#c792ea,color:#fff;
    classDef adapter fill:#1f3b2c,stroke:#4caf82,color:#fff;
    classDef ext fill:#3a2b2b,stroke:#e0916b,color:#fff;

    class SERVICE,DOMAIN,ADP_IN core;
    class PORT_IN,PORT_OUT1,PORT_OUT2 port;
    class ADP_OUT1,ADP_OUT2 adapter;
    class TIMER,OTHER_PROC,PG,KAFKA,CONSUMER ext;
```

## 읽는 법

- **육각형(`{{ }}`) 노드** = 포트(인터페이스). 코어가 바깥세상과 이야기하는 유일한 창구.
  코어는 `PublishOutboxCommandPort`가 Kafka인지, `OutboxCommandPersistencePort`가
  Postgres인지 전혀 모른다 — 그래서 화살표가 포트까지만 이어지고, 그 뒤 실제 기술
  (`ADP_OUT1`, `ADP_OUT2`)은 코어 바깥에 따로 그려져 있다.
- **왼쪽(인바운드)**: 시간이 트리거가 되어 코어를 "깨우는" 방향.
  `OutboxPollingScheduler` → `RelayOutboxCommandsUseCase` → `OutboxRelayService`.
- **오른쪽(아웃바운드)**: 코어가 필요해서 바깥으로 "요청하는" 방향.
  `OutboxRelayService` → `OutboxCommandPersistencePort`/`PublishOutboxCommandPort` →
  실제 JPA/Kafka 어댑터.
- **점선 화살표**는 이 애플리케이션이 직접 관여하지 않는 흐름이다.
  - `다른 프로세스 → Postgres`: `tmgr_blockchain_outbox`에 실제로 행을 넣는 주체는
    이 앱이 아니라 외부 프로세스.
  - `Kafka → Consumer`: 발행된 메시지를 실제로 소비해서 remittance를 조회/실행하는
    쪽도 이 앱 범위 밖.
- 코어(파란색)는 Postgres·Kafka 같은 구체 기술 이름을 코드 어디에도 갖고 있지 않다는
  것이 헥사고날 아키텍처의 핵심이고, 이 다이어그램에서 화살표가 포트에서 한 번
  끊기는 것으로 그 경계를 표현했다.
