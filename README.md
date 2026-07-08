# outbox-kafka-hexagonal

헥사고날 아키텍처 + 트랜잭셔널 아웃박스 패턴으로 만든 간단한 Kafka 이벤트 발행 예제 (Kotlin + Spring Boot).

## 핵심 개념

주문(Order)을 생성하면:

1. `OrderService` (애플리케이션 서비스)가 하나의 `@Transactional` 안에서
   - `orders` 테이블에 주문 저장
   - `outbox_events` 테이블에 이벤트 저장
   을 함께 수행합니다. (Kafka 호출 없음! 이 시점엔 DB 트랜잭션만 존재)
2. 별도의 `OutboxRelayScheduler`가 3초마다 `outbox_events`의 `PENDING` 행을 읽어
   실제로 Kafka에 발행하고, 성공하면 `SENT`로 상태를 바꿉니다.

이렇게 "DB에 저장(신뢰성 확보)"과 "실제 Kafka 전송(비동기 릴레이)"을 분리하는 것이
트랜잭셔널 아웃박스 패턴의 핵심입니다. 애플리케이션 서비스는 `PublishEventPort`라는
인터페이스만 알고, 그 뒤에서 DB에 쓰는지 Kafka에 쓰는지는 전혀 모릅니다.

## 패키지 구조 (헥사고날)

```
domain/                          도메인 모델 (Order, OrderCreatedEvent) - 프레임워크 의존 없음
application/
  port/incoming/                 인바운드 포트 (유스케이스 인터페이스)
  port/outgoing/                 아웃바운드 포트 (SaveOrderPort, PublishEventPort)
  service/                       유스케이스 구현체 (OrderService)
adapter/
  incoming/web/                  REST 컨트롤러
  outgoing/persistence/          JPA 엔티티/리포지토리 (Order, Outbox 둘 다)
  outgoing/event/                PublishEventPort 구현체 - outbox 테이블에 저장만 함
  outgoing/kafka/                실제 Kafka 발행 (토픽 설정 + 스케줄러 릴레이)
config/                          Jackson 등 공통 설정
```

## 실행 방법

### 1. Kafka 로컬 실행

Docker가 설치되어 있다면:

```bash
docker compose up -d
```

- Kafka: `localhost:9092`
- Kafka UI (토픽/메시지 확인용): http://localhost:8081

### 2. Gradle Wrapper 준비 (최초 1회)

이 프로젝트에는 `gradlew` 바이너리가 포함되어 있지 않습니다. 로컬에 Gradle이 설치되어 있다면:

```bash
gradle wrapper --gradle-version 8.10
```

또는 Gradle 없이 IntelliJ에서 이 폴더를 열면 자동으로 wrapper를 생성해줍니다.

### 3. 애플리케이션 실행

```bash
./gradlew bootRun
```

기본 포트는 `8080`, DB는 인메모리 H2 (`jdbc:h2:mem:outboxdb`) 라서 별도 DB 설치가 필요 없습니다.
H2 콘솔: http://localhost:8080/h2-console (JDBC URL: `jdbc:h2:mem:outboxdb`, user: `sa`, password: 없음)

### 4. 주문 생성 (아웃박스에 저장 + 릴레이가 Kafka로 발행)

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"productName": "키보드", "quantity": 2, "price": 55000}'
```

응답 예:
```json
{ "orderId": "3f29b1de-2222-4444-8888-abcdef123456" }
```

### 5. 확인

- H2 콘솔에서 `select * from outbox_events;` 실행 → 처음엔 `status = PENDING`, 3초 이내 `SENT`로 바뀌는 것을 확인
- Kafka UI(http://localhost:8081)에서 `order.created` 토픽에 메시지가 들어온 것을 확인
- 애플리케이션 로그에서 `이벤트 발행 성공` 로그 확인

### Kafka 없이 동작만 확인하고 싶다면

Kafka가 안 떠 있어도 주문 생성 API 자체는 정상 동작합니다 (`orders`, `outbox_events` 저장까지는 성공).
다만 `OutboxRelayScheduler`가 Kafka 전송을 시도하다 실패하고, 로그에 재시도 경고가 쌓이고
`retryCount`가 올라가다 5회 실패 시 `FAILED` 상태로 바뀝니다. 이 재시도 동작 자체가
아웃박스 패턴이 주는 안정성을 보여주는 부분입니다.

## 확장 아이디어

- 폴링 대신 Debezium CDC로 outbox 테이블 변경 감지 → Kafka Connect로 발행 (폴링 부하 제거)
- `outbox_events`에 처리된 지 오래된 `SENT` 행을 주기적으로 삭제하는 클린업 배치 추가
- Kafka Consumer 쪽도 동일하게 헥사고날로 구성 (inbound adapter로 Kafka Listener 추가)
