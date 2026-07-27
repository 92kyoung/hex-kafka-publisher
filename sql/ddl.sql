-- 블록체인 트랜잭션 아웃박스 테이블
CREATE TABLE TMGR_BLOCKCHAIN_OUTBOX (
    id            BIGSERIAL PRIMARY KEY,
    aggregate_id  VARCHAR(64) NOT NULL,
    command_type  VARCHAR(32) NOT NULL,
    status        VARCHAR(16) NOT NULL DEFAULT 'PENDING',
    retry_count   INT NOT NULL DEFAULT 0,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at  TIMESTAMPTZ,
    CONSTRAINT uq_outbox_command
        UNIQUE (aggregate_id, command_type)
);