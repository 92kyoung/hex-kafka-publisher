-- 아웃박스 릴레이 스케줄러 동작 확인용 테스트 데이터
-- 실행 후 poll-interval안에 status가 PENDING -> PROCESSING -> DONE 으로 바뀌는지 확인한다.
-- aggregate_id + command_type 조합은 uq_outbox_command 유니크 제약이 있으므로 재실행 시 값을 바꿔야 한다.

-- 확인용 조회 (반복 실행하면서 status 변화를 지켜보면 됨) - 방금 삽입한 행만 골라서 보여준다
INSERT INTO tmgr_blockchain_outbox (aggregate_id, command_type) VALUES
    (gen_random_uuid()::text, 'MINT'),
    (gen_random_uuid()::text, 'MINT'),
    (gen_random_uuid()::text, 'MINT');
