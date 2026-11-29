-- A forwarded row needs an account id: it is the Kafka record key (null key = round-robin, breaks per-account order)
ALTER TABLE ingest.inbox
    ADD CONSTRAINT inbox_forwarded_account_chk CHECK (status NOT IN ('PENDING', 'PUBLISHED')
        OR (account_id IS NOT NULL AND account_id <> ''));
