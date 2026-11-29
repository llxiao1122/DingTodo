CREATE TABLE message_action_telegram_decision (
    telegram_update_id BIGINT NOT NULL PRIMARY KEY,
    action_id BIGINT NOT NULL,
    telegram_user_id BIGINT NOT NULL,
    telegram_reply_message_id BIGINT NOT NULL,
    decision ENUM('create','ignore','defer') NOT NULL,
    note VARCHAR(500) NOT NULL,
    source_sha256 CHAR(64) NOT NULL,
    recorded_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    applied_at TIMESTAMP(6) NULL DEFAULT NULL,
    INDEX idx_telegram_decision_action (action_id, recorded_at)
) ENGINE=InnoDB;
