CREATE TABLE message_action_pi_takeover (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    action_id BIGINT UNSIGNED NOT NULL,
    previous_version DATETIME(6) NOT NULL,
    source_sha256 CHAR(64) NOT NULL,
    evidence JSON NOT NULL,
    recorded_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX (action_id),
    FOREIGN KEY (action_id) REFERENCES message_action(id)
) ENGINE=InnoDB;
