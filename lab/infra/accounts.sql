-- The agent's MySQL identity. Column-level grants: titles, storage keys, upload ids, lease tokens, e-mails,
-- password hashes and the sampled statement text (it holds literals of any query, sign-in included) are not
-- readable, and nothing is writable. Applied after Flyway created the tables. A line with two slashes separates statements.
CREATE DATABASE IF NOT EXISTS rootcause
//
-- Owner of the procedures below. Nobody can sign in with it.
CREATE USER IF NOT EXISTS 'rootcause_explain'@'localhost' ACCOUNT LOCK
//
GRANT SELECT ON streamhub.* TO 'rootcause_explain'@'localhost'
//
GRANT SELECT ON performance_schema.events_statements_summary_by_digest TO 'rootcause_explain'@'localhost'
//
DROP PROCEDURE IF EXISTS rootcause.explain_digest
//
-- Explains the sample MySQL kept for a digest, without showing the sample. One row: plan is NULL when the
-- sample is not a complete SELECT (long samples are cut and end with "..."). No row: no such digest.
CREATE DEFINER = 'rootcause_explain'@'localhost' PROCEDURE rootcause.explain_digest(IN wanted VARCHAR(64))
    READS SQL DATA SQL SECURITY DEFINER
BEGIN
    DECLARE sample LONGTEXT;
    DECLARE found_rows INT DEFAULT 0;
    -- Errors quote the statement, and what is left in the session could be read afterwards.
    DECLARE EXIT HANDLER FOR SQLEXCEPTION
    BEGIN
        SET @rootcause_sql = NULL, @rootcause_plan = NULL;
        PREPARE rootcause_statement FROM 'DO 0';
        DEALLOCATE PREPARE rootcause_statement;
        SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'the sample cannot be explained';
    END;
    -- Version 2 repeats the statement and its conditions in other fields. The caller must not choose it.
    SET SESSION explain_json_format_version = 1;
    SELECT COUNT(*), MAX(query_sample_text) INTO found_rows, sample
        FROM performance_schema.events_statements_summary_by_digest
        WHERE schema_name = 'streamhub' AND digest = wanted;
    IF found_rows > 0 THEN
        IF sample IS NULL OR UPPER(LEFT(TRIM(sample), 6)) <> 'SELECT' OR RIGHT(TRIM(sample), 3) = '...' THEN
            SELECT NULL AS plan;
        ELSE
            SET @rootcause_plan = NULL;
            SET @rootcause_sql = CONCAT('EXPLAIN FORMAT=JSON INTO @rootcause_plan FOR SCHEMA streamhub ', sample);
            PREPARE rootcause_statement FROM @rootcause_sql;
            EXECUTE rootcause_statement;
            DEALLOCATE PREPARE rootcause_statement;
            SET @rootcause_sql = NULL;
            -- Conditions repeat the literals of the sample.
            SELECT REGEXP_REPLACE(@rootcause_plan, '("[a-z_]*condition[a-z_]*": )"([^"\\\\]|\\\\.)*"', '$1null') AS plan;
            SET @rootcause_plan = NULL;
        END IF;
    END IF;
END
//
DROP PROCEDURE IF EXISTS rootcause.latest_unsent_like
//
-- The latest like, or withdrawal of one, of this user that waits to be sent.
CREATE DEFINER = 'rootcause_explain'@'localhost' PROCEDURE rootcause.latest_unsent_like(
    IN video BIGINT, IN liker BIGINT)
    READS SQL DATA SQL SECURITY DEFINER
    SELECT delta, occurred_at FROM streamhub.interaction_like_compensation
    WHERE video_id = video AND user_id = liker ORDER BY occurred_at DESC LIMIT 1
//
GRANT EXECUTE ON PROCEDURE rootcause.latest_unsent_like TO 'rootcause_explain'@'localhost'
//
DROP PROCEDURE IF EXISTS rootcause.count_unsent_follows
//
-- How many events about this one pair were not sent yet, without a way to list the others.
CREATE DEFINER = 'rootcause_explain'@'localhost' PROCEDURE rootcause.count_unsent_follows(
    IN follower VARCHAR(20), IN followee VARCHAR(20))
    READS SQL DATA SQL SECURITY DEFINER
    SELECT COUNT(*) AS events FROM streamhub.user_event_outbox
    WHERE topic = 'user.follow' AND partition_key = follower AND payload->>'$.followeeId' = followee
//
GRANT EXECUTE ON PROCEDURE rootcause.count_unsent_follows TO 'rootcause_explain'@'localhost'
//
GRANT EXECUTE ON PROCEDURE rootcause.explain_digest TO 'rootcause_explain'@'localhost'
//
CREATE USER IF NOT EXISTS 'rootcause_ro'@'%' IDENTIFIED BY 'rootcause_ro' WITH MAX_USER_CONNECTIONS 8
//
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'rootcause_ro'@'%'
//
GRANT SELECT (id, author_id, status, published_at, deleted_at, next_dispatch_at)
    ON streamhub.video_info TO 'rootcause_ro'@'%'
//
GRANT SELECT (follower_id, followee_id, created_at) ON streamhub.user_follow TO 'rootcause_ro'@'%'
//
GRANT SELECT (user_id, follower_count, fanout_mode, upgrade_requested)
    ON streamhub.user_stat TO 'rootcause_ro'@'%'
//
GRANT SELECT (video_id, user_id, shard, status, event_at)
    ON streamhub.interaction_like_record TO 'rootcause_ro'@'%'
//
GRANT SELECT (video_id, like_count, like_updated_at)
    ON streamhub.interaction_video_counter TO 'rootcause_ro'@'%'
//
GRANT SELECT (video_id, occurred_at, next_attempt_at)
    ON streamhub.interaction_like_compensation TO 'rootcause_ro'@'%'
//
GRANT EXECUTE ON PROCEDURE rootcause.count_unsent_follows TO 'rootcause_ro'@'%'
//
GRANT EXECUTE ON PROCEDURE rootcause.latest_unsent_like TO 'rootcause_ro'@'%'
//
GRANT SELECT (schema_name, digest, digest_text, count_star, sum_timer_wait, max_timer_wait,
              sum_rows_examined, sum_rows_sent, first_seen)
    ON performance_schema.events_statements_summary_by_digest TO 'rootcause_ro'@'%'
//
GRANT EXECUTE ON PROCEDURE rootcause.explain_digest TO 'rootcause_ro'@'%'
//
-- What an operator would see of deployments and configuration changes. Only the lab writes it.
CREATE TABLE IF NOT EXISTS rootcause.change_log (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    changed_at DATETIME(3) NOT NULL,
    service VARCHAR(64) NOT NULL,
    kind VARCHAR(32) NOT NULL,
    summary VARCHAR(255) NOT NULL,
    INDEX idx_changed_at (changed_at)
)
//
GRANT SELECT ON rootcause.change_log TO 'rootcause_ro'@'%'
