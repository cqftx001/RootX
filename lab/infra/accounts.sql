-- The agent's MySQL identity. Column-level grants: titles, storage keys, upload ids, lease tokens, e-mails
-- and password hashes are not readable, and nothing is writable. Applied after Flyway created the tables.
CREATE USER IF NOT EXISTS 'rootcause_ro'@'%' IDENTIFIED BY 'rootcause_ro' WITH MAX_USER_CONNECTIONS 8;
REVOKE ALL PRIVILEGES, GRANT OPTION FROM 'rootcause_ro'@'%';
GRANT SELECT (id, author_id, status, published_at, deleted_at, next_dispatch_at)
    ON streamhub.video_info TO 'rootcause_ro'@'%';
GRANT SELECT (follower_id, followee_id, created_at) ON streamhub.user_follow TO 'rootcause_ro'@'%';
GRANT SELECT (user_id, follower_count, fanout_mode, upgrade_requested)
    ON streamhub.user_stat TO 'rootcause_ro'@'%';
GRANT SELECT ON performance_schema.events_statements_summary_by_digest TO 'rootcause_ro'@'%';
