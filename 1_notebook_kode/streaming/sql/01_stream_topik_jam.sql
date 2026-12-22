CREATE SCHEMA IF NOT EXISTS mart;
CREATE TABLE IF NOT EXISTS mart.stream_topik_jam (
    window_start timestamp,
    window_end   timestamp,
    topik_label  text,
    n_komentar   integer
);
