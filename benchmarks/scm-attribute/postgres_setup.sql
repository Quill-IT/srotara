CREATE SCHEMA IF NOT EXISTS srotara_scm;

CREATE TABLE IF NOT EXISTS srotara_scm.time_member (
    week_id text PRIMARY KEY,
    fiscal_year_code text NOT NULL,
    start_date date NOT NULL,
    end_date date NOT NULL,
    CHECK (end_date = start_date + 6)
);

CREATE TABLE IF NOT EXISTS srotara_scm.item_member (
    item_id bigint PRIMARY KEY,
    item_code text NOT NULL,
    class_code text NOT NULL,
    assortment_rank bigint NOT NULL
);

INSERT INTO srotara_scm.time_member (
    week_id,
    fiscal_year_code,
    start_date,
    end_date
)
SELECT
    'WEEK-' || to_char(week_start, 'IYYY-IW'),
    'FY-' || to_char(week_start, 'YYYY'),
    week_start::date,
    (week_start + interval '6 days')::date
FROM generate_series(
    date '2020-01-06',
    date '2029-12-31',
    interval '7 days'
) AS weeks(week_start)
ON CONFLICT (week_id) DO NOTHING;

CREATE INDEX IF NOT EXISTS time_member_fiscal_year_idx
    ON srotara_scm.time_member (fiscal_year_code, week_id);
CREATE INDEX IF NOT EXISTS time_member_start_date_idx
    ON srotara_scm.time_member (start_date, week_id);
CREATE INDEX IF NOT EXISTS time_member_end_date_idx
    ON srotara_scm.time_member (end_date, week_id);
