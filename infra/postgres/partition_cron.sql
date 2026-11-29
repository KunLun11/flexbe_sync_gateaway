-- Плановое обслуживание партиций аналитики (SPEC §7.3).
--
-- Разовая установка функций:
--   docker compose exec -T postgres psql -U flexbe -d flexbe \
--       < infra/postgres/partition_cron.sql
-- Запуск вручную:
--   docker compose exec -T postgres psql -U flexbe -d flexbe \
--       -c "SELECT analytics.ensure_analytics_partitions(2);"
--   docker compose exec -T postgres psql -U flexbe -d flexbe \
--       -c "SELECT analytics.drop_old_analytics_partitions(30);"
--
-- Хостовый cron (ежедневно в 03:15):
--   15 3 * * * cd /path/to/repo && docker compose exec -T postgres \
--     psql -U flexbe -d flexbe -c "SELECT analytics.ensure_analytics_partitions(2);" \
--     && docker compose exec -T postgres psql -U flexbe -d flexbe \
--     -c "SELECT analytics.drop_old_analytics_partitions(30);"

CREATE OR REPLACE FUNCTION analytics.ensure_analytics_partitions(
    ahead_months int DEFAULT 2
) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    base date := date_trunc('month', now())::date;
    start_date date;
    end_date date;
    part_name text;
    offset int;
BEGIN
    FOR offset IN -1..ahead_months LOOP
        start_date := (base + (offset || ' months')::interval)::date;
        end_date := (start_date + interval '1 month')::date;
        part_name := 'sync_events_' || to_char(start_date, 'YYYY_MM');

        IF NOT EXISTS (
            SELECT 1
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'analytics' AND c.relname = part_name
        ) THEN
            EXECUTE format(
                'CREATE TABLE analytics.%I PARTITION OF analytics.sync_events '
                'FOR VALUES FROM (%L) TO (%L)',
                part_name, start_date, end_date
            );
            RAISE NOTICE 'created partition %', part_name;
        END IF;
    END LOOP;
END;
$$;

CREATE OR REPLACE FUNCTION analytics.drop_old_analytics_partitions(
    retention_days int DEFAULT 30
) RETURNS void
LANGUAGE plpgsql AS $$
DECLARE
    cutoff date := date_trunc('month', now() - (retention_days || ' days')::interval)::date;
    part record;
    part_month date;
BEGIN
    FOR part IN
        SELECT c.relname
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'analytics'
          AND c.relname LIKE 'sync_events\_%' ESCAPE '\'
          AND c.relname ~ '^sync_events_[0-9]{4}_[0-9]{2}$'
    LOOP
        part_month := to_date(substring(part.relname from 13), 'YYYY_MM');
        IF part_month < cutoff THEN
            EXECUTE format('DROP TABLE IF EXISTS analytics.%I', part.relname);
            RAISE NOTICE 'dropped partition %', part.relname;
        END IF;
    END LOOP;
END;
$$;

COMMENT ON FUNCTION analytics.ensure_analytics_partitions(int)
    IS 'Идемпотентно создаёт месячные партиции sync_events от прошлого месяца на ahead_months вперёд.';
COMMENT ON FUNCTION analytics.drop_old_analytics_partitions(int)
    IS 'Удаляет партиции sync_events старше retention_days (по месяцу начала партиции).';
