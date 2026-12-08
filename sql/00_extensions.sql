DO $$
BEGIN
    IF current_setting('server_version_num')::integer / 10000 <> 18 THEN
        RAISE EXCEPTION 'Expected PostgreSQL 18, got %', current_setting('server_version');
    END IF;
END
$$;

CREATE EXTENSION IF NOT EXISTS btree_gist;
