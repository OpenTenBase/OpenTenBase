-- Copyright (C) 2026 OpenTenBase Authors. All rights reserved.
-- SPDX-License-Identifier: BSD-3-Clause

-- ANALYZE must not be followed by a replay of the same session's inserts.
CREATE TABLE analyze_stats_test(id int PRIMARY KEY) WITH (autovacuum_enabled = false)
  DISTRIBUTE BY SHARD (id);
INSERT INTO analyze_stats_test SELECT generate_series(1, 1000);
ANALYZE analyze_stats_test;

-- End the writing session so its pending table counts are sent.
\c -

-- Check each DN against its own shard.  The collector is asynchronous.
DO $$
DECLARE
  dn name;
  counts_ok bool;
BEGIN
  FOR dn IN SELECT node_name FROM pgxc_node WHERE node_type = 'D' LOOP
    FOR i IN 1..50 LOOP
      EXECUTE format('EXECUTE DIRECT ON (%I) %L', dn, $query$
        SELECT n_tup_ins = (SELECT count(*) FROM analyze_stats_test)
               AND n_live_tup = n_tup_ins AND n_mod_since_analyze = 0
          FROM pg_stat_user_tables WHERE relname = 'analyze_stats_test'
      $query$) INTO counts_ok;
      EXIT WHEN counts_ok;
      PERFORM pg_sleep(0.1);
      EXECUTE format('EXECUTE DIRECT ON (%I) %L', dn,
                     'SELECT pg_stat_clear_snapshot()');
    END LOOP;
    IF counts_ok IS NOT TRUE THEN
      RAISE EXCEPTION 'unexpected table statistics after ANALYZE on %', dn;
    END IF;
  END LOOP;
  IF NOT FOUND THEN
    RAISE EXCEPTION 'no data nodes found';
  END IF;
END;
$$;

DROP TABLE analyze_stats_test;
