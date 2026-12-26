-- Rebuild address balances from utxos, then the totals derived from them.
--
-- For databases with wrong (for example negative) balances in address_status:
-- before the fix for #25, indexer/address.py skipped addresses the indexer had
-- already created, so their earlier balance was never added.
--
-- Stop the indexer first, then run as the indexer role:
--   psql -X -v ON_ERROR_STOP=1 -h HOST -U indexer -d DB -f scripts/repair_balances.sql
--
-- Everything is one transaction: if a check fails, nothing is changed. It scans
-- all of utxos, so expect it to take a while on mainnet. Safe to run again.
-- The lock, upsert and zeroing are the same as in
-- calculate_addresses_from_utxos() (indexer/address.py); keep the two in step.
BEGIN;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_stat_activity
        WHERE datname = current_database()
          AND application_name = 'btcq-indexer'
          AND pid <> pg_backend_pid()
    ) THEN
        RAISE EXCEPTION 'the indexer is connected to this database; stop it and run this again';
    END IF;
END $$;

-- Holds off any writer the check above can't see (an older indexer, or one that
-- starts now), so no block is lost between reading the sums and writing them.
-- Reads are not blocked.
SET LOCAL lock_timeout = '30s';
LOCK TABLE utxos, address_status IN SHARE ROW EXCLUSIVE MODE;
SET LOCAL lock_timeout = 0;

-- Balances from unspent outputs. Rows that are already right are not rewritten.
INSERT INTO address_status (
    address, script_pub_type, reused, created_block, created_block_timestamp, balance_sat
)
SELECT
    address,
    MAX(script_pub_type),
    FALSE,
    MIN(created_block),
    COALESCE(MIN(created_block_timestamp), 0),
    SUM(CASE WHEN NOT spent THEN value_sat ELSE 0 END)
FROM utxos
WHERE address IS NOT NULL AND address <> ''
GROUP BY address
ON CONFLICT (address) DO UPDATE SET
    balance_sat = EXCLUDED.balance_sat,
    created_block = LEAST(address_status.created_block, EXCLUDED.created_block),
    created_block_timestamp = CASE
        WHEN EXCLUDED.created_block < address_status.created_block
          OR (EXCLUDED.created_block = address_status.created_block
              AND address_status.created_block_timestamp = 0)
        THEN EXCLUDED.created_block_timestamp
        ELSE address_status.created_block_timestamp
    END
WHERE address_status.balance_sat <> EXCLUDED.balance_sat
   OR EXCLUDED.created_block < address_status.created_block
   OR (EXCLUDED.created_block = address_status.created_block
       AND address_status.created_block_timestamp = 0
       AND EXCLUDED.created_block_timestamp <> 0);

-- Addresses with no unspent output left have no row above.
UPDATE address_status a
SET balance_sat = 0
WHERE a.balance_sat <> 0
  AND NOT EXISTS (
      SELECT 1 FROM utxos u WHERE u.address = a.address AND NOT u.spent
  );

-- Totals per script type (/address/stats), as in calculate_address_stats().
INSERT INTO address_stats (script_pub_type, reused_sat, total_sat, reused_count, count)
SELECT
    script_pub_type,
    SUM(CASE WHEN reused THEN balance_sat ELSE 0 END),
    SUM(balance_sat),
    COUNT(*) FILTER (WHERE reused),
    COUNT(*)
FROM address_status
GROUP BY script_pub_type
ON CONFLICT (script_pub_type) DO UPDATE SET
    reused_sat = EXCLUDED.reused_sat,
    total_sat = EXCLUDED.total_sat,
    reused_count = EXCLUDED.reused_count,
    count = EXCLUDED.count;

DO $$
DECLARE
    negative BIGINT;
    balances NUMERIC;
    unspent NUMERIC;
BEGIN
    -- Only exists once indexer/address.py has run.
    IF to_regclass('address_global_stats') IS NOT NULL THEN
        UPDATE address_global_stats SET
            biggest_balance = (SELECT MAX(balance_sat) FROM address_status WHERE balance_sat > 0),
            oldest_address = (SELECT MIN(created_block) FROM address_status);
    END IF;

    SELECT COUNT(*) FILTER (WHERE balance_sat < 0), COALESCE(SUM(balance_sat), 0)
    INTO negative, balances FROM address_status;
    SELECT COALESCE(SUM(value_sat), 0) INTO unspent
    FROM utxos WHERE NOT spent AND address IS NOT NULL AND address <> '';
    IF negative > 0 OR balances <> unspent THEN
        RAISE EXCEPTION 'repair rolled back: % negative balances; balances add up to % sat, unspent outputs to % sat',
            negative, balances, unspent;
    END IF;
    RAISE NOTICE 'balances match unspent outputs: % sat', balances;
END $$;

COMMIT;
