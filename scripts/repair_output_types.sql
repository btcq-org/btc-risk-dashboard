-- Correct rows written before OP_RETURN outputs were classified and stored the
-- same way in RPC and BLK mode (#3), and placeholder text was kept out of the
-- address column (#8). Affects only rows that already exist; optional, but until
-- it runs, the counts below keep including them.
--
--   * utxos: "(nulldata <hex>)" and "???" are no addresses, set them to NULL;
--     OP_RETURN outputs indexed in BLK mode as "nonstandard" become "OP_RETURN".
--   * stats: move those outputs between the per-type counts and balances.
--   * address_status, address_stats: drop the rows of the placeholder "addresses".
--
-- Stop the indexer first, then run as the indexer role:
--   psql -X -v ON_ERROR_STOP=1 -h HOST -U indexer -d DB -f scripts/repair_output_types.sql
--
-- Everything is one transaction. It scans all of utxos and address_status, so
-- expect it to take a while on mainnet. Safe to run again. Afterwards, let
-- autovacuum (or VACUUM address_status, utxos) reclaim the freed space.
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

-- Holds off any writer the check above can't see. Reads are not blocked.
SET LOCAL lock_timeout = '30s';
LOCK TABLE utxos, address_status IN SHARE ROW EXCLUSIVE MODE;
SET LOCAL lock_timeout = 0;

-- Same rule as is_null_data() in indexer/utils.py: OP_RETURN, then only
-- complete data pushes or the small-number opcodes.
CREATE OR REPLACE FUNCTION pg_temp.is_null_data(script BYTEA) RETURNS BOOLEAN
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    len INT := length(script);
    i INT := 1;
    op INT;
    width INT;
    size BIGINT;
BEGIN
    IF len < 1 OR get_byte(script, 0) <> 106 THEN
        RETURN FALSE;
    END IF;
    WHILE i < len LOOP
        op := get_byte(script, i);
        i := i + 1;
        IF op > 96 THEN
            RETURN FALSE;
        ELSIF op <= 75 THEN
            size := op;
        ELSIF op <= 78 THEN
            width := 1 << (op - 76);
            IF i + width > len THEN
                RETURN FALSE;
            END IF;
            size := 0;
            FOR k IN REVERSE width - 1 .. 0 LOOP
                size := size * 256 + get_byte(script, i + k);
            END LOOP;
            i := i + width;
        ELSE
            size := 0;
        END IF;
        IF i + size > len THEN
            RETURN FALSE;
        END IF;
        i := i + size;
    END LOOP;
    RETURN TRUE;
END $$;

-- One pass over utxos. relabelled holds what moves from nonstandard to OP_RETURN.
CREATE TEMP TABLE relabelled ON COMMIT DROP AS
WITH wrong AS (
    SELECT txid, vout,
           script_pub_type = 'nonstandard'
               AND script_pub_key_hex LIKE '6a%'
               AND pg_temp.is_null_data(decode(script_pub_key_hex, 'hex')) AS relabel
    FROM utxos
    WHERE address = '???'
       OR address LIKE '(%'
       OR (script_pub_type = 'nonstandard' AND script_pub_key_hex LIKE '6a%')
), fixed AS (
    UPDATE utxos u
    SET address = CASE
            WHEN u.address = '???' OR u.address LIKE '(%' THEN NULL ELSE u.address
        END,
        script_pub_type = CASE WHEN w.relabel THEN 'OP_RETURN' ELSE u.script_pub_type END
    FROM wrong w
    WHERE u.txid = w.txid AND u.vout = w.vout
    RETURNING w.relabel, u.value_sat
)
SELECT COUNT(*) AS outputs, COALESCE(SUM(value_sat), 0)::BIGINT AS value_sat
FROM fixed WHERE relabel;

INSERT INTO stats (key, value)
SELECT 'OP_RETURN_count', outputs FROM relabelled WHERE outputs > 0
UNION ALL
SELECT 'OP_RETURN_balance_sat', value_sat FROM relabelled WHERE outputs > 0
ON CONFLICT (key) DO UPDATE SET value = stats.value + EXCLUDED.value;
UPDATE stats SET value = value - outputs FROM relabelled WHERE key = 'nonstandard_count';
UPDATE stats SET value = value - value_sat FROM relabelled WHERE key = 'nonstandard_balance_sat';

DELETE FROM address_status WHERE address = '???' OR address LIKE '(%';

-- Rebuilt rather than updated: a type can have no addresses left.
DELETE FROM address_stats;
INSERT INTO address_stats (script_pub_type, reused_sat, total_sat, reused_count, count)
SELECT
    script_pub_type,
    SUM(CASE WHEN reused THEN balance_sat ELSE 0 END),
    SUM(balance_sat),
    COUNT(*) FILTER (WHERE reused),
    COUNT(*)
FROM address_status
GROUP BY script_pub_type;

SELECT outputs AS outputs_relabelled_op_return FROM relabelled;

COMMIT;
