-- Recompute address balances from the UTXO table. Run with the indexer stopped.
BEGIN;
UPDATE address_status a SET balance_sat = COALESCE(u.total, 0)
FROM (SELECT address, SUM(value_sat) AS total FROM utxos WHERE address IS NOT NULL AND address <> '' GROUP BY address) u
WHERE a.address = u.address;
UPDATE address_status SET balance_sat = 0
WHERE address NOT IN (SELECT DISTINCT address FROM utxos WHERE address IS NOT NULL AND address <> '');
SELECT COUNT(*) AS negative_after_repair FROM address_status WHERE balance_sat < 0;
COMMIT;
