# BTC risk dashboard: indexer and API

- **Indexer** (`indexer/main.py`): reads blocks from a Bitcoin Core node and keeps the unspent outputs, the
  addresses and the statistics in PostgreSQL (TimescaleDB).
- **API** (`indexer/api.py`): serves them over HTTP, read-only.

## Setup

Needs Docker with Compose, and Python 3.10 or newer.

1. Copy `.env.example` to `.env` and set `NETWORK`, `POSTGRES_PASSWORD`, `DB_PASS` and `API_DB_PASS`
   (see [Database roles](#database-roles-docker-compose)), and the
   [Bitcoin RPC credentials](#bitcoin-rpc-credentials).

   `NETWORK` is `mainnet`, `testnet` (testnet3), `testnet4`, `signet` or `regtest`. For development, use
   `testnet4`: Bitcoin Core 30.2 estimates about 22 GB for its blocks, 240 GB for testnet and 810 GB for mainnet.

2. Start the node and the database. Node data goes to `~/data-bitcoin`. RPC is on port 18332 and P2P on 18333,
   whatever the network.

   ```bash
   docker compose up -d
   ```

3. Install the Python dependencies:

   ```bash
   python3 -m venv .venv      # on Debian/Ubuntu, needs the python3-venv package
   .venv/bin/pip install -r requirements.txt
   ```

4. Run the indexer. Python doesn't read `.env` by itself, so load it into the shell first:

   ```bash
   set -a; . ./.env; set +a
   BLOCK_SOURCE=rpc .venv/bin/python -m indexer.main
   ```

   It creates the schema, catches up with the node and then follows new blocks. It stops at the start if the node
   is on another network than `NETWORK`. Use one database per network.

   Older versions stored mainnet addresses in test-network databases. The indexer refuses to continue those:
   delete their data with `.venv/bin/python -m indexer.cmd.nuke` and index again.

5. Run the API, in another shell with `.env` loaded the same way:

   ```bash
   .venv/bin/uvicorn indexer.api:app --host 127.0.0.1 --port 8000
   ```

   The endpoints are listed at <http://127.0.0.1:8000/docs>. For a public deployment, put it behind a proxy:
   see `deploy/nginx.conf.example`.

All settings are described in `.env.example`.

### Reading blocks from files (faster)

With `BLOCK_SOURCE=blk`, the default when it isn't set, the indexer catches up from the node's `blk*.dat` files
and uses RPC only for the block hashes. The files are looked up in the blocks directory of `NETWORK` in
`BITCOIN_DIR` (default `~/data-bitcoin`), or in `BLOCKS_DIR` if that is set. The user running the indexer must be
able to read them.

With `plyvel` (in `requirements.txt`) and Bitcoin Core's block index, the indexer seeks directly to each block.
Without them it scans the files for every block, which is very slow, and logs `height N not in blk….dat, trying
next file`. A running node locks the index, so give the indexer a copy:

```bash
docker compose stop bitcoin
cp -r ~/data-bitcoin/blocks/index ~/block-index      # testnet4: ~/data-bitcoin/testnet4/blocks/index
docker compose start bitcoin
export BLOCK_INDEX_DIR=~/block-index
```

### Starting from a UTXO dump

`IS_UTXO=1 python -m indexer.main` fills `utxos` from `./data/utxo.csv` instead of processing blocks. The height of
the dump is fixed in the code (`main()` in `indexer/main.py`). Every line is `txid:vout`, coinbase flag, height,
amount in satoshis, script and address; the address may be empty. Run `python -m indexer.address` afterwards: it
fills in the address balances that `/search` and `/address` need. A database indexed from the first block doesn't
need this step.

## Tests and lint

CI (`.github/workflows/ci.yml`) runs these on every pull request and every push to `main`:

```bash
pip install -r requirements.txt ruff==0.17.6
ruff check .
ruff format --check .
python -m compileall -q indexer scripts
pytest                      # unit tests only; no bitcoind or Postgres needed
```

Tests that need a live bitcoind or blk*.dat files are marked `integration` and skipped by default. Run them with:

```bash
BLOCKS_DIR=/path/to/blocks pytest -m integration
```

## Bitcoin RPC credentials

There are no default credentials. `docker compose` refuses to start without `RPC_AUTH`, and the indexer without
`RPC_USER` and `RPC_PASSWORD`. This prints all three, with a random password; put them in `.env` in place of the
empty ones:

```bash
python3 - <<'EOF'
import hashlib, hmac, secrets
user, password, salt = "indexer", secrets.token_hex(32), secrets.token_hex(16)
digest = hmac.new(salt.encode(), password.encode(), hashlib.sha256).hexdigest()
print(f"RPC_USER={user}\nRPC_PASSWORD={password}\nRPC_AUTH='{user}:{salt}${digest}'")
EOF
```

`RPC_AUTH` has the format of Bitcoin Core's `share/rpcauth/rpcauth.py`. Then run `docker compose up -d bitcoin` to
restart the node with them.

RPC is published on `127.0.0.1:18332` only. Don't change that to `18332:18332`: Docker-published ports bypass
host firewalls such as `ufw`.

## Database roles (docker-compose)

Postgres is published on `127.0.0.1:5432` only. Don't change that to `5432:5432`: Docker-published
ports bypass host firewalls such as `ufw`.

There are no default passwords. Set `POSTGRES_PASSWORD`, `DB_PASS` and `API_DB_PASS` in `.env`
(for example `openssl rand -hex 32` each). `docker compose` refuses to start without them,
and so do the indexer and the API.

| Role       | Used by                         | Rights                                   |
|------------|---------------------------------|------------------------------------------|
| `postgres` | administration only             | superuser                                |
| `indexer`  | `indexer.main`, `indexer.address` (`DB_USER`/`DB_PASS`) | owns the schema, not a superuser |
| `api_ro`   | `indexer.api` (`API_DB_USER`/`API_DB_PASS`) | `SELECT` only, read-only transactions |

`db-init/01-roles.sh` creates these roles the first time the `pg` volume is initialised.

### Migrating an existing volume

A volume created before this change has `indexer` as its only superuser with the password `password`.
With `.env` filled in and the new image pulled:

```bash
docker compose up -d pg
# 1. Upgrade the TimescaleDB extension to the new image's version (must be the first command in the session).
docker compose exec pg psql -X -U indexer -d postgres -c "ALTER EXTENSION timescaledb UPDATE"
# 2. Create the admin superuser with POSTGRES_PASSWORD from .env.
docker compose exec pg sh -c 'echo "CREATE ROLE postgres WITH LOGIN SUPERUSER PASSWORD :'"'"'pw'"'"';" | psql -v ON_ERROR_STOP=1 -U indexer -d postgres -v pw="$POSTGRES_PASSWORD"'
# 3. Demote indexer, set the new DB_PASS, and create api_ro.
docker compose exec pg /docker-entrypoint-initdb.d/01-roles.sh
```

After step 3 the old `password` no longer works. If the old port was reachable from outside, also check
the database and the container for changes the indexer didn't make.

## Rebuilding address balances

`address_status.balance_sat` is a running total kept by the indexer. If balances are wrong (for example
negative, see issue #25), rebuild them from `utxos`. Stop the indexer, then run as the `indexer` role:

```bash
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U indexer -d postgres -f scripts/repair_balances.sql
```

It is one transaction: it refuses to run while the indexer is connected, and rolls back if the new balances
don't match the unspent outputs. The API can stay up, but may serve cached values for up to a couple of minutes.

After bootstrapping from a UTXO dump, `python -m indexer.address` fills in the balances. It also needs the
indexer stopped. It can be run again safely: the P2PK scan (`p2pk_status`) continues after the last block it
saved. The first run after upgrading from a version that didn't record this empties `p2pk_status` and scans
again from block 1, which also corrects balances that earlier runs counted more than once.

## Correcting the total supply

After every update of the totals, the indexer logs `WARNING: total_balance_sat is …` if there are more bitcoins
than can have been mined by that block. Then outputs are missing from `utxos`, or were never removed from it.

Older versions left out every output without an address when starting from a UTXO dump, above all the old P2PK
ones. `indexer.cmd.backfill_utxos` compares `utxos` with a snapshot from Bitcoin Core (version 28 or later) and
adds what is missing. Don't recalculate the totals before that: they would lose the missing outputs' value.

1. Stop the indexer, and leave it stopped until step 5. Look up its last block:

   ```sql
   SELECT block_height, block_hash FROM block_log ORDER BY block_height DESC LIMIT 1;
   ```

2. Take a snapshot of exactly that block. The node goes back to it for this and stops syncing meanwhile. The path
   is on the node's machine (in the container, with Docker). On mainnet the file is about 10 GB.

   ```bash
   bitcoin-cli -rpcclienttimeout=0 -named dumptxoutset path=/path/to/utxo.dat rollback=HEIGHT
   ```

3. Compare. This changes nothing, but its temporary tables need disk space on the database server: about 60 GB on
   mainnet. Check that it is free, because a full disk stops PostgreSQL.

   ```bash
   python -m indexer.cmd.backfill_utxos /path/to/utxo.dat
   ```

   It lists the missing outputs by type, outputs with a wrong amount, and outputs that aren't in the snapshot.
   Older versions stored about 8% of the amounts 1 satoshi too low, and kept the outputs of reorganized blocks.

4. Back up the database, then write. `--fix-existing` also corrects those amounts and deletes the outputs that
   aren't in the snapshot; without it, only missing outputs are added.

   ```bash
   python -m indexer.cmd.backfill_utxos /path/to/utxo.dat --apply --fix-existing
   ```

   It is one transaction, and rolls back if the new total isn't the expected one.

5. Recalculate the totals, then the [address balances](#rebuilding-address-balances), and start the indexer:

   ```bash
   IS_RECALC=1 python -m indexer.main
   psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U indexer -d postgres -f scripts/repair_balances.sql
   ```

To check the result before starting the indexer: this must be the `Snapshot total` that step 3 printed, in
satoshis. A snapshot has no outputs that Bitcoin Core treats as unspendable, so they are subtracted.

```sql
SELECT (SELECT value FROM stats WHERE key = 'total_balance_sat')
     - COALESCE(SUM(value_sat) FILTER (
           WHERE script_pub_key_hex LIKE '6a%' OR length(script_pub_key_hex) > 20000), 0)
FROM utxos;
```

## Correcting old OP_RETURN and placeholder rows

Older versions stored OP_RETURN outputs as `nonstandard` in BLK mode, and stored placeholder text such as
`(nulldata …)` or `???` as the address of outputs that have none. Newly indexed blocks are right; to correct
existing rows, the statistics and the address counts, stop the indexer, then run as the `indexer` role:

```bash
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U indexer -d postgres -f scripts/repair_output_types.sql
```

It is one transaction, scans all of `utxos` and `address_status`, and can be run again safely.

## Kubernetes: testnet4 node on MicroK8s

These manifests run only the node. Install MicroK8s and the tools:

```bash
sudo apt update && sudo apt upgrade -y

sudo snap install microk8s --classic --channel=1.28/stable

sudo microk8s enable dns hostpath-storage  metrics-server

# get config
sudo microk8s config > ./.kube/config

# bashrc
vim .bashrc
```

Bashrc config here:

```bash
# Config for K9s
export KUBECONFIG=~/.kube/config
# Use nano instead of vi as default editor
export KUBE_EDITOR="vim"
# Autocomplete kubectl
source <(microk8s kubectl completion bash)
```

```bash
source .bashrc

sudo snap install kubectl --classic

# k9s
wget https://github.com/derailed/k9s/releases/download/v0.27.3/k9s_Linux_amd64.tar.gz

tar -xvzf k9s_Linux_amd64.tar.gz

sudo mv k9s /bin

rm LICENSE README.md k9s_Linux_amd64.tar.gz
```

Create the RPC credentials as a Secret (don't commit them):

```bash
kubectl create secret generic bitcoind-rpc \
  --from-literal=rpcuser=indexer \
  --from-literal=rpcpassword="$(openssl rand -hex 32)"
```

Create the storage class, the volume, the node and its RPC service:

```bash
cd kubernetes
kubectl apply -f bitcoin-sc.yaml

kubectl patch storageclass microk8s-hostpath -p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"false"}}}'
kubectl patch storageclass nvme-hostpath -p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'

kubectl apply -f bitcoin-pvc.yaml
kubectl apply -f bitcoind-testnet.yaml
kubectl apply -f bitcoin-service.yaml
```

RPC is reachable only from inside the cluster (from the pod network `10.1.0.0/16`, the MicroK8s default; see
`-rpcallowip` in `bitcoind-testnet.yaml`). To index from the host, forward it to localhost:

```bash
kubectl port-forward svc/bitcoind-rpc 18332:18332
```

and run the indexer with `NETWORK=testnet4`, `BLOCK_SOURCE=rpc`, and the Secret's values as `RPC_USER` and
`RPC_PASSWORD`.
