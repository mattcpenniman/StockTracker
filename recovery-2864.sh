#!/bin/bash
# Run as operator on .79. Append-only dated backups. Keep >=30 daily copies;
# no automated expiry. An isolated scratch container tests each new dump.
set -euo pipefail
umask 077
root=$HOME/backups/market-history
mkdir -p "$root"
cd "$(mktemp -d "$root/$(date -u +%Y%m%dT%H%M%SZ).XXXXXX")"
date -u > recovery-point
remote(){ ssh -o BatchMode=yes -o StrictHostKeyChecking=yes 192.168.1.80 "$@"; }
remote 'docker exec stock-tracker-postgres sh -ec '\''pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc --no-acl --no-owner'\''' > postgres.dump
remote 'cd market-history && tar cf - cold-2826.gz cold-2826.sqlite sp500.txt' | tar xf - cold-2826.gz cold-2826.sqlite sp500.txt
for name in daily history; do
remote "cd market-history && python3 - $name" > "$name.sqlite" <<'PY'
import sqlite3, tempfile, shutil, sys
with tempfile.TemporaryDirectory() as d:
    p=d+'/copy'
    sqlite3.connect(f'file:{sys.argv[1]}.sqlite?mode=ro',uri=True).backup(sqlite3.connect(p))
    with open(p,'rb') as f: shutil.copyfileobj(f,sys.stdout.buffer)
PY
done
echo 'f3b7790d996e7d572753198a3e8709fa103a969ef86ee7210496a1d781ab4783  cold-2826.gz' | sha256sum -c -
sha256sum postgres.dump cold* daily.sqlite history.sqlite sp500.txt > SHA256SUMS
sha256sum -c SHA256SUMS
SECONDS=0
python3 - <<'PY'
import gzip,json,sqlite3
symbols={s.strip() for s in open('sp500.txt') if s.strip() and not s.startswith('#')}
if not 450<=len(symbols)<=600: raise ValueError('inventory')
for name in ('daily','history','cold-2826'):
    db=sqlite3.connect(f'file:{name}.sqlite?mode=ro',uri=True)
    if db.execute('pragma integrity_check').fetchall()!=[('ok',)]: raise ValueError(name)
    if name=='history':
        rows=db.execute("select count(*),count(distinct symbol),min(stamp),max(stamp) from bars where feed='sip'").fetchone()
        if rows[1]<450: raise ValueError('short SIP restore')
        print('inventory',len(symbols),'history',rows)
    if name=='daily':
        print(db.execute('select count(*),min(stamp),max(stamp) from raw_sip_daily').fetchone())
with gzip.open('cold-2826.gz') as f:
    n=0
    for line in f:
        row=json.loads(line)
        if db.execute('select * from archived where symbol=? and feed=? and stamp=?',row[:3]).fetchone()!=tuple(row): raise ValueError('archive mismatch')
        n+=1
    if n!=66018 or db.execute('select count(*) from archived').fetchone()!=(n,): raise ValueError(n)
    print(n)
PY
cid=$(docker run -d --network none --cpus 2 --memory 2g -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16-alpine)
trap 'docker rm -fv "$cid" >/dev/null' EXIT
for i in {1..45}; do docker exec "$cid" pg_isready -h localhost -U postgres >/dev/null && break; sleep 1; done
docker exec -i "$cid" pg_restore --exit-on-error --no-owner --no-acl -U postgres -d postgres < postgres.dump
query='select timeframe,count(*),min(bar_time),max(bar_time) from stock_bars group by timeframe order by timeframe; select adjustment_modes,count(*) from market_data_basis group by adjustment_modes order by 1;'
echo "$query" | docker exec -i "$cid" psql -v ON_ERROR_STOP=1 -AtU postgres > restored
echo "$query" | remote 'docker exec -i stock-tracker-postgres sh -ec '\''psql -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d "$POSTGRES_DB"'\''' > source
diff source restored
cat restored
echo "restore_seconds=$SECONDS" | tee VERIFIED
