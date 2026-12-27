#!/bin/sh
# Запускает сервер и трёх клиентов одновременно, сохраняет вывод в output.txt
set -e
make -s
tmp=$(mktemp -d)
./server 5555 > "$tmp/server.log" 2>&1 &
server=$!
trap 'kill $server 2>/dev/null || true; rm -rf "$tmp"' EXIT
sleep 0.5
pids=""
for name in alice bob carol; do
    python3 client.py $name 5555 > "$tmp/$name.log" &
    pids="$pids $!"
done
for p in $pids; do wait $p; done
kill -INT $server
wait $server
{
    for name in alice bob carol; do
        echo "=== Клиент $name ==="; cat "$tmp/$name.log"; echo
    done
    echo "=== Сервер ==="; cat "$tmp/server.log"
} > output.txt
cat output.txt
