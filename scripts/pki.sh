#!/usr/bin/env bash
set -euo pipefail
if (( $# < 2 )); then
    echo "usage: $0 NEW_DIRECTORY node1.dmf.test [node2.dmf.test ...]" >&2
    exit 2
fi
dir=$1
shift
umask 077
mkdir -- "$dir"
cd -- "$dir"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc \
    -keyout ca.key -out ca.pem -subj /CN=DMF-Cluster-CA -days 365 \
    -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign
for name; do
    [[ $name =~ ^[a-z][a-z0-9-]*(\.[a-z][a-z0-9-]*)+$ ]] || exit 2
    mkdir -- "$name"
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc \
        -keyout "$name/node.key" -out "$name/node.csr" -subj "/CN=$name"
    openssl x509 -req -in "$name/node.csr" -CA ca.pem -CAkey ca.key -CAcreateserial \
        -out "$name/node.pem" -days 90 -extfile <(printf '%s\n' \
        'basicConstraints=critical,CA:FALSE' 'keyUsage=critical,digitalSignature' \
        'extendedKeyUsage=serverAuth,clientAuth' "subjectAltName=DNS:$name")
    cp ca.pem "$name/ca.pem"
    rm "$name/node.csr"
done
