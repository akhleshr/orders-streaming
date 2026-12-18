#!/usr/bin/env bash
# Creates the key pair for the Snowflake connector's service user.
# keys/ is in .gitignore: the private key never goes to Git.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p keys
if [ -f keys/rsa_key.p8 ]; then
  echo "keys/rsa_key.p8 already exists, keeping it."
else
  openssl genrsa 2048 2>/dev/null | openssl pkcs8 -topk8 -inform PEM -out keys/rsa_key.p8 -nocrypt
  openssl rsa -in keys/rsa_key.p8 -pubout -out keys/rsa_key.pub 2>/dev/null
  chmod 600 keys/rsa_key.p8
  echo "Created keys/rsa_key.p8 (private) and keys/rsa_key.pub (public)."
fi
echo
echo "Paste this into step 6 of snowflake/00_setup.sql:"
echo
grep -v -- '-----' keys/rsa_key.pub | tr -d '\n'
echo
