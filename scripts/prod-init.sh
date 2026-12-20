#!/usr/bin/env bash
# Writes deploy/prod/.env (from .env.example) and deploy/prod/s3.json with
# fresh random secrets. Run once per machine; it never overwrites them.
#
#   scripts/prod-init.sh [domain]
set -euo pipefail
cd "$(dirname "$0")/../deploy/prod"

if [[ -e .env ]]; then
  echo "deploy/prod/.env already exists; not touching it." >&2
  exit 1
fi
secret() { openssl rand -hex 24; }

umask 077
cp .env.example .env.tmp
while grep -q '=GENERATED$' .env.tmp; do
  key=$(grep -m1 '=GENERATED$' .env.tmp | cut -d= -f1)
  sed -i.bak "s|^$key=GENERATED\$|$key=$(secret)|" .env.tmp
done
if [[ $# -ge 1 ]]; then
  sed -i.bak "s|^PRILL_DOMAIN=.*|PRILL_DOMAIN=$1|" .env.tmp
fi
rm -f .env.tmp.bak
mv .env.tmp .env

s3_secret=$(grep '^S3_SECRET_KEY=' .env | cut -d= -f2)
cat > s3.json <<JSON
{
  "identities": [
    {
      "name": "prill",
      "credentials": [{ "accessKey": "prill", "secretKey": "$s3_secret" }],
      "actions": ["Admin", "Read", "Write", "List", "Tagging"]
    }
  ]
}
JSON
# SeaweedFS reads it as another user.
chmod 644 s3.json

echo "Wrote deploy/prod/.env and deploy/prod/s3.json."
echo "The admin login is ADMIN_EMAIL / ADMIN_PASSWORD in deploy/prod/.env."
