#!/bin/sh
# rc (RustFS CLI): bucket lake, pii và một access key + policy cho mỗi vai trò
set -eu

rc alias set rustfs "$RUSTFS_ENDPOINT" "$RUSTFS_ACCESS_KEY" "$RUSTFS_SECRET_KEY" >/dev/null
until rc ping rustfs >/dev/null 2>&1; do sleep 2; done

rc bucket create --ignore-existing rustfs/lake
rc bucket create --ignore-existing rustfs/pii

create_user() {
  user=$1 secret=$2 policy=$3
  if rc admin user info rustfs "$user" >/dev/null 2>&1; then
    SECRET="$secret" rc admin user passwd rustfs "$user" --password-from-env SECRET >/dev/null
  else
    rc admin user add rustfs "$user" "$secret"
  fi
  rc admin policy rm rustfs "$policy" >/dev/null 2>&1 || true
  rc admin policy create rustfs "$policy" "/policies/$policy.json"
  rc admin policy attach rustfs "$policy" --user "$user"
}

create_user "$LAKE_ACCESS_KEY" "$LAKE_SECRET_KEY" lake-rw
create_user "$PII_ACCESS_KEY" "$PII_SECRET_KEY" pii-rw
