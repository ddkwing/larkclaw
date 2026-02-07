#!/bin/bash
set -a
source .env
set +a
exec node scripts/bridge-webhook.mjs
