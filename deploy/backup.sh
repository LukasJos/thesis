#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
BACKUP_ROOT="${BACKUP_ROOT:-${REPO_ROOT}/backups}"
RETENTION_DAYS="${RETENTION_DAYS:-14}"
TIMESTAMP="$(date -u +%Y%m%d_%H%M%S)"
TARGET_DIR="${BACKUP_ROOT}/${TIMESTAMP}"

COMPOSE_FILES=(
  -f "${SCRIPT_DIR}/docker-compose.yml"
  -f "${SCRIPT_DIR}/docker-compose.prod.yml"
)

if [[ -f "${REPO_ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/.env"
  set +a
  COMPOSE_FILES=(--env-file "${REPO_ROOT}/.env" "${COMPOSE_FILES[@]}")
fi

POSTGRES_USER="${POSTGRES_USER:-pm_user}"
POSTGRES_DB="${POSTGRES_DB:-pm_platform}"

mkdir -p "${TARGET_DIR}"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Backing up PostgreSQL (${POSTGRES_DB})..."
docker compose "${COMPOSE_FILES[@]}" exec -T postgres \
  pg_dump -U "${POSTGRES_USER}" -d "${POSTGRES_DB}" --no-owner --no-privileges \
  | gzip -c > "${TARGET_DIR}/postgres_${POSTGRES_DB}.sql.gz"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Archiving config/..."
tar -czf "${TARGET_DIR}/config.tar.gz" -C "${REPO_ROOT}" config

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Pruning backups older than ${RETENTION_DAYS} days..."
find "${BACKUP_ROOT}" -mindepth 1 -maxdepth 1 -type d -mtime +"${RETENTION_DAYS}" -exec rm -rf {} +

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Backup completed: ${TARGET_DIR}"
