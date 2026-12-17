# Backups Reference

Create, inspect, restore, and cancel Weaviate backups.

## Create Backup
```bash
weaviate-cli create backup --backend s3 --backup_id my-backup --wait --json
weaviate-cli create backup --backend s3 --backup_id my-backup --include "Movies,Books" --wait --json
weaviate-cli create backup --backend gcs --backup_id my-backup --exclude "TempData" --cpu_for_backup 60 --json
weaviate-cli create backup --backend s3 --backup_id my-incremental-backup --incremental_base_backup_id my-backup --json
weaviate-cli create backup --backend s3 --backup_id my-backup --users_include "alice,bob" --roles_include "admin,viewer" --json
```

## Check Backup Status
```bash
weaviate-cli get backup --backend s3 --backup_id my-backup --json
```

## Check Restore Status
```bash
weaviate-cli get backup --backend s3 --backup_id my-backup --restore --json
```

## Restore Backup
```bash
weaviate-cli restore backup --backend s3 --backup_id my-backup --wait --json
weaviate-cli restore backup --backend s3 --backup_id my-backup --include "Movies" --wait --json
weaviate-cli restore backup --backend s3 --backup_id my-backup --override-alias --wait --json
weaviate-cli restore backup --backend s3 --backup_id my-backup --users_restore --roles_restore --wait --json
```

## Cancel Backup
```bash
weaviate-cli cancel backup --backend s3 --backup_id my-backup --json
```

## Options

**Create:**
- `--backend` -- s3, gcs, filesystem (default: s3)
- `--backup_id` -- Backup identifier (default: "test-backup")
- `--include` -- Comma-separated collections to include
- `--exclude` -- Comma-separated collections to exclude
- `--wait` -- Wait for completion
- `--cpu_for_backup` -- CPU percentage for backup (default: 40)
- `--incremental_base_backup_id` -- Backup ID of a previous backup to create an incremental backup from. Requires Weaviate 1.34+.
- `--users_include` -- Comma-separated users to include in the backup. Accepts `*` and `?` wildcards. If omitted, all users are included.
- `--roles_include` -- Comma-separated roles to include in the backup. Accepts `*` and `?` wildcards. If omitted, all roles are included.

**Restore:**
- `--backend`, `--backup_id` -- Same as create
- `--include`, `--exclude` -- Filter which collections to restore
- `--wait` -- Wait for completion
- `--users_restore` -- Restore all users contained in the backup
- `--roles_restore` -- Restore all roles contained in the backup
- `--override-alias` -- Override alias conflicts during restore. Use when the backup contains a collection with an alias that differs from the current cluster state (e.g., the backup had alias `Movies` pointing to `Movies_v1`, but the cluster now has `Movies` pointing to `Movies_v2`). Without this flag, the restore will fail due to the alias conflict.

## Prerequisites

1. Backup backend must be configured on the Weaviate cluster
2. Collections in `--include`/`--exclude` must exist
3. For restore: backup must exist and target collections must not already exist (unless overwriting)

## Notes

- `--wait` blocks until the operation completes -- recommended for scripted workflows
- Without `--wait`, the command returns immediately and you must poll with `get backup`
- `--cpu_for_backup` controls backup speed vs. resource consumption tradeoff
- `--include` and `--exclude` are mutually exclusive
- Incremental backups require Weaviate 1.34+ and can only include collections that were part of the base backup
