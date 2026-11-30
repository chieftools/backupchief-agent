# Changelog

Notable changes to Backup Chief agent are documented here.

## [Unreleased]

## [0.24.1]

### Fixed

- Fixed automatic retention on database jobs that back up more than one database reporting only the first database of each run as still stored. The control plane then showed the other databases' recovery points as removed, which lowered the recovery point count and blocked restoring or browsing them. Retention never removed those snapshots, and the next snapshot recheck after updating restores them in the control plane.

## [0.24.0]

### Changed

- Updated the bundled restic to 0.20.0. Restores now refuse snapshots whose directory entries are duplicated or out of order, which closes a path where a symlink and a directory with the same name could write outside the restore target. Truncated repository key or config files are reported as errors instead of crashing restic, and the in-memory index uses about 12% less memory.
- The agent is now built with Go 1.27.4 for its `net/http` and `crypto/tls` security fixes.

## [0.23.0]

### Changed

- MySQL dumps no longer contain `CREATE DATABASE` or `USE` statements, so a dump imports into whichever database you name when restoring, including a new one with a different name. Create the target database before importing. Dumps made by earlier versions still switch to their original database.

## [0.22.0]

### Fixed

- Fixed the agent refusing every new backup until it was restarted after its local spool ran full once. Reaching the spool limit no longer releases the emergency reserve, and a reserve released because the disk was full is restored once the spool has room again.
- Fixed results the control plane permanently rejects filling the local spool. An invalid batch is resent event by event so valid events are still delivered, and a result that is still rejected after three attempts over at least 24 hours is dropped and reported as a reporting gap, so its run can be cleaned up.
- Fixed large database retention results being refused locally before they were sent. With protocol 1.17.0 the agent sends event batches up to 4 MiB.

## [0.21.2]

### Changed

- Updated the bundled rclone to 1.76.0, which stops several backends from sending credentials to another host or over plain HTTP when they are redirected, refuses HTTPS to HTTP redirects, and is built with Go 1.27.3 for its standard-library security fixes.

## [0.21.1]

### Changed

- Updated dependencies

## [0.21.0]

### Added

- The agent now installs and runs on servers without systemd, such as Ubuntu 14.04, Debian 8 with SysV init, and containers. The DEB and RPM packages no longer depend on systemd, include an `/etc/init.d/backupchief` script, and pick the init system when they install, upgrade or remove the agent. Without systemd the agent runs as root, because SysV init cannot grant it only the capability to read every file, logs to `/var/log/backupchief/agent.log` through the new `backupchief run --log-file` option, and starts the updater itself, also on apt before 1.1. `backupchief setup` starts the agent with the init script there. The install script sets up the repository on apt before 1.1 and falls back to HTTP where apt's TLS is too old for the repository. See [Supported systems](README.md#supported-systems).

### Fixed

- Fixed the agent not being able to back up files that only root can read on systemd before 229, such as CentOS 7's 219, which ignores the unit's `AmbientCapabilities`. The package runs the agent as root there.
- Fixed `SIGHUP` stopping the agent. It now reopens the log file instead.
- Agents only report that they can update themselves when something starts the updater, so an update can no longer stop backups on a server where it would never run.

- Fixed CentOS 7 and other EL7 servers failing to read the Backup Chief RPM repository with "Parsing primary.xml error: Start tag expected". The repository metadata was compressed with zstd, which the yum of EL7 cannot read, and is gzip compressed again from the next release on.

## [0.20.7]

### Security

- The agent now only sends its credential to the control panel it enrolled with when it authorizes its realtime channel. A realtime `auth_url` on another origin is replaced by the control panel's own endpoint.

### Fixed

- Stopped remote agent updates on Debian and Ubuntu from failing when a new package ships a changed default `config.json` while the installed one was changed locally. dpkg asked which version to keep, which the updater cannot answer. The updater now keeps the local file and only takes the package's version when the local file was not changed.

## [0.20.6]

### Changed

- Updated dependencies and Go to 1.27.3.

### Fixed

- Stopped `install.sh` on Ubuntu from hanging at needrestart's "Pending kernel upgrade" dialog, which cannot be answered when the script is piped into bash. The installer and the updater now run apt non-interactively and skip needrestart.
- Stopped the agent from staying connected to the realtime server without receiving events when its channel subscription was rejected, failed to send or was never confirmed. It now reconnects within 30 seconds, as it already did when channel authorization failed. A connection that silently dies is now detected after the activity timeout plus 30 seconds instead of when TCP gives up, and reconnects back off from 2 seconds up to 5 minutes until a subscription succeeds, so repeated rejections no longer retry every few seconds. Commands were still picked up by the regular poll in the meantime.

## [0.20.5]

### Fixed

- Stopped an accepted configuration from cancelling queued agent updates and source inspections, which have no job, and discarded such cancellations already in the journal on start, since the control plane rejects them and the agent retried reporting them forever.

## [0.20.4]

### Changed

- Updated the bundled rclone to 1.75.2, which stops failed SFTP uploads from leaving disk space in use on the server, fixes restic repositories named `data` when served through rclone, and is built with Go 1.26.9 for its standard-library security fixes.
- Built the agent with Go 1.27.2 and updated `golang.org/x/sys` to 0.49.0.

## [0.20.3]

### Changed

- Started each repository's output in the log of a maintenance run on a job with replicas with a `repository <key>:` line, so the control plane can show the log per storage location.

## [0.20.2]

### Fixed

- Queued a scheduled backup that comes due while a replica copy or replica sync holds the job's repository, and started it as soon as the copy finishes, instead of skipping it. Further occurrences during the copy coalesce into that one backup, the same way they already do during maintenance.

## [0.20.1]

### Changed

- Compressed large entries of control-plane snapshot export ZIPs on several cores, as many as the control plane allows per export, priming each chunk with the data before it so archives stay as small as before.
- Removed the `klauspost/compress` dependency again: the standard library in Go 1.27 already ships the same fast deflate encoder and produces identical archives.

## [0.20.0]

### Changed

- Uploaded control-plane snapshot export ZIPs straight to object storage from the helper, in parallel parts through presigned URLs, instead of streaming every byte back through the control panel. The helper now enforces the size limit and archive checks itself, reports progress every second, and reports how long the scratch restore, archiving, and upload waits took.
- Compressed export ZIPs with a faster deflate implementation at its fastest level, so large database dumps are no longer held back by single-core compression.

## [0.19.0]

### Changed

- Sped up snapshot exports on the control plane by restoring the selection to a local scratch directory with parallel pack downloads and zipping it from disk, instead of reading every file piece by piece from object storage. Exports fall back to streaming when no scratch directory is available or the restore fails.
- Removed local Restic caches of repositories that have not been used for 30 days, so long-running hosts no longer keep caches for repositories they stopped touching.
- Ran `backupchief restore` with all CPU cores and parallel pack downloads, since a person is waiting on it. Scheduled backups and maintenance keep their low-impact settings.

## [0.18.0]

### Added

- Added a streamed snapshot walk to the control-plane helper that forwards compact metadata for every file and folder in a recovery point, stopping at a node budget so the panel can index large backups for fast browsing.
- Added a single-file dump to the control-plane helper that writes one backed-up file to a private target within a byte limit, so small files can be downloaded and previewed without preparing a ZIP.

### Changed

- Allowed directory listings, snapshot walks and file dumps on the same repository to run alongside each other instead of queueing behind one another.

## [0.17.0]

### Added

- Reported lightweight progress roughly every ten seconds during backups, maintenance, replication, and replica synchronization so the control panel can show the current stage before completion.
- Reported processed bytes and files, database counts, and repository counts where available, without estimating completion time.

### Changed

- Updated the agent protocol to 1.16 for optional activity reports. Progress reporting stays separate from durable run events, skips older control planes, and does not interrupt tasks when reporting fails.

### Fixed

- Accepted replica synchronization commands during polling, preventing a queued replica sync from blocking the entire command batch.

## [0.16.0]

### Added

- Validated every selected directory during file-source inspection for jobs that back up multiple paths together.

### Changed

- Updated the agent protocol to 1.15 for multi-path file-source inspection.

## [0.15.3]

### Fixed

- Continued dispatching queued commands when an earlier command fails, so new backups can be acknowledged and started while the failed command remains available for retry.
- Skipped scheduled operations whose saved job configuration is permanently invalid, and discarded expired unacknowledged manual commands without delaying newer work.
- Logged command dispatch failures and retry delays without logging command payloads or API error details.

## [0.15.2]

### Fixed

- Repaired queued retention reports containing duplicate protected run identifiers during agent upgrades.
- Prevented retention plans from duplicating the latest recovery point when it is already protected.

## [0.15.1]

### Fixed

- Normalized file backup roots with a trailing directory separator before using them as the default backup target.

## [0.15.0]

### Added

- Reported whether Plesk is installed so the control plane can hide Plesk-specific setup on unrelated servers.
- Allowed MySQL and PostgreSQL jobs to read a server-local password file at inspection and backup time without sending the password to the control plane.
- Allowed file jobs to back up multiple selected files and directories beneath a shared root in one snapshot.
- Added a MySQL selection mode that includes every persistent database, including `mysql`, while excluding virtual system schemas.

### Changed

- Updated the agent protocol to 1.14 for Plesk capability detection, multi-path file sources, persistent MySQL database selection, and server-local database credential references.

## [0.14.1]

### Changed

- Adjusted the packaged agent CPU quota at boot to half of the machine's online processors, with a minimum of one core and a maximum of four, while retaining its lowered CPU scheduling priority.

## [0.14.0]

### Changed

- Limited the packaged agent service to one CPU core and lowered its CPU and I/O scheduling priority so backups, maintenance, replication, and child processes have less impact on host workloads.
- Limited Restic to one Go worker and one concurrent file read, and removed the filesystem progress pre-scan to reduce CPU and I/O work during backups.

## [0.13.0]

### Changed

- Updated the agent protocol to 1.12 so a successfully reported gap is acknowledged and cleared locally without clearing a newer gap that occurred concurrently.

### Fixed

- Reported a gap only when evidence was actually discarded or could not be retained, instead of flagging terminal and inventory events that remain durably queued for retry.
- Kept ordinary coalesced schedule occurrences from creating reporting-gap warnings while preserving atomic occurrence and gap state under real spool pressure.

## [0.12.1]

### Fixed

- Kept one generated run identity across agent update state, updater readiness, and terminal results, and repaired legacy mismatches during startup.
- Discarded expired unacknowledged manual commands before acknowledgement so they cannot block later work in the command queue.

## [0.12.0]

### Added

- Added SFTP storage destinations for primary and replica repositories, including backups, maintenance, replication, restores, and exports.
- Added password and Ed25519 authentication for SFTP, with pinned host-key verification and guarded connections through the bundled rclone transport.

### Changed

- Updated the agent protocol to 1.11 for SFTP storage configuration.

## [0.11.0]

### Added

- Added control-plane-triggered agent updates that wait for active backups, maintenance, source inspections, and replica transfers to finish before changing the installed package.
- Added a root-only systemd updater for APT, DNF, and YUM installations, with exact-version preflight checks, restart readiness verification, durable recovery, and automatic rollback when the updated agent does not become ready.
- Reported update availability and terminal update outcomes to the control plane so updates can be scheduled, monitored, and retried without granting package-manager privileges to the backup daemon.

### Changed

- Kept newly received commands and scheduled occurrences durable while an update is draining, then resumed them after the agent returned online.
- Updated the agent protocol to 1.10 for update capability discovery, update commands, acknowledgements, and structured results.

## [0.10.2]

### Fixed

- Resolved protected snapshots to each repository's local snapshot IDs before retention, preventing successful replica copies from being reported as missing.

## [0.10.1]

### Fixed

- Included symbolic link targets in non-recursive snapshot directory listings so file explorers can show where links point.

## [0.10.0]

### Added

- Added explicit initial replica synchronization on the agent. Provisioning replicas are copied and verified before they become available for ongoing replication, restore, export, or maintenance operations.
- Added per-repository maintenance results with attempt counts, bounded diagnostics, repository sizes, and snapshot evidence so partial failures are visible and retryable.

### Changed

- Applied forget, prune, metadata checks, data checks, and snapshot inventories to the primary repository first and then to every attached replica.
- Serialized replica copies and maintenance for each backup job, coalesced pending copy work, and retried transient repository failures with bounded backoff.
- Used logical backup-run tags for holds and targeted expiration so the same recovery point is selected even when replica snapshot IDs differ from the primary.
- Updated the agent protocol to 1.9 for provisioning replica configuration, replica synchronization commands, logical recovery-point identifiers, and per-repository maintenance results.

## [0.9.0]

### Added

- Added attached repository replicas for backup jobs. Snapshots from successful and partially successful backup runs are copied from the primary repository to each replica, with durable retries and replication results reported to the control plane.
- Added direct snapshot restores and portable ZIP exports from configured replica repositories.
- Bundled rclone for repository transfers between local and S3 storage, so replication does not require a separately installed rclone executable.

### Changed

- Updated the agent protocol to 1.8 for repository replication configuration and completion events.

## [0.8.0]

### Added

- Added direct snapshot restores into an empty or non-existing directory while keeping portable ZIP exports. File jobs can restore either their configured backup root or a selected directory directly into the target, and database jobs restore their uncompressed `.sql` artifact.

### Changed

- Updated the agent protocol to 1.7 to advertise direct snapshot restore support to the control plane.

## [0.7.2]

### Fixed

- Prevented per-database MySQL dumps from embedding server-wide GTID state by default, so independent database restores do not conflict. The agent detects whether the installed client supports the option and continues to honor an explicit custom GTID setting.

## [0.7.1]

### Fixed

- Fixed Amazon S3 repository connections through the guarded proxy by using the same region-specific dual-stack endpoint for Restic and the proxy.

## [0.7.0]

### Added

- Added table-level include and exclude selection for MySQL and PostgreSQL backups. Source inspections verify that selected tables exist and are accessible before a backup runs.
- Added database-level exclusions for MySQL and PostgreSQL backups.
- Reported each completed database snapshot while a multi-database backup is still running, making successful database artifacts available for download even when a later database fails.

### Changed

- Updated the agent protocol to 1.6 for filtered database backups and database snapshot progress events.

## [0.6.0]

### Added

- Added coordinated maintenance after scheduled backups. Retention and integrity checks can wait for the next successful backup, prune when its configured interval is due, and start a catch-up backup when maintenance overlaps the next schedule.
- Added manual expiration of selected snapshots while preserving the latest complete recovery point and other snapshots protected by the control plane. Expiring a database snapshot removes the complete backup-run group.

### Changed

- Updated the agent protocol to 1.5 for coordinated maintenance, protected snapshots, and targeted retention commands.
- Started newly received commands immediately instead of waiting for the next dispatch interval.

### Fixed

- Prevented maintenance failures from stale Restic locks by cleaning them up before maintenance and retrying cleanup when later operations encounter lock contention.

## [0.5.1]

### Fixed

- Fixed new retention runs skipping the Restic policy plan and reporting no snapshots to remove. Persisted maintenance plans now require a kind matching the operation before the agent resumes them.

## [0.5.0]

### Added

- Added ZIP exports for individual files, directories, and database artifacts from a selected snapshot. Exports stream directly from Restic, refuse to overwrite an existing output file, and advertise their availability to the control plane.

## [0.4.2]

### Added

- Reported the processed and stored bytes of each database's own snapshot alongside its backup artifact, so per-database sizes no longer collapse into the run total. Sent only to control planes on protocol revision 1.3.0 or later.

## [0.4.1]

### Added

- Added bounded, non-recursive directory listings for a path in a specific snapshot.

### Fixed

- Fixed PostgreSQL client detection, database discovery, and dumps on Debian and Ubuntu systems that use `pg_wrapper`. Discovery now reports SQL errors instead of treating them as an empty database selection.

## [0.4.0]

### Added

- Added PostgreSQL backup jobs using the system-installed `psql` and `pg_dump` tools. Jobs can back up selected databases or discover every accessible non-template database.
- Streamed each database directly into its own plain `.sql` file in Restic without writing the dump to temporary storage.
- Added PostgreSQL source inspections that verify credentials, discover accessible databases, and test `pg_dump` with a schema-only dump.
- Added startup capability probes for `psql` and `pg_dump`.

### Changed

- Included the server ID in the User-Agent for managed HTTP and WebSocket requests so the control plane can identify the originating server.

## [0.3.0]

### Added

- Added command-triggered repository snapshot inventories. Successful inventories report every snapshot and clear unresolved repository state.
- Added snapshot evidence to retention results, including a count, checksum, observation time, and the complete set of snapshot IDs sent in bounded event batches.

### Changed

- Updated the agent protocol to 1.2 for snapshot evidence and structured source-inspection failures. The agent omits these fields when it negotiates an older 1.x revision.
- Made source-inspection failures more useful by reporting the failed stage and sanitized technical detail to both the control plane and the agent log.
- Kept temporary MySQL credential files inside the agent's private state directory and removed them after each inspection or backup.

## [0.2.0]

### Added

- Added MySQL backup jobs using the system-installed `mysql` and `mysqldump` tools. Jobs can back up selected databases or discover every accessible non-system database.
- Streamed each database directly into its own uncompressed `.sql` file in Restic without writing the dump to temporary storage. Portable database names now produce readable filenames such as `synthetic_app.sql`.
- Added source inspection commands that verify file paths or MySQL credentials, test `mysqldump`, and report accessible databases.
- Added startup capability probes for supported backup types and required tools. The agent reports tool availability, paths, and versions with heartbeats.
- Added MySQL options for routines, events, and validated custom `mysqldump` flags.

### Changed

- Updated the agent protocol to 1.1 while keeping the `/agent/v1` endpoints. Agents can negotiate compatible 1.x revisions up or down while running, including after a control-plane rollback.
- Made configuration parsing forward-compatible with unsupported backup types and storage destinations so older agents can continue processing jobs they understand.
- Kept all per-database snapshots from one MySQL run together during retention by selecting one run anchor and expanding retention decisions to the complete group.
- Increased MySQL database and snapshot limits from 100 to 1000 per run.

## [0.1.0]

_Initial release._

[Unreleased]: https://github.com/chieftools/backupchief-agent/compare/v0.24.1...HEAD
[0.24.1]: https://github.com/chieftools/backupchief-agent/compare/v0.24.0...v0.24.1
[0.24.0]: https://github.com/chieftools/backupchief-agent/compare/v0.23.0...v0.24.0
[0.23.0]: https://github.com/chieftools/backupchief-agent/compare/v0.22.0...v0.23.0
[0.22.0]: https://github.com/chieftools/backupchief-agent/compare/v0.21.2...v0.22.0
[0.21.2]: https://github.com/chieftools/backupchief-agent/compare/v0.21.1...v0.21.2
[0.21.1]: https://github.com/chieftools/backupchief-agent/compare/v0.21.0...v0.21.1
[0.21.0]: https://github.com/chieftools/backupchief-agent/compare/v0.20.7...v0.21.0
[0.20.7]: https://github.com/chieftools/backupchief-agent/compare/v0.20.6...v0.20.7
[0.20.6]: https://github.com/chieftools/backupchief-agent/compare/v0.20.5...v0.20.6
[0.20.5]: https://github.com/chieftools/backupchief-agent/compare/v0.20.4...v0.20.5
[0.20.4]: https://github.com/chieftools/backupchief-agent/compare/v0.20.3...v0.20.4
[0.20.3]: https://github.com/chieftools/backupchief-agent/compare/v0.20.2...v0.20.3
[0.20.2]: https://github.com/chieftools/backupchief-agent/compare/v0.20.1...v0.20.2
[0.20.1]: https://github.com/chieftools/backupchief-agent/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/chieftools/backupchief-agent/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/chieftools/backupchief-agent/compare/v0.18.0...v0.19.0
[0.18.0]: https://github.com/chieftools/backupchief-agent/compare/v0.17.0...v0.18.0
[0.17.0]: https://github.com/chieftools/backupchief-agent/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/chieftools/backupchief-agent/compare/v0.15.3...v0.16.0
[0.15.3]: https://github.com/chieftools/backupchief-agent/compare/v0.15.2...v0.15.3
[0.15.2]: https://github.com/chieftools/backupchief-agent/compare/v0.15.1...v0.15.2
[0.15.1]: https://github.com/chieftools/backupchief-agent/compare/v0.15.0...v0.15.1
[0.15.0]: https://github.com/chieftools/backupchief-agent/compare/v0.14.1...v0.15.0
[0.14.1]: https://github.com/chieftools/backupchief-agent/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/chieftools/backupchief-agent/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/chieftools/backupchief-agent/compare/v0.12.1...v0.13.0
[0.12.1]: https://github.com/chieftools/backupchief-agent/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/chieftools/backupchief-agent/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/chieftools/backupchief-agent/compare/v0.10.2...v0.11.0
[0.10.2]: https://github.com/chieftools/backupchief-agent/compare/v0.10.1...v0.10.2
[0.10.1]: https://github.com/chieftools/backupchief-agent/compare/v0.10.0...v0.10.1
[0.10.0]: https://github.com/chieftools/backupchief-agent/compare/v0.9.0...v0.10.0
[0.9.0]: https://github.com/chieftools/backupchief-agent/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/chieftools/backupchief-agent/compare/v0.7.2...v0.8.0
[0.7.2]: https://github.com/chieftools/backupchief-agent/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/chieftools/backupchief-agent/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/chieftools/backupchief-agent/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/chieftools/backupchief-agent/compare/v0.5.1...v0.6.0
[0.5.1]: https://github.com/chieftools/backupchief-agent/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/chieftools/backupchief-agent/compare/v0.4.2...v0.5.0
[0.4.2]: https://github.com/chieftools/backupchief-agent/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/chieftools/backupchief-agent/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/chieftools/backupchief-agent/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/chieftools/backupchief-agent/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/chieftools/backupchief-agent/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/chieftools/backupchief-agent/releases/tag/v0.1.0
