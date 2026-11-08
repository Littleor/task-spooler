# Scheduler loss investigation and recovery

On 2026-11-08 the shared scheduler was observed to have been recreated at 17:01
(Asia/Shanghai), with its next job ID reset and the default one-slot limit.
The preceding job list was absent. No preserved core or explicit fatal log
establishes the exact historical cause. A later client ENDJOB broken-pipe log
establishes a disconnected executor; it does not identify who stopped the daemon.
Feishu timeout messages alone are not evidence of a daemon crash.

## Reproduced defects

1. With one slot and no running tasks, enqueue an isolated CPU job requiring two
   slots, then terminate that queued client. The old server calls job_finished
   with zero busy slots and exits with "Wrong state in the server".
   The fix only decrements slots and frees GPUs actually owned by running jobs.
2. Foreground clients using explicit GPU candidates free the candidate array in
   both c_new_job and main. AddressSanitizer reports double-free. Clear ownership
   after the first free.
3. Socket streams can return short reads/writes or EOF. The old receive loop can
   spin forever at EOF, and partial frames can be treated as complete messages.
   Use exact transfers, EINTR handling, bounded input sizes, and per-client rejection.
4. Cold starts are not serialized. Several clients can race to unlink/bind a
   socket. Serialize and retry the connection under a startup lock.
5. Waiting for any child can reap a restarted scheduler instead of the command.
   Wait for the exact job PID. GPU-info formatting must not dereference a dummy
   entry for a zero-GPU job.

Only (1) and (2) were independently reproduced against the old behavior; the
others are corrected code paths covered by the new transport/recovery tests.
These findings must not be presented as a proven explanation of the historical
17:01 incident.

## Recovery contract

Private atomic checksummed snapshots retain scheduler state and configuration.
Original executor clients reconnect and report completion idempotently; the
server does not reconstruct shell commands from display strings or replay
running workloads. Tests cover repeated SIGKILL, dependency ordering, GPU
reservation/affinity, exact exit codes, waiting clients and concurrent startup.
State corruption fails closed. This protects scheduler restarts while executors
survive; it does not restore arbitrary applications after a host reboot.

The deployment first makes the shared two-slot startup default persistent
without restarting anything. Protocol upgrades wait for an empty active queue
under an exclusive submission fence. Finished legacy records and the previous
binary/config are archived; TS_JOBID_START preserves the next ID for the first
durable startup. Future starts use the persisted counter instead.
