# Redis 8 compatibility: design contract

Goal: a client can't tell Pulse from Redis 8.12.2, and Pulse is faster. Every worker reads this file and `NOTES.md` first. Change a shared interface only here and everywhere it is used, in one commit.

## Rules

- **Never open, search for or copy Redis source code or its test suite.** That includes Valkey, KeyDB and Lua's C source. Use redis.io documentation, `COMMAND DOCS`, public papers and format descriptions, and the behaviour of the running reference server.
- The reference server decides. If the docs and `$REDIS8/redis-server` disagree, match the server, including error texts, reply types in RESP2 and RESP3, and argument-check order.
- Never weaken or skip a test. Report what does not work.
- Don't guess Blood syntax. Use `blood guide`, `blood show`, `blood map` and real code in the Blood repository.
- Client input must never trap: no unchecked `+ - *`, narrowing conversion or index on a value a client controls. Bound memory and recursion.
- Speed is a feature. No allocation per request on hot paths (`GET SET INCR LPUSH RPUSH LPOP RPOP HSET SADD ZADD MSET LRANGE XADD`), no copy that a view can replace, no linear scan where the structure can avoid it.
- One owner per file. Tests live beside the module as `<module>_tests.blood`.

## Layers

1. Pure modules: data structures and codecs. No I/O, no clock, no knowledge of commands or replies.
2. `db.blood`: the keyspace. It owns entries, expiry, and the hooks for watched keys, blocked clients, keyspace events and the change log.
3. `cmd_<family>.blood`: one file per command family. It parses arguments, calls the keyspace and writes replies.
4. `server.blood` and `uring.blood`: sockets. They know nothing about commands except that one can block, close or push.

## Pure modules

`Dict` in `dict.blood` (hashes, sets, the member index of sorted sets, and later the keyspace):

- An `entries` array and an open-addressing `slots` table, like `db.blood` today. The key and the value share one `blob`. Keyed SipHash.
- Remove swaps the last entry into the hole. Scan walks indexes **downwards**: cursor 0 starts at the end, and the returned cursor is the next index to visit plus one, 0 when done. An entry that moves was already visited or will be, so SCAN's guarantee holds with no extra state.
- Random pick is an array index. Optional expiry per entry, with a count so that dicts without any pay nothing.
- Compact form for small dicts: no slot table up to 16 entries, compare hashes linearly.

`ZSet` in `zset.blood`: order by (score, member bytes), with rank, range by rank, score and lex, from both ends, all O(log n). Prefer a B+ tree with counts over a skip list, for the cache. Scores are doubles: `-0.0` equals `0.0`, no NaN.

`Stream` in `stream.blood`: entries by 128-bit ID, consumer groups, pending lists, trimming.

`lua/`: a Lua 5.1 interpreter with a step budget and a memory limit, and a host-function hook for `redis.call`.

`glob`, `num`, `sha1`, `crc`, `hll`, `lzf`: one file each.

## Command table

`table.blood` lists every command of the reference: name, arity, flags, key positions, ACL categories, and a numeric id. `COMMAND`, `COMMAND INFO`, `COMMAND GETKEYS`, ACL checks, cluster key checks and arity errors all read it. Hot commands keep the direct `u64` name match.

## Command context

A handler gets the server state, the client session, the arguments as views, and the reply buffer. Through the context it can:

- reply with functions that choose RESP2 or RESP3 from the session (`null`, `map`, `set`, `double`, `bool`, `push`, `verbatim`, `big_number`);
- record a change. The default is the command as received. A handler with a random or time-based result records the deterministic form instead. The append-only file and replicas get the same bytes;
- say that a key changed, which marks watching clients, tells those that track it, wakes blocked ones and emits the keyspace event;
- block the client on keys until a deadline, with a retry when one of them changes.

The same handler runs for a socket, `EXEC`, a script, replay and a replica link. It must not care which.

## How to add a command

`src/table.blood` holds every Redis 8.12.2 command and subcommand. `tools/gen_table.py` generates it from the reference's own dumps. `cmd.blood` has already checked the name, argument count, subcommand, login, loading state and MULTI before it calls `dispatch` in `cmd_<family>.blood`. That function matches on the command's number:

```blood
pub fn dispatch(mut ctx: pulse.ctx.Ctx, mut ses: pulse.ctx.Session, p: pulse.resp.Parser, buf: [u8], now: i64, mut out: std.bytes.Bytes, id: u64) -> Option<pulse.cmd.Action> fails { pulse.db.WrongType } {
    .Some(match id {
        pulse.table.C_STRLEN => strlen(mut ctx, mut ses, p, buf, now, mut out)?,
        _ => return .None,
    })
}

fn strlen(mut ctx: pulse.ctx.Ctx, mut ses: pulse.ctx.Session, p: pulse.resp.Parser, buf: [u8], now: i64, mut out: std.bytes.Bytes) -> pulse.cmd.Action fails { pulse.db.WrongType } {
    let n: u64 = if ctx.db.get(p.arg(buf, 1), now)? is .Some(v) { v.len() } else { 0 }
    pulse.resp.integer(mut out, n.to_i64())
    .Continue
}
```

- A subcommand has its own number: `C_OBJECT_ENCODING`, `C_CLIENT_NO_EVICT`. Returning `.None` replies that Pulse doesn't support the command yet.
- Don't check the argument count again when the table's arity already covers it. Don't look at the command's name.
- `WrongType` propagates with `?`. Dispatch drops whatever the handler wrote to `out` and replies `WRONGTYPE`. For any other error, `return pulse.cmd.fail_with(mut out, "ERR ...")` or one of the `reply_*` functions, before changing anything.
- `p.arg(buf, i)` is a view. Copy it only to store it.

### Values

A key's value lives in the pool of its type: `ctx.db.lists`, `hashes`, `zsets`, `streams`. A set is a hash with empty values, so it is in `hashes` and shares the code for expiry per field. A new type adds a pool and an arm in `release` and `new_value` in `db.blood`.

- `ctx.db.look(k, .Set, now)?` finds a value and returns `Option<Found>`. Its `id` is the position in the pool: `ctx.db.hashes.at[f.id].map`.
- `pulse.cmd_hash.look_live(mut ctx, k, .Set, now)?` does the same for a hash or a set, and first removes the fields that expired. Commands use this one.
- `ctx.db.make(k, .Set, now)?` also creates an empty value when there is no such key.
- `ctx.db.replace(k, .Set)` drops what was there, for `STORE` commands.
- `ctx.db.drop_found(f)` removes a key whose value became empty. An empty list, hash, set or sorted set never stays.
- A `Found` is good until the keyspace changes. Creating or removing any other key can move entries, so look again after that; `id` stays right.

### Changes

After a change, in this order:

```blood
ctx.changed(k)                                   // logs the request, wakes blocked clients, marks watchers
ctx.event(pulse.ctx.EV_SET, "sadd", k)           // keyspace event
if emptied { ctx.event(pulse.ctx.EV_GENERIC, "del", k) }
```

`ctx.touched()` instead of `ctx.changed(k)` only logs the request. It is for changes that Redis does not count for `WATCH`, such as what a consumer group has read.

The log gets the request as received. When the result depends on time, chance or the state of the key, log the outcome instead: `ctx.prop_start()`, `ctx.prop_array(3)`, `ctx.prop_bulk(...)`, `ctx.prop_i64(...)`. Several requests in a row are fine.

Loading the log calls the same handler with `now` at 0 and `ctx.replay` true, and stops at an error reply. So a logged request never fails, never holds a relative time, and needs no other special case.

### Blocking

Try the command first. With nothing to return, and outside `ses.in_exec`, call `pulse.cmd.wait_for`, which reads the timeout and registers the client, and return without a reply. `kind` is the type of value the command waits for, or `.None` to try again after any change. The server runs the same request again when `ctx.changed` names one of the keys and it holds a value of that type. The first deadline stays. A wait that runs out gets a null array.

Messages, expired-key events and waiting clients are served between two commands: `ctx.db.news` tells the server loop that there is something to do, and it returns to the client whose command caused it afterwards. This keeps the order that Redis has.

### Replies

`pulse.resp` has `array`, `bulk`, `integer`, `simple` and `error`, and functions that follow `ses.resp`: `null`, `null_bulk_resp`, `null_array_resp`, `map`, `set`, `bool`, `double`, `push`, `verbatim`, `big_number`.

### Done means

1. `blood check && blood lint && blood test && blood test --release`, and `tests/integration.py` with both `--network io_uring` and `--network epoll`.
2. Every case of the family passes in `python3 tests/compat/run.py --pulse BIN --score --family F`, and a run with `--fuzz`.
3. Unit tests beside the module in `cmd_<family>_tests.blood`. Plant a bug in each branch and see a test fail.
4. The hot commands of the family are measured against the reference server, and the numbers are in the report.

## What differs from Redis

Measured against Redis 8.12.2 for the string, bitmap, list, hash, set, sorted set, stream, array, geo, HyperLogLog, key, pub/sub, `CLIENT`, `SLOWLOG`, `LATENCY`, `MONITOR`, `HOTKEYS`, `MEMORY`, `INFO`, `CLUSTER`, `COMMAND`, `CONFIG`, `ACL`, scripting and function commands.

- Replication works in both roles with Redis 8.12.2 and Pulse: `PSYNC`, `SYNC`, `REPLCONF`, `REPLICAOF`/`SLAVEOF`, chained replicas, partial resync, `WAIT`, `WAITAOF`, `FAILOVER`, `ROLE` and the `INFO` fields. These differ:
  - Redis 8's dual-channel RDB transfer (`RDBCHANNELSYNC` and `rdb-channel-repl`) is not implemented. Pulse never offers the capability and ignores it when a replica offers it; it uses the classic single-channel length or `$EOF:` transfer, which Redis 8 replicas and Pulse replicas accept from each other.
  - A "diskless" full sync is still written to a temporary file in `dir` (`temp-repl-<pid>-<n>.rdb`) by the forked child and streamed from that file while the child still writes it, instead of going through a pipe. The file is removed when sent or cancelled, and its space is freed in steps so that clients don't wait for it.
  - `repl-diskless-sync-delay` and `repl-diskless-sync-max-replicas` are accepted and reported by `CONFIG GET` but do not delay or cap the batch yet; replicas that request the same offset together share one snapshot child instead of spawning one each. `replica-lazy-flush`, `replica-announced no`, `replica-ignore-disk-write-errors`, `replica-ignore-maxmemory` and `repl-disable-tcp-nodelay` likewise have no effect beyond what `CONFIG GET` and `INFO` report. `replica-full-sync-buffer-limit` caps direct in-memory RDB reception and a syncing replica's pending stream buffer.
  - A direct `repl-diskless-load` mode (`swapdb`, `flushdb`, `on-empty-db` on an empty database) buffers the RDB in memory while receiving and does not stop the event loop as Redis does. Old data is kept until a successful load in every mode; `replica-full-sync-buffer-limit` spills to a temporary file instead of failing, and temporary RDB files are removed after success or failure.
  - With `tls-replication yes`, the master link connects with TLS using the outgoing client. It verifies the server certificate and host name (or `tls-expected-peer-name`) against `tls-ca-cert-file` or `tls-ca-cert-dir`, and uses `tls-client-cert-file` and `tls-client-key-file` when configured. A replica announces `replica-announce-port` when set, otherwise its `tls-port` when TLS replication is on and that port is nonzero, otherwise its plain port, as Redis does.
  - `MIGRATE` keeps at most 1024 cached target sockets and closes idle ones after 10 seconds. It rejects out-of-range port numbers, deletes a source key only after the target confirms that key, and saturates huge timeout values safely. It connects with plain TCP even when `tls-replication` is on, as Redis 8.12.2 does (there is no MIGRATE TLS option). Cluster redirection and `RESTORE-ASKING` work in cluster mode. JSON values cannot be dumped and so cannot be migrated.
  - Script and function effects replicate as the same deterministic writes as the append-only file, grouped in `MULTI`/`EXEC` when a script, function or transaction makes more than one write. Full syncs carry function libraries in the RDB, so a newly attached replica can run the same functions.
  - The append-only log, replicas, backups and script groups read one shared journal through independent read positions; bytes are dropped only after every active reader passes them. Enabling or disabling AOF or sealing a backup in the same pipeline as writes therefore does not lose writes bound for any consumer.
  - A replica hides expired hash fields and set members on every read and snapshot without deleting them; only the master's stream removes them. WAIT uses the client's own last write offset and replica ACK offsets never go down. WAITAOF's local count reflects bytes really fsynced under the current appendfsync setting, including while a rewrite runs. A hostile master cannot make Pulse block, change replication or server settings, or run scripts through the stream; such commands are ignored and transaction commands are queued until EXEC. Redis 8.12.2 aborts on a blocking command from its master; Pulse stays up.
- `WAIT` and `WAITAOF` count ACKed replicas, insert `REPLCONF GETACK *`, and work with real Redis replicas. `WAITAOF` waits for the local append-only file to be fsynced when its local count is requested. After sending a streamed `$EOF:` snapshot, the master keeps command bytes back until the replica acknowledges the loaded snapshot, as Redis 8.12.2 does; Redis replicas need the EOF marker in a read of its own.
  - The journal owns open groups. Consumers of the journal (AOF, replicas, backups and scripts) only read whole groups: a consumer that starts while `MULTI`/`EXEC`, a script or a function is open begins at the group's start, and snapshots, log rewrites, SEAL and replica full syncs wait or refuse while a script has uncommitted writes. A suspended script's bytes stay in its open group and enter the journal once, including when it calls `WAIT` or `WAITAOF`.
  - Commands from a master are never partially skipped. Large streamed transactions are applied whole (one `MULTI` of 5000 commands or a 17 MB value works), and the replica's own `proto-max-bulk-len` and ACLs do not limit them. If a streamed command is unknown, malformed, fails, exceeds a safety bound or overflows the stream buffer, Pulse drops the link and requests a full resync instead of advancing its offset; Redis 8.12.2 logs a critical error and continues after some stream errors. With `replica-ignore-maxmemory no`, Redis may refuse a streamed write and still advance its offset; Pulse applies the streamed write whole.
  - A failed or hanging outgoing connection (closed port, unreachable address, unresolvable name, peer that disappears during connect, or TLS handshake timeout) is closed and retried on both io_uring and epoll without spinning; `MIGRATE` uses the same bounded dial and returns an error without deleting source keys.
- Cluster mode works with `cluster-enabled yes`: `CLUSTER` subcommands reply as Redis does (`INFO`, `NODES`, `SLOTS`, `SHARDS`, `LINKS`, `KEYSLOT`, `COUNTKEYSINSLOT`, `GETKEYSINSLOT`, `ADDSLOTS` and the ranges, `DELSLOTS`, `FLUSHSLOTS`, `SETSLOT`, `BUMPEPOCH`, `SET-CONFIG-EPOCH`, `RESET`, `SAVECONFIG`, `MEET`, `FORGET`, `REPLICATE`, `REPLICAS`, `FAILOVER`, `SLOT-STATS` and `HELP`), keys route with `MOVED`, `ASK`, `ASKING`, `TRYAGAIN`, `CROSSSLOT`, `CLUSTERDOWN` and replica `READONLY`/`READWRITE`, `MULTI`/`EXEC` and scripts enforce one slot and local keys, and `nodes.conf` is written atomically. `cluster-require-full-coverage`, `cluster-allow-reads-when-down`, `cluster-slot-stats-enabled`, `cluster-preferred-endpoint-type` and the announce settings are honoured.
  - The cluster bus listens on `cluster-port`, or `port + 10000` when it is 0, in both the epoll and io_uring loops. Nodes connect in a full mesh and exchange PING/PONG/MEET/UPDATE/FAIL/PUBLISH/PUBLISH_SHARD frames with a fixed upper bound of 3 gossip entries per frame. A node that stops, freezes or is killed becomes PFAIL after `cluster-node-timeout` and FAIL once a majority of masters reports it. Only masters with slots report, vote and count for a majority, here and in elections. A replica or an empty master that can't reach that majority answers `CLUSTERDOWN` too. A returning master with slots keeps its FAIL flags on peers for about two node timeouts unless its slots were taken, while replicas and masters without slots clear immediately; a returning master refuses writes until a majority of masters reports it healthy, and a master that cannot reach a majority stops writes after the timeout (reads only with `cluster-allow-reads-when-down yes`). Nodes learn a peer's changed client or bus address from its frames. `CLUSTER MEET`, `FORGET` and `REPLICATE` work over the bus, replicas use the normal replication link, and PUBLISH and SPUBLISH cross the bus. A master that loses its last slot becomes a replica of the winner.
  - Replicas run elections with `currentEpoch`/`configEpoch`, persist `lastVoteEpoch` to `nodes.conf` and sync it before sending a vote ACK, rank candidates by replication offset (1000 ms steps plus random delay), honour `cluster-replica-validity-factor` and `cluster-replica-no-failover`, and promote after a majority of masters. `CLUSTER FAILOVER` supports the default and `FORCE` modes (both vote) and `TAKEOVER` (no votes), pauses writes on the old master for the default mode, and demotes the old master to a replica. Replica migration moves the lowest-id replica of the largest donor to a slot-owning master with no healthy replicas, gated by `cluster-migration-barrier` and `cluster-allow-replica-migration`.
  - Classic slot migration implements `SETSLOT MIGRATING/IMPORTING/STABLE/NODE`, `MIGRATE` with `RESTORE-ASKING`, and `ASK`/`ASKING`/`TRYAGAIN`; a master that loses its last slot becomes a replica of the new owner (unless `cluster-allow-replica-migration no`), blocked clients on a slot moved away get `-MOVED`, or `-CLUSTERDOWN` when the cluster goes down, and sharded subscribers of a moved slot get `sunsubscribe`. `EXEC` checks the slot of its keys again. A migration that is under way survives a restart of either node, with the keys that were already moved. Atomic slot migration (`CLUSTER MIGRATION IMPORT/STATUS/CANCEL` and the internal `SYNCSLOTS` protocol) is not implemented: `CLUSTER MIGRATION` replies with an error and `CLUSTER SYNCSLOTS` refuses all callers. `SORT`/`SORT_RO` with `BY`/`GET` patterns reject patterns that could address another hash slot, and multi-key commands on an importing slot with `ASKING` return `TRYAGAIN` while a key is missing.
  - **`redis-cli --cluster reshard` and `rebalance` of version 8.4 and newer don't work with Pulse**: they read `redis_version` (8.12.2) from `INFO` and then only use `CLUSTER MIGRATION`. They stop with its error before anything moves. Use a `redis-cli` older than 8.4, which moves slots with `SETSLOT` and `MIGRATE` (tested with 7.0.15). `--cluster create` and `check` work with every version.
  - `cluster-bus-port-protected-mode` defaults to `yes` and, as in Redis 8.12.2, refuses to start with `cluster-enabled yes` unless `tls-cluster yes` or `cluster-bus-port-protected-mode no` is set. With `tls-cluster yes`, bus connections use TLS and verify peer certificates against `tls-ca-cert-file` or `tls-ca-cert-dir`; with `tls-auth-clients yes` or `optional`, outgoing links present `tls-client-cert-file`/`tls-client-key-file` when configured. Bus input is bounded (256 KiB frames, 512 KiB inbox, 1 MiB outbox, 256 links and 128 nodes), malformed frames close only their link, and idle or unidentified links are retired. `CLUSTER RESET` refuses masters with keys as Redis does.
  - When another node claims our slots over the bus, Pulse keeps the keys in them, also after a restart, and answers `MOVED`. Redis 8.12.2 deletes them when it still has other slots, and at the next start. The kept keys count in `DBSIZE`, and they are there again when the slot comes back. If the slot was used elsewhere in between, old values can come back with it, and `MIGRATE` says `BUSYKEY` for keys that both nodes have. When the claim takes the last slot, the node becomes a replica of the claimant, as in Redis, and a successful full sync then replaces its data.
  - `cluster-announce-ip`, `cluster-announce-hostname` and `cluster-announce-human-nodename` take the same characters as in Redis. A frame with other text in an address or a name closes its link. A human node name can have 1024 characters; Redis has no limit.
  - As in Redis, `CLUSTER BUMPEPOCH` is only safe while the other nodes can hear it: if the master fails before they do, its replica can be elected with the same epoch, and the old master may win its slots back and drop the writes in between.
  - Not implemented yet: mixed Pulse/Redis cluster membership and atomic slot migration (`CLUSTER MIGRATION`, `SYNCSLOTS` and internal-connection authentication are absent; use classic `SETSLOT` with `MIGRATE`). Bus frames from senders outside the node table are ignored except `MEET`, which adds only a handshake entry: a node is trusted once it answers with a `PONG` on a connection that we made to its address. Damaged or truncated `nodes.conf` files are refused at startup. Undocumented header bytes (`flags2`, the gossip high flag byte) use fixed observed values; `CLUSTER LINKS` reports send-buffer sizes as 48 bytes plus queued bytes.
- Pulse refuses to start with a `dump.rdb` that holds hash templates, and names what it found. Arrays, vector sets and function libraries are saved, rewritten and backed up like the other types, including the HNSW links of vector sets. It also knows the older forms of the file, but we only tested it with files of Redis 8.12.2.
- `appendonly`, `appendfilename` and `appenddirname` choose the log file (`dir/appenddirname/appendfilename`). `BGREWRITEAOF` without AOF writes a log that the next start only loads with `appendonly yes`.
- `BACKUP` writes a base RDB, an incremental RESP log and a manifest in `backupdirname`. `backup-sealed-ttl` removes sealed files automatically. Pulse doesn't have Redis's `preload-file` setting to load a manifest.
- A transaction is marked by `MULTI` and `EXEC` in the log, so a crash that cuts its end off doesn't apply part of it.
- If syncing the append-only file fails, Pulse stops. Redis keeps running.
- Snapshots write string values longer than 1 MiB straight to the file without compression; Redis may compress them. The resulting file loads in Redis and in Pulse.
- Pulse can't read the append-only files of Redis, and refuses to start when it finds their manifest and no log of its own.
- When the append-only file is empty and there is a `dump.rdb`, Pulse loads that and puts its keys into the log. Redis starts empty.
- A server that never had any keys doesn't replace an existing `dump.rdb` when it stops by itself. Redis does. `SAVE` and `SHUTDOWN SAVE` do in both.
- `rdb_changes_since_last_save` and the `save` rules count a command as one change. In Redis `RPUSH k a b c` counts as three.
- `DEBUG RELOAD NOFLUSH` without `MERGE` gives an error when a key exists already. Redis stops.
- `SAVE`, `DEBUG RELOAD` and the save after `FLUSHALL` don't count in the time that `SLOWLOG` and `INFO commandstats` give.
- When Pulse is killed during a save, `temp-<number>.rdb` can stay behind, as with Redis. It can be deleted.
- When `CLIENT TRACKING` remembers more than `tracking-table-max-keys` keys, Pulse forgets some at the start of a turn of its event loop, and Redis before the next command. A client with `NOLOOP` always hears of that in Pulse. In Redis it doesn't when its own command came next.
- A hash field that expired but is still there is removed by any hash command in Pulse, and tracking clients hear of the key then. In Redis some commands leave it, and clients hear of it when the server cleans up.
- After `FLUSHALL` or `FLUSHDB`, Redis can reply one turn of its event loop later. Messages of `CLIENT TRACKING` in `BCAST` mode, which come at the end of a turn, can then come before the reply instead of after it. Commands of other clients can also run between the flush and what the same client sent after it.
- The place in line of a blocked client counts from the first change to its key. In Redis a change that leaves another type of value there doesn't count.
- `CLIENT PAUSE WRITE` doesn't stop the timeouts of clients that already wait. In Redis such a timeout can come later than asked.
- `CLIENT LIST` gives the sizes of Pulse's own buffers. The fields that describe memory Pulse doesn't have (`argv-mem`, `multi-mem`, `oll`, `omem`) are 0, and `avg-pipeline-len-sum` counts commands that ran.
- A pause ends on time in Pulse, and up to 0.1 seconds late in Redis. A key or hash field that expires during a pause is still counted by `DBSIZE` and `HLEN` in Redis, and no longer in Pulse once a command touched it. Its event comes after the pause in both.
- A client that sent `CLIENT REPLY OFF` or `SKIP` and then `QUIT` is disconnected. Redis keeps that connection open.
- `CLIENT LIST` doesn't show the short-lived flags `u` and `c`.
- Small commands that a client sends in a row are timed together when they are the same, and each counts as the average. So `INFO latencystats`, `LATENCY HISTOGRAM`, `slowlog-log-slower-than` and `latency-monitor-threshold` don't see which one of them was slow. The number of calls is exact. Pulse times every command by itself while `slowlog-log-slower-than` is from 0 to 999 microseconds.
- `SLOWLOG GET` always gives 0 as the CPU time. `LATENCY` knows the events `command` and `fast-command` only.
- `SLOWLOG` hides the password of a `HELLO` that failed because of its version. Redis shows it.
- `SLOWLOG` hides the arguments of a malformed `AUTH`, `HELLO` or `CONFIG SET requirepass` as well.
- A command that waits counts in `total_commands_processed` when it begins to wait. In Redis it counts when its wait ends.
- When `CLIENT UNBLOCK` ends a wait, `SLOWLOG` lists it before the command that waited, and Redis after it.
- Pulse listens on 127.0.0.1 unless told otherwise. `bind` takes IP addresses, `*`, `::*` and `localhost`, but no other host names. It takes at most 16,384 databases.
- A `CONFIG SET` of `port`, `bind`, `tls-port`, `dir`, `appendonly` or a TLS certificate setting inside a transaction replies in its place, but what it asks of the system comes after `EXEC`. A `CONFIG GET` after it in the same transaction shows the new value even if it then fails. A connection that no one accepted yet when `bind` changes ends in Redis, and stays in Pulse if its address does.
- At startup Pulse refuses the settings `daemonize yes`, `syslog-enabled yes`, `loadmodule` and `rename-command`. It prints the names of other settings that have no effect yet.
- TLS is served through the system's OpenSSL 3 `libssl.so.3` and `libcrypto.so.3`, which Pulse opens by `dlopen` only when `tls-port` is nonzero or TLS replication is enabled. A machine without those libraries still runs Pulse with TLS off; if TLS is configured and either library or a needed symbol is missing, startup fails with a message naming it. TLS 1.0 and 1.1 are not offered because OpenSSL 3's default security level refuses them even when `tls-protocols` lists them. A handshake that does not finish within 5 seconds is closed; Redis has no such handshake deadline. Unfinished handshakes count toward `maxclients`, as in Redis, but on a full TLS listener Pulse closes the new socket without the plain-text `max number of clients reached` reply that the plain listener sends. Protected-mode denial on a TLS listener is sent after the handshake, encrypted, as in Redis; Pulse's shorter protected-mode text still differs as noted below.
- `tls-cert-file`, `tls-key-file`, `tls-key-file-pass`, `tls-client-cert-file`, `tls-client-key-file`, `tls-client-key-file-pass`, `tls-dh-params-file`, `tls-ca-cert-file`, `tls-ca-cert-dir`, `tls-auth-clients`, `tls-protocols`, `tls-ciphers`, `tls-ciphersuites`, `tls-prefer-server-ciphers`, `tls-session-caching`, `tls-session-cache-size`, `tls-session-cache-timeout`, `tls-groups`, `tls-port`, `tls-replication` and `max-new-tls-connections-per-cycle` work, at startup and through `CONFIG SET` where Redis allows it. Changing `tls-cert-file` and `tls-key-file` together in one `CONFIG SET` reloads them; a bad file leaves the old context working. `tls-port` can be changed while running, moving the TLS listener. `tls-ca-cert-dir` with a missing directory starts, as in Redis. `tls-auth-clients-user CN` authenticates a client as the ACL user whose name equals the client certificate's common name, falling back to the default user when no such user exists. `tls-expected-peer-name`, `tls-client-cert-file`, `tls-client-key-file` and `tls-client-key-file-pass` configure the outgoing TLS client (`src/tls.blood`), which the replication master link uses when `tls-replication` is yes. Outgoing connections always verify the server certificate and host name or IP, and require `tls-ca-cert-file` or `tls-ca-cert-dir`. `tls-replication yes` requires the TLS certificate, key and a CA as Redis does; `tls-cluster yes` uses TLS for the cluster bus, also requiring a certificate, key and CA, and using `tls-client-cert-file`/`tls-client-key-file` for outgoing bus links when `tls-auth-clients` asks for a client certificate.
- TLS throughput and handshake rate are below plain TCP but were checked against the OpenSSL memory-BIO prototype; sessions resume in TLS 1.2 and 1.3 with session caching on, and are disabled with `tls-session-caching no`. Large SET values are received into their stored buffer and large GET replies are streamed over TLS as over plain TCP.
- `CONFIG REWRITE` and `ACL LOAD` inside a transaction do their work after `EXEC`, so the commands after them in it still see the old users.
- `DEBUG` has `CHANGE-REPL-ID`, `DICT-RESIZING`, `ERROR`, `LOG`, `OBJECT`, `PAUSE-CRON`, `POPULATE`, `PROTOCOL`, `QUICKLIST-PACKED-THRESHOLD`, `RELOAD`, `REPLYBUFFER`, `SET-ACTIVE-EXPIRE` and `SLEEP`. The rest shows or changes internals that Pulse doesn't have.
- An `aclfile` that is a directory, or that has a zero byte in a line, is an error. Redis takes the directory for an empty file. An unmatched parenthesis in the file is an error too, and crashes Redis 8.12.2.
- An inline request can be up to 64 KiB, and a zero byte in it counts as a space. Redis takes longer ones, and stops answering that client after a zero byte. An inline line over 64 KiB gets `Protocol error: too big inline request` from Pulse; Redis answers it as an unknown command while keeping the connection open. An over-long bulk or multibulk count line gets `Protocol error: too big bulk count string` or `too big multibulk count string`; Redis says `invalid bulk length` or `invalid multibulk length`. At 65,536 bytes both agree.
- With `protected-mode`, clients from other machines get a shorter `DENIED` message.
- `CONFIG GET dir` keeps symbolic links as they were given.
- `--port 0` without a `unixsocket` picks a free port. Redis refuses to start.
- Redis checks a few values more at startup: `array-slice-size`, `proc-title-template` and `locale-collate`.
- A client with `MONITOR` that falls more than 32 MiB behind is disconnected. Redis has no limit for it by default.
- `timeout`, the soft part of `client-output-buffer-limit` and `maxmemory-clients` are checked ten times a second, and `maxmemory-clients` counts the sizes of the buffers in Pulse, including a large request's input buffer while it fills and the `MULTI` queue. Replies are sent in parts of about 1 MiB, so a client with many small unread replies stays under a `normal` limit that it would reach in Redis. A large SET reserves room for its declared value when its first bytes arrive, but only the pages that received bytes fill take memory; the buffer is released once the request has run, never reaches 4 GiB, and a client that would make it that large is closed without a reply whatever `client-query-buffer-limit` says (32-bit span offsets need the room). `proto-max-bulk-len` and `client-query-buffer-limit` limit it as in Redis. A large GET reply holds its value in a pin and is sent in pieces, so it still arrives whole if the key or its database changes, moves, is evicted or goes away meanwhile. The hard output limit is checked before its first byte goes out, and a reply whose size equals the limit is cut as in Redis. Snapshots, log rewrites and backups stream large string values from the keyspace or to the log without making a copy in the parent, and a forked writer leaves large request buffers out of its private memory.
- `MODULE LIST` names `vectorset`, as Redis does, but Pulse can't load modules.
- `LOLWUT` draws its own picture.
- `INFO` has the fields of Redis. Those about things that Pulse doesn't have are 0, and the CPU time is up to 0.1 seconds old. `avg_ttl` is the average at that moment of up to 1,000 places in the table of keys, where Redis has a value that follows slowly. `keysizes` and `streams` are empty.
- Pulse keeps its own total of the memory that keys, their tables and client buffers take, from the sizes of what it asks the C library for. `used_memory`, `MEMORY USAGE` and `maxmemory` go by that. It leaves out subscriptions, watched and tracked keys, `SLOWLOG` and the append-only buffer. `MEMORY USAGE` takes `SAMPLES` but doesn't need it.
- To evict, Pulse looks at 32 times `maxmemory-samples` keys and gives up the best tenth of them, at most 16, before it looks again. Under an `lfu` policy, of keys that are used equally little the one not used for longest goes first. When only a few of very many keys may go, such as 10 with an expiry among a million under a `volatile` policy, one command looks at no more than 20,000 keys for them. Until they are found, Pulse accepts commands that Redis might refuse.
- `MEMORY PURGE` does nothing, and `MEMORY DOCTOR` knows three problems: a peak in the past, a high RSS and big client buffers. Its advice is worded differently.
- Small hashes, sets and sorted sets that no command used for a while are packed in the block of their key, which takes less memory. A command that changes one, or needs its table, opens it again. Reads of a few fields, and changes to sets of integers, work on the packed form.
- `HOTKEYS` counts a command inside `MULTI` with its own size. Redis counts it with the size of `EXEC` and of all replies so far. `HOTKEYS START` with a wrong list of metrics can get another error. Pulse remembers up to 8,192 keys and 8 MiB of names, no name over 1 MiB, and then forgets those that took least.
- `AUTH` with a wrong password and a user name always gets a reply. Redis 8.12.2 sends none when the client sent more commands in the same write, and doesn't count the call.
- `PUBSUB CHANNELS` lists the channels in another order, which Redis leaves open. So do `UNSUBSCRIBE` and its relatives without arguments.
- `DUMP` gives the same value, but not always the same bytes. Compression can pick other matches, and large hashes, sets and streams can be cut or ordered differently. Redis can `RESTORE` what Pulse dumps, and the other way round, including streams from older Redis versions. What `XADD` with `IDMPAUTO` remembers of a message is the exception: the two servers make different IDs from the same fields, so after such a move a repeated message is added once more. IDs given with `IDMP` stay valid.
- `RESTORE` refuses more damaged payloads than Redis, such as one with bytes left over, or a stream whose IDs fall. Redis 8.12.2 can crash on some of those.
- `RESTORE` refuses a value that compression made so large that it would take more than about 1 GiB, plus 64 bytes for each byte of the payload. An item of a list, hash, set or sorted set counts as its bytes and 128 more. Redis has no such limit.
- `XREADGROUP` with `CLAIM` leaves an entry alone whose delivery time is in the future, for example after the clock went back. Redis claims it and gives a negative idle time.
- `RESTORE` of a small hash, set or sorted set takes 3 to 6 times as long as in Redis, about 9 to 24 microseconds for 100 items. Redis stores the packed bytes as they are, and Pulse builds its own tables.
- `SCAN`, `HSCAN`, `SSCAN` and `ZSCAN` return other cursor values. Their guarantee is the same: an element that stays during the whole scan is returned.
- Set commands may return members in another order, which Redis leaves open. `SMEMBERS` on a small set of integers sorts them, as Redis does.
- `ARINFO` describes how Redis would arrange the array, not how Pulse does. The numbers are the same as long as `array-sparse-kmin` and `array-sparse-kmax` stay what they were when the array was made. After a change, the ones that `FULL` adds can be a little off.
- `ARLASTITEMS` refuses to reply with more than 1,000,000 places if some of them are empty, as `ARGETRANGE` does. In Redis two values far apart are enough for a reply without end.
- `ARGREP` with `RE` finds the same as Redis with these exceptions. In some patterns Redis lets `$` match before a zero byte, and minds the case of `\x41` with `NOCASE`. Redis lets letters through that a set excludes, when a range follows a letter that is in it, as in `[^aa-c]`, or a class does and `NOCASE` is on, as in `[^ab[:alpha:]]`. When a flag such as `(?i)` or a comment stands inside a group, Redis applies a `|` or a repetition behind that group to something else than the group. Pulse has no approximate matching, such as `{~1}`. Redis 8.12.2 accepts it, and can crash on it.
- A pattern that would take more than 20,000 instructions, such as `((a{0,255}){0,255}){0,255}`, gets `Out of memory`. One `ARGREP` ends with `ERR regular expression takes too long` when its patterns need more than 100 million steps, not counting one per byte. Redis has neither limit, and this pattern stopped it in our test.
- An array index with a zero byte in it is an error. Redis stops reading there.
- `RESTORE` of an array keeps every double as it was dumped. Redis drops the last two bits of one that it would not have written.
- `SUNIONCARD` with `APPROX` counts exactly, where Redis estimates.
- An expired hash field or set member that nobody has removed yet still counts in Redis for a moment, for instance in the replies of `HLEN`, `SCARD`, `HDEL` and `SREM`. Pulse removes it before the command runs, and sends the `hexpired` or `sexpired` event then. `ZUNION` and its relatives refuse a set with expiring members, and in that moment only Redis still does.
- `OBJECT ENCODING` goes by what a value is now. In Redis its history counts too, so the two can differ after:
  - `SDIFFSTORE`, or `SADD` with many repeated members in one command;
  - `HSETEX` with a time in the past and a long value, or `HIMPORT SET`, for which Redis has encodings of its own;
  - a new score in a sorted set that is larger than limits lowered since. A score of -0 can then stay -0 where Redis makes it 0.
- `GEOSEARCH` and the `GEORADIUS` family find places that Redis misses: near the poles, on the other side of the 180th meridian, and at exactly longitude 180 or latitude 85.05112878.
- Without `ASC`, `DESC` or `COUNT`, geo searches return places in the order of their geohash. Redis leaves the order open. Places at the same distance can also swap, and `COUNT` with `ANY` can pick other places.
- The last digit of a distance stored with `STOREDIST` differs in about 1 of 700 cases. A place whose distance is exactly the radius can then be in or out of the reply.
- The distance between two places within about 100 m of opposite sides of the globe can differ by up to 0.1 m.
- After a restart, a HyperLogLog value can be packed where it had run lengths, or the other way round, if `hll-sparse-max-bytes` was changed with `CONFIG SET`. Its count is the same.
- `PFMERGE` can split runs of equal registers in other places than Redis. The count is the same.
- `PFADD` can leave other bytes in a HyperLogLog value that was damaged by hand, for instance with `SETRANGE`.
- `PFDEBUG SIMD` only replies. `PFCOUNT` of several large values takes about 1.5 times as long as in Redis, and `PFMERGE` of them about twice as long.
- `XINFO STREAM` can report another number of `radix-tree-nodes` after whole blocks of a stream were removed, and of `radix-tree-keys` after `XSETID` went back below a deleted entry.
- Stream IDs that are no plain numbers are refused, such as `1- -5` or one with a zero byte. Redis reads what it can of them.
- `entries-read` of a consumer group stops at 2^63 - 1. In Redis it wraps to a negative number.
- With `BYLEX` on members that have different scores, the result may differ. Redis documents it as unspecified.
- The largest negative count of `HRANDFIELD`, `SRANDMEMBER` and `ZRANDMEMBER` is -10,000,000. Pulse refuses more, because it builds the whole reply in memory.
- `CONFIG SET` accepts only UTF-8 text, also for `requirepass`. It checks a few values less strictly than Redis, such as `cluster-announce-ip` and `repl-backlog-size`, and takes one word only for `cluster-slot-stats-enabled`, also `yes`.
- `LCS` takes about a bit for each pair of bytes, where Redis takes four bytes, so it can answer where Redis is out of memory.
- A request whose arguments don't end in `\r\n` is an error, and the connection closes. Redis skips two bytes there without a look at them, so `*2\r\n$4\r\nECHO\r\n$0\r\nXX` gets `$0\r\n\r\n` from Redis, and `*1\r\n$3\r\nPING\r\n` treats `PIN` as a command there. Pulse checks the trailer, including in large captured SETs.
- A captured large SET goes through the shared journal as one whole request for the append-only file, replicas and backups, so every consumer sees it once and a slow replica receives it in parts without losing its start. A replica with the append-only file enabled rewrites its log from the loaded full-sync snapshot before it counts anything as saved; a crash during the load or rewrite leaves the old log whole.
- `repl-timeout` covers connecting, TLS handshake, master handshake, snapshot transfer and the online link; bytes received from the master count as progress in every state.
- `INFO keysizes` has no lines for `key-memory-histograms`, which can't be turned on.
- `FLUSHDB` and `FLUSHALL` in a transaction drop the event `expired` of a key that ran out earlier in it.
- `subexpiry` in `INFO keyspace` counts the hashes with an expiring field at that moment. Redis still counts one after `HPERSIST`.
- `iids-duplicates` in `XINFO STREAM` starts at 0 again after a restart.
- `SET` with `GET` and a digest of the wrong length replies with the error only. Redis sends the old value and then the error, which is one reply too many.
- `VADD` of an element that exists counts as a change, so it is logged and replicated. Redis 8.12.2 doesn't count it, and its replicas and log keep the old vector.
- `ACL CAT` and ACL rules know the names `bitconvert` and `bitroarop`, as in Redis, but `ACL DRYRUN` doesn't find them. Neither server has these commands.
- Vector sets answer all their commands, with RESP2 and RESP3 replies, attributes, filters, quantization and projection. The HNSW graph and node levels are built independently, so when both servers build the same data separately `VLINKS` neighbor sets and layer counts, and the randomized `max-level` and `vset-uid`/node-id internals in `VINFO`, can differ; `vset-uid` follows the same counter from 0 for new keys. Snapshots, `DUMP` and backup base files store the links and levels, so loading restores them instead of rebuilding. Approximate `VSIM` results can then differ in order and ties, while small sets and `TRUTH` scan exactly. Ties in `TRUTH` can pick different elements in the same order of scores, most visibly with `BIN` where many elements share a Hamming distance. Float32 sums for norms and scores can differ by a few units in the last place from Redis's vectorized arithmetic, which can show in `VEMB`, `VSIM WITHSCORES` and `VLINKS WITHSCORES`.
- A vector set's `DUMP` payload, snapshot entry and backup base use the vectorset module format with its vectors, attributes, dimensions, quantization, levels and HNSW link lists. Redis restores Pulse's payload and Pulse restores Redis's, and both keep the stored neighbor sets and levels instead of rebuilding them. Link order, worst-point metadata and tiny float differences can still differ. Pulse refuses a payload with dangling, one-way, duplicate or out-of-range links, or a level above the format limit. An element with no attributes and one with `SETATTR ''` are both written as an empty attribute string, as the module format has only one empty form, so the difference does not survive a dump or reload. `NOQUANT` sets of 64 or more dimensions keep an int8 copy of each vector for graph routing, using about a quarter more vector memory than Redis. `COPY` refuses module keys as Redis does.
- The `FILTER` expression language accepts the documented operators, coercion, arrays, `in`, escapes and precedence. Its limits are 1,048,576 bytes, 1,048,576 nodes and 2,048 levels of nesting; JSON attributes parse to 1,024 levels. `+` only adds numbers, an element without attributes never matches any filter while `SETATTR ''` counts as present, duplicate JSON keys keep the first, and JSON numbers outside f64 become infinity or signed zero. Array literals hold only number or string literals, accept a trailing comma and do not nest. The `null` keyword needs whitespace or the end after it, and chained unary operators are accepted only after a binary operator. Malformed expressions can report a different offset after `near:` than Redis, for example `0x10`; in a seeded 1,500-expression grammar fuzz every accept/reject and result agreed, and only some error offsets differed. `FILTER-EF` and approximate filtered search filter a different set of HNSW candidates.
- `tests/vector_recall.py` compares recall and speed with Redis on the same data: 128 and 768 dimensions, Q8, NOQUANT and BIN, EF 16 to 512, on uniform, 100-cluster, near-duplicate and removal plus reinsertion sets. Pulse recall was 1.000 on every row against its own exact truth, where Redis scored 0.55 to 1.000. Across runs on the shared machine, VSIM averaged 0.62 to 0.74 of Redis's time, and VADD plus edits averaged 0.82 to 0.99 of Redis's time, with individual rows from 0.48 to 1.09 as other jobs loaded the machine. Ties in exact truth, most visibly BIN Hamming ties, can choose different element ids with equal scores.
- The Lua debugger is not implemented. `SCRIPT DEBUG YES|SYNC|NO` is remembered per connection, and `EVALSHA`/`EVALSHA_RO` are refused while it is on as Redis does, but `EVAL` runs straight away instead of pausing for debugger commands, and `redis.breakpoint` and `redis.debug` do nothing.
- `EVAL` keeps at most 500 scripts it compiled and drops the least recently used one. `SCRIPT LOAD` scripts stay until `SCRIPT FLUSH`. Redis keeps every script until it is flushed.
- Lua `pairs` and `cjson.encode` visit string keys of a table in insertion order, where Redis follows its Lua hash table order. Values agree; the order of named fields in JSON and in `pairs` output can differ. `FUNCTION LIST` and `FUNCTION DUMP` also use the order libraries were loaded.
- `cjson.encode` fails with `ERR not enough memory` once one call would build more than 64 MiB. This stops a tiny table with a huge sparse array and the sparse check turned off from taking the server for a long time, as it does in Redis.
- Expressions made only of numeric literals can fold signed zero the other way, for example `(-0.0) + (0)` gives `-0` in Pulse and `0` in Redis. Numbers computed at run time agree.
- A script's Lua VM has a 512 MiB memory limit, shared by every script the server runs, and functions keep their compiled code in it after loading.
- Lua's compiler counts its temporary parse and code-generation memory against that 512 MiB limit and stops after 1,000,000 parser steps; `loadstring` or `load` returns nil and `not enough memory` for a chunk above the limit. It also runs as one native call, so a very large chunk may delay other clients until it gives up instead of getting BUSY.
- `string.dump` always fails with `unable to dump given function`, and `load`/`loadstring` accept source text only, not bytecode. This keeps bytecode from bypassing the parser and the limits above.
- A plain `string.find` on very long input stops after 60,000,000 matching steps and raises `pattern too complex`; Redis searches until it finishes and returns nil. The same step limit is documented for patterns, and here it also applies to plain searches.
- `table.sort` sorts in place with a heap sort rather than the reference's quicksort. For an order that is not a strict order the resulting permutation may differ (it is unspecified either way), and a comparator sees a different number of calls. Nested sorts reach `C stack overflow` at the same depth as Redis.
