"""Tool definitions for cinder-mcp.

Each tool maps to one cinder command. The schemas are plain JSON Schema
fragments, as the MCP spec requires for tools/list.
"""

import hashlib
import math

from .resp import RespError, TransactionAbortedError
from .scan import (
    DEFAULT_SCAN_BATCH_SIZE,
    hscan_batch,
    hscan_result,
    scan_batch,
    sscan_batch,
    sscan_result,
    validate_batch_size,
    zscan_batch,
    zscan_result,
)

TOOLS = [
    {
        "name": "kv_get",
        "description": "Get the string value of a key. Returns null when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_set",
        "description": "Set a key to a string value, optionally with a TTL in seconds (ex) or milliseconds (px), and optionally only when the key does not exist yet (nx) or only when it already exists (xx). Returns \"OK\" when the value was set, null when nx or xx rejected the write. nx and xx cannot be combined; either combines with ex or px. Cinder has no GET or KEEPTTL option for SET, so neither is offered.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "value": {"type": "string"},
                "ex": {"type": "integer"},
                "px": {"type": "integer"},
                "nx": {"type": "boolean"},
                "xx": {"type": "boolean"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "kv_del",
        "description": "Delete one key, or several at once: DEL key [key ...]. Takes `key` for one key, or `keys` as a list of key names (at most 1000) — exactly one of the two. Returns the number of keys deleted; a key that does not exist counts 0, and a key named twice is deleted once and counts once.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
        },
    },
    {
        "name": "kv_keys",
        "description": "List keys matching a glob pattern (* and ?). Defaults to all keys. Returns {\"keys\": [...], \"total\": n, \"returned\": m, \"sampled\": bool}: at most `limit` keys (default 100) are returned, and when the keyspace is larger than that the returned keys are a deterministic sample seeded by `seed`, so the same call always returns the same sample. Pass full=true to get the whole list instead.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "pattern": {"type": "string"},
                "limit": {"type": "integer"},
                "full": {"type": "boolean"},
                "seed": {"type": "string"},
            },
        },
    },
    {
        "name": "kv_keys_scan",
        "description": "Walk the keys matching a glob pattern (* and ?) one bounded page at a time with cinder's real SCAN. Returns {\"keys\": [...], \"cursor\": str, \"done\": bool, \"batch_size\": n}: about `batch_size` keys per page (default 100) — COUNT is a hint to cinder, so a page can run a few keys over when several matches share one hash bucket. Pass the returned `cursor` back to fetch the next page; pass \"\" (or omit it) to start. When `done` is true the cursor is \"\" and the walk is finished. The cursor is opaque: pass it back verbatim, do not read meaning into it. Pages are in SCAN order, not sorted; keys added after the cursor are picked up later, keys deleted or renamed between pages can shift the window, and a key can come back twice if the table resizes mid-walk, the same caveats real SCAN has.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "pattern": {"type": "string"},
                "batch_size": {"type": "integer"},
                "cursor": {"type": "string"},
            },
        },
    },
    {
        "name": "kv_dbsize",
        "description": "The number of keys in the database: DBSIZE. Takes no arguments. Returns 0 on an empty database.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_lastsave",
        "description": "The Unix time, in seconds, of the last successful SAVE or BGSAVE: LASTSAVE. Takes no arguments. Returns 0 when no save has happened yet — a fresh database that has never been saved.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_info",
        "description": "Server information and statistics: INFO [section ...] (section filtering cinder 0.146.0, several sections at once as in Redis since 7.0), parsed into an object by section ({\"server\": {...}, \"clients\": {...}, \"stats\": {...}, \"keyspace\": {...}, \"replication\": {...}, \"commandstats\": {...}, \"latencystats\": {...}, \"errorstats\": {...}}), integer fields as integers and the rest as strings. Takes an optional `section` (\"server\", \"clients\" since cinder 0.153.0, \"stats\" since cinder 0.162.0, \"keyspace\", \"replication\", \"commandstats\" since cinder 0.147.0, \"latencystats\" since 0.151.0 or \"errorstats\" since 0.148.0, any case) answering just that section's object, or an optional `sections` list (non-empty, at most 16 non-empty strings; not both `section` and `sections`) answering an object holding just those sections — duplicates collapsed and sections answered in cinder's canonical server/clients/stats/keyspace/replication/commandstats/latencystats/errorstats order whatever order they were asked in, as cinder 0.146.0 answers them. The section names are sent to cinder (INFO <section> [...], filtered server-side) and the reply is still extracted client-side, so an older cinder that ignores the arguments and answers every section it has gives the same result (and asking it for `clients`, `stats`, `commandstats`, `latencystats` or `errorstats` fails as not reported, naming the sections it does report). \"all\", \"default\" or \"everything\" anywhere in the ask answer the whole sectioned object, as in Redis and cinder. The clients section (cinder 0.153.0) holds `connected_clients`, `blocked_clients`, (cinder 0.154.0) `tracking_clients`, (cinder 0.155.0) `watching_clients`, (cinder 0.156.0, live-verified) `total_watching_keys`, (cinder 0.157.0) `total_blocking_keys` and (cinder 0.158.0, live-verified) `total_blocking_keys_on_nokey` and (cinder 0.159.0, live-verified) `clients_in_timeout_table` and (cinder 0.160.0, live-verified) `client_recent_max_input_buffer` and (cinder 0.161.0, live-verified) `client_recent_max_output_buffer` as integers, counted live off cinder's connection table when INFO runs: normal clients only — replica connections (counted under replication as `connected_replicas`) and this node's outbound link to its primary are not clients, and a connection marked dead awaiting the sweep no longer counts — with `blocked_clients` the subset parked on a blocking command (the XREAD/XREADGROUP BLOCK and blocking-pop parks kv_client_info's B flag reports; a command held by kv_client_pause does not count) `tracking_clients` the subset with client tracking on (kv_client_tracking, the `t` flag kv_client_info reports — a redirect target counts only if it is itself tracking) and `watching_clients` the subset with a non-empty WATCH set (a dirty watch, kv_client_info's `d` flag, still counts until EXEC/UNWATCH/RESET clears it), with `total_watching_keys` the sum of those clients' WATCH-set sizes — the same key watched by two clients counts twice, a key named twice in one client's WATCH counts once, as in Redis, and `total_blocking_keys` the sum of the blocked clients' blocking-key counts — the keys their parked blocking commands wait on (a blocking move's source, an XREAD/XREADGROUP BLOCK's streams), the same key blocked on by two clients counting twice and a key named twice in one blocking command once, with `total_blocking_keys_on_nokey` the subset of that total whose key does not exist when INFO runs (an expired key counts as missing; a stream an `XREAD`/`XREADGROUP BLOCK` waits on exists, so it is in the total but not this subset, as in Redis), and `clients_in_timeout_table` the subset of `blocked_clients` parked with a finite timeout — a blocking command with timeout 0 waits forever and is not in the timeout table, as in Redis — dropping when the block ends (wake, timeout, `CLIENT UNBLOCK`), and `client_recent_max_input_buffer` the biggest pending input buffer, in bytes, among current normal client connections, as in Redis — the qbuf `CLIENT INFO`/`LIST` reports per connection: bytes read but not yet executed (a partial command, a `CLIENT PAUSE`-held command and whatever is pipelined behind it, or commands pipelined behind a parked blocking command), so a completed command no longer counts and the running command is already consumed, and `client_recent_max_output_buffer` the biggest pending output buffer among them — the obl `CLIENT INFO`/`LIST` reports per connection: reply bytes composed but not yet written to the socket (a slow reader's undelivered replies, or replies to commands pipelined ahead of this INFO in the same batch), so the INFO reply itself does not count and an idle server reads 0; a reply parked in the deferred queue under `--aof-fsync always` is not in obl and does not count until released into the output buffer. This call's own connection counts in `connected_clients`, and in `tracking_clients` / `watching_clients` / `total_watching_keys` when tracking or a watch was set up earlier in the same atomic kv_batch. State, not statistics, so kv_config_resetstat leaves all of them alone; on cinder 0.160.0 and older `client_recent_max_output_buffer` is absent, as `client_recent_max_input_buffer` is on cinder 0.159.0 and older, as `clients_in_timeout_table` is on cinder 0.158.0 and older, as `total_blocking_keys_on_nokey` is on cinder 0.157.0 and older, as `total_blocking_keys` is on cinder 0.156.0 and older and `total_watching_keys` is on cinder 0.155.0 and older and `watching_clients` on a cinder older than 0.155.0 (older than 0.154.0, `tracking_clients` too) — never an invented zero — and fields Redis reports that cinder does not track (`maxclients`) are omitted rather than invented, and on an older cinder the whole section is absent rather than empty or zeroed, asking for it failing as not reported. The stats section holds (cinder 0.165.0, live-verified) `instantaneous_ops_per_sec`, then (cinder 0.166.0, live-verified) `instantaneous_input_kbps` and `instantaneous_output_kbps` as floats, then (cinder 0.163.0, live-verified) `sync_full`, `sync_partial_ok` and `sync_partial_err`, then (cinder 0.164.0, live-verified) `total_error_replies`, ahead of (cinder 0.162.0, live-verified) `total_reads_processed` and `total_writes_processed`, then (cinder 0.167.0, live-verified) `eventloop_cycles`, then (cinder 0.168.0, live-verified) `eventloop_duration_sum`, then (cinder 0.169.0, live-verified) `eventloop_duration_cmd_sum`, then (cinder 0.170.0, live-verified) `instantaneous_eventloop_cycles_per_sec`, then (cinder 0.171.0, live-verified) `instantaneous_eventloop_duration_usec`, then (cinder 0.172.0, live-verified) `tracking_total_keys` and `tracking_total_items`, then (cinder 0.173.0, live-verified) `tracking_total_prefixes`, then (cinder 0.174.0, live-verified) `unexpected_error_replies`, then (cinder 0.175.0, live-verified) `dump_payload_sanitizations`, then (cinder 0.176.0, live-verified) `total_net_repl_input_bytes` and `total_net_repl_output_bytes`, then (cinder 0.177.0, live-verified) `instantaneous_input_repl_kbps` and `instantaneous_output_repl_kbps` as floats, then (cinder 0.178.0, live-verified) `concurrent_connections_peak`, then (cinder 0.179.0, live-verified) `rdb_saves`, then (cinder 0.180.0, live-verified) `rdb_changes_since_last_save`, then (cinder 0.181.0, live-verified) `rdb_last_bgsave_time_sec`, then (cinder 0.182.0, live-verified) `rdb_current_bgsave_time_sec`, then (cinder 0.183.0, live-verified) `rdb_last_cow_size`, then (cinder 0.184.0, live-verified) `rdb_last_load_keys_expired`, then (cinder 0.185.0, live-verified) `rdb_last_load_keys_loaded`, then (cinder 0.186.0, live-verified) `aof_enabled`, then (cinder 0.187.0, live-verified) `aof_rewrite_in_progress`, then (cinder 0.188.0, live-verified) `aof_rewrite_scheduled`, then (cinder 0.189.0, live-verified) `aof_last_rewrite_time_sec`, then (cinder 0.190.0, live-verified) `aof_current_rewrite_time_sec`, then (cinder 0.191.0, live-verified) `aof_last_bgrewrite_status`, the rest as integers and that last status as a string, in that wire order: the instantaneous rates are sampled, not cumulative counters — each counter's growth since the oldest sample still inside the last 1.6 s divided by that sample's age, samples of `total_commands_processed`, `total_net_input_bytes` / `total_net_output_bytes` and `total_net_repl_input_bytes` / `total_net_repl_output_bytes` taken where commands are counted at most once every 100 ms into a 16-entry ring with the current counters as the endpoint, so a burst shows at the next INFO; the kbps pair is bytes per second / 1024 with two decimals, as in Redis, this call's request bytes in the input endpoint and its reply not yet in the output one, a reply being counted when written; they read 0 / 0.00 until the window spans 100 ms (at startup or right after a reset) and decay back to 0 once every sample has aged out on an idle server, and whatever the sampled counters count they count (replicated commands and replication-link bytes included, AOF replay not). Then `sync_full` counts full syncs served to a replica connection (SYNC, PSYNC ? -1 asking for one outright, and a PSYNC whose partial resync was refused and fell back to a full sync), `sync_partial_ok` counts PSYNCs answered +CONTINUE from the replication backlog, and `sync_partial_err` counts PSYNCs that named a run id other than `?` and were refused a partial resync — an unknown run id, an offset no longer (or not yet) in the backlog, or an unparseable offset — each of which also counts in `sync_full`, since the replica is then full-synced; a malformed SYNC/PSYNC and one refused at the NOAUTH gate serve no sync and count nothing, and the counters are the primary's, counted where it serves the sync. `total_error_replies` counts dispatched commands whose reply was a top-level error, counted where errorstats sees that reply, so it is the sum of the errorstats counts (save an error whose code found that table full, which still counts here): a queued command counts at EXEC, a replicated command on the replica, an unknown command name under its ERR, and AOF replay never; errors answered outside dispatch (the NOAUTH gate, AUTH's WRONGPASS, HELLO's NOPROTO, a blocking client's UNBLOCKED), successes, and array replies holding error elements a handler built itself count nothing. Then read and write *events* on client sockets, as in Redis, not read/write commands — one per read()/write() that transferred bytes, over the same socket set as the network byte counters (normal clients, replica connections, and this node's link to its primary; MIGRATE's outbound socket counts for neither), so a pipeline that arrives in one read and is answered in one batch write is one of each however many commands it carries, a command arriving in two chunks is two reads, a reply the socket takes in pieces is a write per piece, and an attempt that transfers nothing counts nothing. This call's own request read is already counted and its reply write is not, since a reply is counted when written, not when composed. Then `eventloop_cycles` counts turns of cinder's epoll event loop — one per epoll_wait that returns, timeout turns included, so an idle server still advances it about ten a second (the wait times out every 100 ms for the periodic checks) and a busy one counts a cycle per batch of ready sockets however many commands the batch carries; a wait interrupted by a signal counts nothing, and this call's own cycle is already counted, since the wait that delivered its request returned before it ran (a fresh connection's first INFO reads at least 2: the accept turn and its own). Then `eventloop_duration_sum` is the processing time of the loop's completed cycles in microseconds, as in Redis: a cycle starts where `eventloop_cycles` counts it (epoll_wait returning) and closes just before the next epoll_wait, so the sum covers handling the events a wait returned, the sweep and periodic work at the end of the turn, and the housekeeping at the top of the next — everything the loop does except block in epoll_wait, whose idle time counts nothing, so an idle server's sum barely moves while its cycles advance about ten a second; a cycle still in progress is not in the sum yet, so this call's own cycle is counted in `eventloop_cycles` but its duration lands only when it closes. Then `eventloop_duration_cmd_sum` is the command-execution share of that processing time in microseconds, as in Redis: each dispatched command's execution time summed where commandstats times it, so a queued command lands at EXEC, a replicated command counts on the replica, AOF replay counts nothing, and commands handled outside dispatch — the per-client family, transaction control, a blocking command's wait — add nothing, while an unknown name does run through dispatch and adds its tiny time though it gets no commandstats line; the recorder runs after dispatch, so this call's own INFO is not in its reply's sum and lands from the next INFO on, as with commandstats. Then `instantaneous_eventloop_cycles_per_sec` is the recent cycle rate, as in Redis: sampled from `eventloop_cycles` the same way the ops/net rates are sampled from their counters — a 16-entry ring, at most one sample every 100 ms, the rate the counter's growth since the oldest sample still inside the last 1.6 s divided by that sample's age, the current counter as the endpoint, so this call's own cycle is in it — but its ring is fed where the loop turns rather than where commands are counted, idle timeout turns included, since cycles advance with no command to sample at, so an idle server reads its timeout cadence, about ten a second, not 0, and a burst of sequential commands, a cycle each, drives it well above that; it reads 0 until the window spans 100 ms, at startup or right after a reset. Then `instantaneous_eventloop_duration_usec` is the recent average processing time of a loop cycle in microseconds, as in Redis, read off the same ring — each sample also records `eventloop_duration_sum`, and the average is that sum's growth since the oldest sample still inside the last 1.6 s divided by `eventloop_cycles`' growth over the same span, so it is the mean over the completed cycles in the window (both endpoints sit at a cycle's start, the asking INFO's own cycle counted but its duration not yet in the sum, and the offsets cancel); the blocked epoll_wait is excluded as it is from the sum, so an idle server averages its timeout turns' handling time, far under the 100 ms wait, and it reads 0 until the window spans 100 ms, at startup or right after a reset. Then `tracking_total_keys` / `tracking_total_items` / `tracking_total_prefixes` are the size of the CLIENT TRACKING table, as in Redis, counted live off the connection table when INFO runs (normal clients only — replica connections, this node's outbound link to its primary, and a connection marked dead awaiting the sweep do not count): `tracking_total_keys` is the distinct keys default-mode tracking connections have read and not yet had invalidated (a key two connections track counts once, a key read twice by one connection counts once, misses included — a cached nil goes stale when the key is created; OPTIN/OPTOUT connections contribute the reads CLIENT CACHING actually let them record), `tracking_total_items` is the per-connection entries behind them (that same key tracked by two connections counts twice), and `tracking_total_prefixes` is the distinct BCAST prefixes across broadcast connections (a prefix two connections broadcast on counts once, the shared empty prefix of a BCAST connection with no PREFIX included); BCAST connections keep no read table and contribute to neither of the first two, and default-mode connections contribute no prefixes. A key leaves the first two totals when its invalidation is flushed (a real change, a FLUSHALL/FLUSHDB clearing both), but a prefix survives invalidations and a flush alike; a connection's entries of either kind go with CLIENT TRACKING OFF, a re-issued TRACKING ON, RESET, or disconnect. They are state, not statistics, so kv_config_resetstat leaves all three alone, as it leaves `tracking_clients`. Then `unexpected_error_replies` is the subset of `total_error_replies` whose error came from a command no client asked this node to run — in Redis, errors from an AOF load or from replication, a streamed command that should have applied cleanly because it succeeded on the primary; cinder counts the replication half at the same dispatch point `total_error_replies` uses (a dispatched top-level error while a command streamed from the primary is applying, a live write or a full-sync dump command arriving over the link), so it is always a subset of the total and the two rise together on the replica, a normal client's error (a queued command's at EXEC, an unknown name, a WRONGTYPE) counting in the total only, errors answered outside dispatch in neither, and AOF replay in neither, where Redis also counts its AOF-load errors as unexpected. Then `dump_payload_sanitizations` counts DUMP payloads put through the deep whole-payload validation RESTORE already does — parsed strict into a scratch store and adopted only when the parse is exact, cinder always validating that way with no sanitize-dump-payload config to skip it, but the counter following Redis's default (sanitize-dump-payload clients): only a payload a client asked this node to restore counts, so a RESTORE streamed from the primary or replayed from the AOF is validated the same way and counts nothing; a payload that reaches the parse counts whether adopted or refused as Bad data format, while one refused before the parse (BUSYKEY, checked before the payload is looked at, malformed hex, a wrong version or checksum, or a RESTORE refused on its arguments) counts nothing, and DUMP itself, which only serializes, counts nothing; a queued RESTORE counts at EXEC, and a MIGRATE destination counts the RESTORE it receives as the client request it is. Then `total_net_repl_input_bytes` / `total_net_repl_output_bytes` are the replication share of the server section's net byte counters, counted at the same read/write sites and only for bytes that actually transferred, so each is always a subset of its total: a socket counts while it is a replication socket at the moment of transfer — a replica connection on the primary or this node's outbound link to its primary — while a normal client's bytes count in the totals only and MIGRATE's outbound socket counts in neither pair. That boundary draws the handshake line: on the primary the SYNC/PSYNC request (and any AUTH ahead of it) is read while the connection is still a normal client, so it is not replication input, while everything written back once it is marked a replica — the FULLRESYNC/CONTINUE line, the full-sync dump or backlog replay, the live stream, and the PONG or read-only error answering a replica's PING — is replication output, as is a PING read from the replica after that; on the replica the link is a replication socket from creation, so the AUTH (when masterauth is set) and PSYNC request written on it are replication output and the OK, sync markers, dump, backlog replay and live stream read back are replication input, and replies to streamed commands are discarded and never written, so they add no output; a chained replica counts both sides independently. Then `instantaneous_input_repl_kbps` / `instantaneous_output_repl_kbps` are those replication counters' rates, sampled from them on the same ring and over the same window as the total kbps pair at the top of the section, in the same kilobytes-per-second form (bytes per second / 1024, two decimals): normal client traffic alone leaves both at 0.00 while it moves the total rates, and the asking INFO, a normal client, moves neither endpoint; a primary's streamed writes are its output repl rate and a replica's are its input repl rate, with nothing coming back on either, and a chained replica rates both sides independently; they read 0.00 until the window spans 100 ms and decay back to 0.00 once every sample has aged out. Then `concurrent_connections_peak` is the high-water mark of `connected_clients` — normal clients only, replica connections and this node's outbound link to its primary excluded, a connection already marked dead awaiting the sweep no longer counted — updated in the accept loop right after a new connection joins the table, not sampled at INFO, so a client that connects and disconnects between two INFO calls still moves it, and a connection that later becomes a replica counts at accept, while it is still a normal client, then drops out of `connected_clients` once marked a replica with the peak keeping its count; the outbound link is dialed, not accepted, and never counts, and the asking INFO's own connection is a normal client that can raise it. Then `rdb_saves` counts completed snapshot saves — a `SAVE` that wrote `dump.rdb` or a `BGSAVE` whose worker landed it, counted where the save completes, so a `BGSAVE` still in flight counts nothing yet; a failed save, a `BGSAVE` refused while one is in progress, and the snapshot a replica receives over the replication link (loaded here, not saved here) count nothing. Then `rdb_changes_since_last_save` counts mutating commands propagated since the last snapshot that landed — one per command that actually changed state however many keys it touched (a same-value `SET` counts, a refused `SET NX`, a `DEL` of a missing key, a duplicate `SADD`, reads and errors count nothing, an empty-database `FLUSHALL` counts), a `SAVE` clearing it, a `BGSAVE` clearing only the changes its snapshot held so writes during the save stay counted, a failed save clearing nothing, and AOF replay / snapshot load at startup counting nothing while a write streamed from a primary counts on the replica; it is persistence state, not a statistic, so kv_config_resetstat leaves it standing. Then `rdb_last_bgsave_time_sec` is how long the last BGSAVE took in whole seconds (serializing plus the worker's write), -1 until a BGSAVE finishes in this process; a synchronous `SAVE` does not move it, a BGSAVE that finishes either way records its duration (`last_bgsave_status` says whether it landed), a BGSAVE refused while one is in progress records nothing, and it is persistence state, not a statistic, so kv_config_resetstat leaves it standing. Then `rdb_current_bgsave_time_sec` is how long the BGSAVE now in progress has been running in whole seconds, -1 when none is in progress (0 through its first second; a synchronous `SAVE` is not a background save and does not start it, and once the BGSAVE finishes, landed or failed, it returns to -1 as `rdb_last_bgsave_time_sec` records the span); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing — an in-flight BGSAVE's clock keeps running through the reset. Then `rdb_last_cow_size` is the byte size of the last BGSAVE's copy-on-write memory — cinder does not fork, so the serialized snapshot buffer its worker writes is the counterpart and this is that buffer's length (exactly the landed `dump.rdb` size), 0 until a BGSAVE finishes in this process; a synchronous `SAVE` writes straight to its temp file with no such buffer and does not move it, a BGSAVE that finishes either way installs its buffer's size (`last_bgsave_status` says whether it landed), a snapshot received over the replication link does not move it, and it is persistence state, not a statistic, so kv_config_resetstat leaves it standing. Then `rdb_last_load_keys_expired` is how many keys the snapshot load at startup dropped as already expired — their TTL had passed while the snapshot sat on disk, or a hash left with no field once its fields' expiries had all passed — 0 when there was no snapshot to load; it is set once by that load and never moves again in this process (a `SAVE` or `BGSAVE` is not a load, the AOF replay that follows the load is not one either, and neither is the command stream a replica receives over the replication link), and it is persistence state, not a statistic, so kv_config_resetstat leaves it standing. Then `rdb_last_load_keys_loaded` is how many keys that same startup snapshot load actually restored — a key dropped as already expired counts in `rdb_last_load_keys_expired`, never here, and on a malformed snapshot it is the keys restored before the bad record — 0 when there was no snapshot to load; it is set once by that load and never moves again in this process (a `SAVE` or `BGSAVE` is not a load, the AOF replay that follows the load is not one either — keys it restores or overwrites do not move it — and neither is the command stream a replica receives over the replication link), and it is persistence state, not a statistic, so kv_config_resetstat leaves it standing. Then `aof_enabled` is whether the append-only file is on, as in Redis — always 1 in cinder: the AOF is opened at startup (a server that cannot open it does not start), `CONFIG GET appendonly` answers `yes` and `CONFIG SET appendonly` is refused, so no setting turns it off (`appendfsync` chooses how it syncs, not whether); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at 1. Then `aof_rewrite_in_progress` is whether an AOF rewrite is running, as in Redis — always 0 in cinder: it has no AOF rewrite (no `BGREWRITEAOF`; the AOF is only appended to and replayed, and compaction is the snapshot's job), so no rewrite is ever in flight, during a SAVE or BGSAVE included; it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at 0. Then `aof_rewrite_scheduled` is whether an AOF rewrite is scheduled to run, as in Redis — always 0 in cinder: it has no AOF rewrite to schedule (in Redis a rewrite asked for during a BGSAVE waits for it to finish; cinder's SAVE/BGSAVE schedule no rewrite either); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at 0. Then `aof_last_rewrite_time_sec` is how long the last AOF rewrite took in whole seconds, as in Redis — always -1 in cinder: it has no AOF rewrite, so none has ever finished (in Redis -1 stands until the first rewrite completes; a SAVE or BGSAVE is a snapshot, not a rewrite, and does not move it); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at -1. Then `aof_current_rewrite_time_sec` is how long the in-flight AOF rewrite has been running in whole seconds, as in Redis — always -1 in cinder: it has no AOF rewrite, so none is ever in flight (in Redis -1 stands when no rewrite is running; a SAVE or BGSAVE is a snapshot, not a rewrite, and does not move it); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at -1. Then `aof_last_bgrewrite_status` is whether the last AOF rewrite succeeded, as in Redis — always ok in cinder: it has no AOF rewrite, so none has ever run, let alone failed (in Redis ok stands until a rewrite fails, when it reads err; a SAVE or BGSAVE is a snapshot, not a rewrite, and does not move it); it is persistence state, not a statistic, so kv_config_resetstat leaves it standing at ok. kv_config_resetstat zeroes all fourteen counters, clears the rates' sample windows and resets `concurrent_connections_peak` to the connected-client count at the reset, not to 0, the cycle ring with the counter it samples, its own request read and cycle counted away and its OK the first write after it, so an INFO stats right after a reset reads instantaneous_ops_per_sec 0, instantaneous_input_kbps / instantaneous_output_kbps 0.00, sync counters 0/0/0, total_error_replies 0, unexpected_error_replies 0, dump_payload_sanitizations 0, total_net_repl_input_bytes 0, total_net_repl_output_bytes 0, instantaneous_input_repl_kbps 0.00, instantaneous_output_repl_kbps 0.00, concurrent_connections_peak the connected-client count at the reset, rdb_saves 0, rdb_changes_since_last_save standing at whatever it held (1 through this bridge with no other client connected, raised by any client that has joined since), rdb_last_bgsave_time_sec standing at whatever it held (-1 if no BGSAVE has finished in this process, else its whole seconds), rdb_current_bgsave_time_sec standing at whatever it held (-1 if no BGSAVE is in progress, else its elapsed whole seconds), rdb_last_cow_size standing at whatever it held (0 if no BGSAVE has finished in this process, else the last one's snapshot buffer size in bytes), rdb_last_load_keys_expired standing at whatever it held (the keys the startup snapshot load dropped as already expired, 0 if there was no snapshot to load), rdb_last_load_keys_loaded standing at whatever it held (the keys that same load actually restored, 0 if there was no snapshot to load), aof_enabled standing at 1 (the AOF is always on in cinder), aof_rewrite_in_progress standing at 0 (cinder has no AOF rewrite, so none is ever running), aof_rewrite_scheduled standing at 0 (no AOF rewrite to schedule), aof_last_rewrite_time_sec standing at -1 (no AOF rewrite has ever finished), aof_current_rewrite_time_sec standing at -1 (no AOF rewrite is running), aof_last_bgrewrite_status standing at ok (no AOF rewrite has failed), read/write events 1/1, eventloop_cycles at least 1 — its own cycle, plus any idle timeout turns since the reset (at least 2 through this bridge, whose fresh connection adds its accept turn) — eventloop_duration_sum only the post-reset remainder of the reset's own cycle and any completed cycles since (the reset restarts the in-progress cycle's clock), eventloop_duration_cmd_sum only the reset call's own execution time, which restarts it after the zeroing as CONFIG's commandstats line restarts at the reset call, small numbers of microseconds, not the sums held before it, and instantaneous_eventloop_cycles_per_sec 0 and instantaneous_eventloop_duration_usec 0, their ring cleared with the counters it samples, unless idle turns since the reset have already spanned the 100 ms minimum window. On cinder 0.190.0 and older aof_last_bgrewrite_status is absent rather than invented (the section then ends at aof_current_rewrite_time_sec), as aof_current_rewrite_time_sec is on cinder 0.189.0 and older (the section then ends at aof_last_rewrite_time_sec), as aof_last_rewrite_time_sec is on cinder 0.188.0 and older (the section then ends at aof_rewrite_scheduled), as aof_rewrite_scheduled is on cinder 0.187.0 and older (the section then ends at aof_rewrite_in_progress), as aof_rewrite_in_progress is on cinder 0.186.0 and older (the section then ends at aof_enabled), as aof_enabled is on cinder 0.185.0 and older (the section then ends at rdb_last_load_keys_loaded), as rdb_last_load_keys_loaded is on cinder 0.184.0 and older (the section then ends at rdb_last_load_keys_expired), as rdb_last_load_keys_expired is on cinder 0.183.0 and older (the section then ends at rdb_last_cow_size), as rdb_last_cow_size is on cinder 0.182.0 and older (the section then ends at rdb_current_bgsave_time_sec), as rdb_current_bgsave_time_sec is on cinder 0.181.0 and older (the section then ends at rdb_last_bgsave_time_sec), as rdb_last_bgsave_time_sec is on cinder 0.180.0 and older (the section then ends at rdb_changes_since_last_save), as rdb_changes_since_last_save is on cinder 0.179.0 and older (the section then ends at rdb_saves), as rdb_saves is on cinder 0.178.0 and older (the section then ends at concurrent_connections_peak), as concurrent_connections_peak is on cinder 0.177.0 and older (the section then ends at instantaneous_output_repl_kbps), as instantaneous_input_repl_kbps / instantaneous_output_repl_kbps are on cinder 0.176.0 and older (the section then ends at total_net_repl_output_bytes), as total_net_repl_input_bytes / total_net_repl_output_bytes are on cinder 0.175.0 and older (the section then ends at dump_payload_sanitizations), as dump_payload_sanitizations is on cinder 0.174.0 and older (the section then ends at unexpected_error_replies), as unexpected_error_replies is on cinder 0.173.0 and older (the section then ends at tracking_total_prefixes), as tracking_total_prefixes is on cinder 0.172.0 (the section then ends at tracking_total_items), as tracking_total_keys and tracking_total_items are on cinder 0.171.0 and older, as instantaneous_eventloop_duration_usec is on cinder 0.170.0 and older (the section then ends at instantaneous_eventloop_cycles_per_sec), as instantaneous_eventloop_cycles_per_sec is on cinder 0.169.0 and older, as eventloop_duration_cmd_sum is on cinder 0.168.0 and older, as eventloop_duration_sum is on cinder 0.167.0 and older, as eventloop_cycles is on cinder 0.166.0 and older, as the kbps pair is on cinder 0.165.0 and older, as instantaneous_ops_per_sec is on cinder 0.164.0 and older, as total_error_replies is on cinder 0.163.0 and older and the sync counters are on cinder 0.162.0 and older (the section then holds only the read/write events, and on cinder 0.161.0 and older the whole section is absent rather than empty or zeroed), asking for it failing as not reported, and fields Redis reports that cinder does not track yet are omitted rather than invented. The commandstats section (cinder 0.147.0) holds one `cmdstat_<command>` object per command with recorded calls, in cinder's COMMAND-table order: {\"calls\": n, \"usec\": n, \"usec_per_call\": x.xx, \"rejected_calls\": n, \"failed_calls\": n} (rejected_calls since cinder 0.150.0, failed_calls since 0.149.0, each a real counted zero when reported; an older cinder's line simply has no such field, and it stays absent rather than an invented zero) — calls and total execution microseconds for every command that runs through dispatch (execution only, a queued command counted at EXEC, success or error alike, top-level name only with no subcommand split), whether or not `latency-tracking` is on (that switch gates only the kv_latency_histogram buckets and the latencystats percentiles derived from them, as in Redis); commands handled outside dispatch (the per-client family, transaction control, a blocking command's wait) and unknown command names get no line, except that a command only ever refused at the NOAUTH gate still gets one with calls 0 and usec_per_call 0.0 (a bare HELLO refused that way included). failed_calls counts, of those calls, the ones whose reply was a top-level error, read back from the reply at the same dispatch point errorstats counts it, so a queued command's failure lands at EXEC and an unknown name fails nowhere here though errorstats still counts its ERR; rejected_calls (cinder 0.150.0, live-verified) counts known-command calls refused before execution at the NOAUTH gate on a --requirepass instance — no calls, microseconds, histogram bucket or errorstats count added, an unknown name refused at the gate recording nothing, and HELLO's NOPROTO / AUTH's WRONGPASS counting nowhere; on an older cinder the field is absent rather than an invented zero. The recorder runs after dispatch, so this call is not in its own commandstats reply — it appears from the next one on — and kv_config_resetstat zeroes the section with the histograms, CONFIG's own line restarting at the reset call. The latencystats section (cinder 0.151.0) holds one `latency_percentiles_usec_<command>` object per command with recorded latency, in cinder's COMMAND-table order: {\"p50\": x.xxx, \"p99\": x.xxx, \"p99.9\": x.xxx} by default — the percentile set is kv_config_set's `latency-tracking-info-percentiles` (1 to 16 space-separated percentiles, each above 0 and at most 100, at most 6 decimal places, default `50 99 99.9`; reported in configured order under `p<percentile>` keys, duplicates repeating the key so such a line stays the string cinder sent rather than collapsing) — execution-time percentiles in microseconds, derived from the same per-command histograms kv_latency_histogram reads, so only commands recorded while `latency-tracking` is on get a line (a command only ever refused at the NOAUTH gate, or called only while tracking was off, has none — absent, never invented zero percentiles), turning tracking off freezes the percentiles where they are, this call is not in its own reply, and kv_config_resetstat clears the section with the histograms. On an older cinder the section is absent rather than reported empty or zeroed, and asking for it fails as not reported. A stat line that does not parse cleanly (a repeated field, an empty or underscore-grouped value, or a non-finite nan/inf float JSON cannot carry) stays the string cinder sent rather than keeping the last duplicate or emitting an unserializable number. The errorstats section (cinder 0.148.0) holds one `errorstat_<CODE>` object per error code cinder has answered, in code order: {\"count\": n} — how many dispatched error replies carried that wire code, the first token of the reply (ERR for most cinder errors, a WRONGTYPE reply included since it answers `-ERR WRONGTYPE ...`; BUSYKEY and IOERR where the reply carries those), as in Redis. Errors answered outside dispatch (the NOAUTH gate, AUTH's WRONGPASS, HELLO's NOPROTO) are not counted, an unknown command name counts under ERR, an error-free server answers the section empty, this call itself can add nothing to it (INFO succeeding is not an error), and kv_config_resetstat zeroes it with the other statistics. The keyspace section carries cinder 0.144.0's counters: `keyspace_hits` / `keyspace_misses` count the key lookups commands make (a handler's type check plus the operation on the same key is one lookup, as in Redis, so a SET of a new key is a miss and a GET of it a hit; a repeat lookup with the other outcome, like DEL of the same key twice, counts both), `expired_keys` counts keys removed because their TTL ran out, and `evicted_keys` counts keys the approximate-LRU max-entries eviction dropped; kv_config_resetstat zeroes all four with the other statistics. The server section carries cinder 0.145.0's connection/network counters beside `total_commands_processed`: `total_connections_received` counts sockets accept() took off the listener (the outbound replication link is dialed, not received, so it never counts), and `total_net_input_bytes` / `total_net_output_bytes` count bytes actually read from and written to client sockets — normal clients, replica connections, and this node's link to its primary alike, the same set Redis counts; MIGRATE's outbound socket is not a client and counts for neither. This call counts itself in all three as far as it can: its connection and its request bytes are in, its reply is not, since a reply is counted when written, not when composed; kv_config_resetstat zeroes all three too. A section cinder does not report, both `section` and `sections`, or a malformed `section`/`sections` fails as invalid params and (for the malformed shapes) sends nothing. A read, answering during a kv_client_pause WRITE pause. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "section": {"type": "string"},
                "sections": {
                    "type": "array",
                    "items": {"type": "string"},
                },
            },
        },
    },
    {
        "name": "kv_bgsave",
        "description": "Start a background save of the database: BGSAVE. Takes no arguments. Returns \"Background saving started\" at once — the save runs in the background, so check kv_lastsave afterwards to see when it landed. Unlike SAVE it never blocks the server, so it is safe to call on a live database.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_flushdb",
        "description": "Delete every key in the database: FLUSHDB [ASYNC | SYNC] (cinder 0.124.0). DESTRUCTIVE: this wipes the whole keyspace and cannot be undone. Cinder has only one database, so it does exactly what kv_flushall does. Optional `mode` is \"async\" or \"sync\"; cinder validates the token as Redis does but always flushes synchronously (there is no lazy-free thread), so both answer \"OK\" only once the database is empty — including on an already-empty database. A flush invalidates every WATCH, even one on a key that never existed. Anything but async/sync fails as invalid params and flushes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {"mode": {"type": "string"}},
        },
    },
    {
        "name": "kv_flushall",
        "description": "Delete every key in the database: FLUSHALL [ASYNC | SYNC]. DESTRUCTIVE: this wipes the whole keyspace and cannot be undone. Cinder has only one database, so it does exactly what kv_flushdb does (in Redis FLUSHALL clears every database, FLUSHDB only the selected one). Optional `mode` is \"async\" or \"sync\"; cinder validates the token as Redis does (since 0.124.0 — it used to accept and ignore any arguments) but always flushes synchronously (there is no lazy-free thread), so both answer \"OK\" only once the database is empty — including on an already-empty database. A flush invalidates every WATCH, even one on a key that never existed. Anything but async/sync fails as invalid params and flushes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {"mode": {"type": "string"}},
        },
    },
    {
        "name": "kv_randomkey",
        "description": "The name of a random key in the database: RANDOMKEY (cinder 0.125.0). Takes no arguments. Returns one live key chosen uniformly at random, whatever type it holds, or null when the database is empty — including when its only keys have expired. A read, so it changes nothing and does not disturb a WATCH.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_select",
        "description": "Select the logical database for the connection: SELECT index (cinder 0.126.0). Cinder has only one database, index 0, so index=0 returns \"OK\" and any other integer fails with cinder's \"ERR DB index is out of range\". Honest limit: this bridge opens a short-lived connection per call, so a selection cannot carry over to later tool calls — every tool already talks to database 0, and kv_select changes nothing for them. It exists so an agent or Redis client can verify the one-database surface and get cinder's real answer instead of an invented one. `index` is required and must be an integer; a string, float, or boolean fails as invalid params and sends nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {"index": {"type": "integer"}},
            "required": ["index"],
        },
    },
    {
        "name": "kv_reset",
        "description": "Reset the connection's state: RESET (cinder 0.126.0). Takes no arguments and returns \"RESET\". In cinder it clears the connection's WATCH set, discards any open MULTI, and drops client tracking, the NO-EVICT/NO-TOUCH flags (cinder 0.136.0), and the CLIENT REPLY OFF/SKIP state (cinder 0.137.0, replies come back on and +RESET itself is answered even from reply-off) at once — it is not queued inside a transaction, it ends it. Honest limit: this bridge opens a short-lived connection per call, so there is no connection state here to clear and kv_reset touches neither the keyspace nor any other connection; it verifies the command and returns cinder's real reply. Batchable in a plain kv_batch, but not in an atomic one: a RESET inside MULTI would discard the transaction, so an atomic batch containing kv_reset fails before anything runs.",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_auth",
        "description": "Authenticate the connection: AUTH [username] password (cinder 0.132.0). Takes a required `password` string and an optional `username` string, and returns \"OK\" when the pair matches. Cinder has one user, `default`, whose password is the server's --requirepass value; a wrong password or unknown user fails with WRONGPASS. On a server with no password configured the default user is nopass: `username: \"default\"` with any password answers \"OK\", while omitting `username` (the one-argument AUTH form) fails with cinder's no-password-configured error. Honest limit: this bridge opens a short-lived connection per call, so authenticating here does not carry over to later tool calls — to work against a --requirepass server, set CINDER_PASSWORD (and CINDER_USER if needed) in this server's environment and every connection authenticates itself. kv_auth exists to verify credentials and get cinder's real answer. A non-string password or username fails as invalid params and sends nothing; the password is never echoed back. Batchable, plain and atomic: inside MULTI it queues and authenticates only from EXEC on",
        "inputSchema": {
            "type": "object",
            "properties": {
                "password": {"type": "string"},
                "username": {"type": "string"},
            },
            "required": ["password"],
        },
    },
    {
        "name": "kv_hello",
        "description": "The RESP handshake: HELLO [protover [AUTH username password] [SETNAME name]] (cinder 0.132.0). Returns the handshake as an object: {\"server\": \"cinder\", \"version\": ..., \"proto\": 2, \"id\": connection id, \"mode\": \"standalone\", \"role\": \"master\", \"modules\": []}. `protover` defaults to 2, the only protocol cinder speaks; any other integer fails with NOPROTO. Optional `username` + `password` (both or neither) authenticate inline — on a --requirepass server a bare HELLO without them fails with NOAUTH, and a wrong pair fails with WRONGPASS; on a server with no password configured the default user is nopass, so any password for `default` is accepted. Optional `setname` stores the connection name kv_client_getname reads back (cinder 0.133.0; applied only once the handshake succeeds, so a NOAUTH or WRONGPASS HELLO names nothing, and a name with spaces or newlines is refused) — on this bridge's short-lived connections that name is only visible later in the same atomic kv_batch. A non-integer protover, a lone username or password, or a non-string setname fails as invalid params and sends nothing; the password is never echoed back. Batchable, plain and atomic: inside MULTI it queues and runs at EXEC",
        "inputSchema": {
            "type": "object",
            "properties": {
                "protover": {"type": "integer"},
                "username": {"type": "string"},
                "password": {"type": "string"},
                "setname": {"type": "string"},
            },
        },
    },
    {
        "name": "kv_client_id",
        "description": "The id of this connection: CLIENT ID (cinder 0.133.0). Takes no arguments and returns the connection id as an integer, the same id kv_hello reports as `id` and kv_client_list filters on. Honest limit: this bridge opens a short-lived connection per call, so the id names that call's own connection, which closes when the call returns — it is useful inside an atomic kv_batch (where every op shares one connection, so kv_client_id and a kv_client_list `ids` filter agree) and to verify the command, not as a handle on a lasting session. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_info",
        "description": "Information about this connection: CLIENT INFO (cinder 0.133.0). Takes no arguments and returns cinder's space-separated key=value line parsed into an object: `id`, `addr`, `laddr`, `fd`, `name`, `age` and `idle` (seconds), `flags` (M primary link, S replica, B blocked, x in MULTI, d watched key changed, e NO-EVICT, t tracking, T NO-TOUCH, r REPLY OFF, s REPLY SKIP pending, R tracking redirect target gone, N none; r/s cinder 0.137.0), `db` (always 0), `multi` (queue length, -1 outside MULTI), `qbuf`, `obl`, `events`, `cmd` (last command), `user` (always default), `resp` (always 2), `lib-name`, `lib-ver` and `redir` (the tracking redirect target, -1 when none; cinder 0.136.0). Only fields cinder really tracks are present — no argv-mem, tot-mem, or pub/sub counters are invented. Honest limit: the connection described is this call's own short-lived one; use kv_client_list to see the other connections, and an atomic kv_batch to label this connection (kv_client_setname / kv_client_setinfo) and read the labels back in one transaction. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_list",
        "description": "Information about every connection: CLIENT LIST [TYPE normal|master|replica|pubsub] [ID id ...] (cinder 0.133.0). Returns a list of objects in the same shape as kv_client_info, one per connection, this call's own short-lived connection included. Optional `type` filters by connection kind — `master` is this node's link to its primary, `replica` a replica connection, `pubsub` matches nothing (cinder has no pub/sub) — and optional `ids` (a list of at most 1000 connection ids) keeps only those connections; the two filters combine, and an id no connection has simply matches nothing. At most 1000 connections are returned; a wider list fails instead of truncating. A `type` outside the four, an empty `ids` list, or a non-integer id fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {"type": "string"},
                "ids": {"type": "array",
                        "items": {"type": "integer"}},
            },
        },
    },
    {
        "name": "kv_client_setname",
        "description": "Name this connection: CLIENT SETNAME name (cinder 0.133.0). Takes a required `name` string and returns OK; an empty name clears it, and a name with spaces, newlines, or other control characters fails with cinder's error, so the name can ride unquoted in a kv_client_info / kv_client_list line. Honest limit: this bridge opens a short-lived connection per call, so a name set standalone dies with the call and a later kv_client_getname answers null; inside an atomic kv_batch every op shares one connection, so kv_client_setname followed by kv_client_getname or kv_client_info in the same transaction reads the name back. A non-string name fails as invalid params and sends nothing. Batchable, plain and atomic: inside MULTI it queues and lands only when the transaction runs",
        "inputSchema": {
            "type": "object",
            "properties": {"name": {"type": "string"}},
            "required": ["name"],
        },
    },
    {
        "name": "kv_client_getname",
        "description": "The name of this connection: CLIENT GETNAME (cinder 0.133.0). Takes no arguments and returns the name kv_client_setname (or kv_hello's `setname`) stored, or null when the connection is unnamed. Honest limit: this bridge opens a short-lived connection per call, so standalone this answers null — the name only exists within the call that set it, which means inside one atomic kv_batch (kv_client_setname then kv_client_getname), or in a kv_client_list line for a connection some other client named. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_setinfo",
        "description": "Label this connection with a client library attribute: CLIENT SETINFO lib-name|lib-ver value (cinder 0.133.0). Takes a required `attribute` (\"lib-name\" or \"lib-ver\", the only two Redis accepts, any case) and a required `value` string, and returns OK; an empty value clears the label, and a value with spaces, newlines, or other control characters fails with cinder's error. The labels show as `lib-name` / `lib-ver` in kv_client_info and kv_client_list. Honest limit: this bridge opens a short-lived connection per call, so a label set standalone dies with the call; set it and read it back inside one atomic kv_batch. An attribute outside the two, or a non-string value, fails as invalid params and sends nothing. Batchable, plain and atomic: inside MULTI it queues and lands only when the transaction runs",
        "inputSchema": {
            "type": "object",
            "properties": {
                "attribute": {"type": "string"},
                "value": {"type": "string"},
            },
            "required": ["attribute", "value"],
        },
    },
    {
        "name": "kv_client_kill",
        "description": "Terminate connections: CLIENT KILL (cinder 0.134.0). DESTRUCTIVE: matching connections are closed at once, dropping any MULTI queue, WATCH set, or parked blocking request they held, exactly as a disconnect does; returns how many were killed (0 when nothing matches). Two forms. The old form takes `address` alone, an ip:port as kv_client_list prints it in `addr`, and kills that one connection — including this call's own if the address is its own, after the count has been flushed. The filter form takes any of `id` (a connection id, 1 or more), `type` (\"normal\", \"master\", \"replica\" — \"slave\" accepted as its alias — or \"pubsub\", which matches nothing, cinder has no pub/sub), `user` (only \"default\", cinder's one user, ever matches; the name is case-sensitive), `addr` / `laddr` (the addresses kv_client_list prints), and `max_age_seconds` (0 or more; connections older than that many seconds — 0 matches every connection) — filters combine with AND, so `type: \"normal\"` alone is a broad kill of every normal connection. `skip_me` defaults to true in the filter form, sparing this call's own connection; `skip_me: false` includes it, so a broad filter kills the caller too, after its count (or, in an atomic kv_batch, the EXEC array — the rest of the transaction still runs) has been flushed. At least one selector (`address`, `id`, `type`, `user`, `addr`, `laddr`, or `max_age_seconds`) is required, and `address` cannot combine with the filters or `skip_me`; bad values fail as invalid params and kill nothing. Find targets first with kv_client_list. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "address": {"type": "string"},
                "id": {"type": "integer"},
                "type": {"type": "string"},
                "user": {"type": "string"},
                "addr": {"type": "string"},
                "laddr": {"type": "string"},
                "skip_me": {"type": "boolean"},
                "max_age_seconds": {"type": "integer"},
            },
        },
    },
    {
        "name": "kv_client_pause",
        "description": "Suspend commands from normal clients: CLIENT PAUSE timeout [WRITE|ALL] (cinder 0.135.0). Takes a required `timeout_ms` (integer, 0 or more) and an optional `mode`: \"all\" (the default) holds every command from normal clients unexecuted for that many milliseconds, \"write\" holds only writes so reads keep answering — the failover shape. Returns OK at once; the pause then runs server-wide, this bridge's own later calls included. A held command is not consumed or counted: it waits at the head of its client's input, everything pipelined behind it in order, and runs as if it had arrived when the pause ends, by timeout or kv_client_unpause. CLIENT itself is exempt, as in Redis, so kv_client_unpause / kv_client_list / kv_client_kill always get through, and AUTH / HELLO / QUIT / RESET are exempt too; the replication link and replica connections are exempt, so a primary's stream keeps applying. A second pause never shortens one already running and WRITE never downgrades ALL, so `timeout_ms: 0` does not unpause (and on an unpaused server changes nothing). EXEC is held under WRITE so queued writes cannot sneak past, a write inside MULTI is held before it can queue, and a pause queued in an atomic kv_batch starts at EXEC with the rest of that transaction still running. Parked blocking commands keep their deadlines and key expiry keeps running — only command execution is held. Honest limit: this bridge waits about 5 seconds for a reply, so a non-CLIENT call made during a longer pause fails with a timeout here while cinder still holds the command until the pause ends or its connection drops. A negative or non-integer timeout_ms, or a mode other than write/all, fails as invalid params and pauses nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "timeout_ms": {"type": "integer"},
                "mode": {"type": "string"},
            },
            "required": ["timeout_ms"],
        },
    },
    {
        "name": "kv_client_unpause",
        "description": "Resume commands suspended by kv_client_pause: CLIENT UNPAUSE (cinder 0.135.0). Takes no arguments and returns OK, still OK when nothing is paused. Held commands run as if they had arrived now, in the order each client sent them. CLIENT is exempt from a pause, so this always gets through even while everything else is held (on a --requirepass server the connection must still authenticate first: NOAUTH otherwise). Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_tracking",
        "description": "Server-assisted client-side caching: CLIENT TRACKING ON|OFF [REDIRECT id] [BCAST] [PREFIX prefix ...] [OPTIN] [OPTOUT] [NOLOOP] (cinder 0.136.0). Takes a required `enabled` boolean and returns OK. With tracking on, the keys this connection reads are recorded (misses too) and a real change to one sends an [\"invalidate\", [key, ...]] array on the connection (a flush sends [\"invalidate\", null]); `bcast: true` invalidates by `prefixes` instead (a list of at most 1000 strings, only with bcast; no prefixes means every key), `optin: true` records only reads after kv_client_caching yes, `optout: true` records unless kv_client_caching no (the two cannot combine), `noloop: true` keeps this connection's own writes from invalidating its own cache, and `redirect_id` delivers the invalidate arrays to that other connection instead (it must exist, or cinder errors; redirecting to this connection itself reads back as no redirect). Options with `enabled: false`, prefixes without bcast, optin with optout, or bad values fail as invalid params and change nothing. Honest limit: this bridge opens a short-lived connection per call and never reads invalidate arrays, so tracking set standalone dies with the call and delivers nothing to anyone — inside one atomic kv_batch it composes (tracking, then kv_client_caching, reads, kv_client_trackinginfo / kv_client_getredir) and still dies at EXEC; a redirect_id naming some other live client is the one form with an outside effect, injecting invalidate arrays into that client's reply stream while this connection lives. Batchable, plain and atomic: inside MULTI it queues and lands only when the transaction runs, and queued reads record at EXEC",
        "inputSchema": {
            "type": "object",
            "properties": {
                "enabled": {"type": "boolean"},
                "redirect_id": {"type": "integer"},
                "bcast": {"type": "boolean"},
                "prefixes": {"type": "array",
                             "items": {"type": "string"}},
                "optin": {"type": "boolean"},
                "optout": {"type": "boolean"},
                "noloop": {"type": "boolean"},
            },
            "required": ["enabled"],
        },
    },
    {
        "name": "kv_client_trackinginfo",
        "description": "Tracking status of this connection: CLIENT TRACKINGINFO (cinder 0.136.0). Takes no arguments and returns {\"flags\": [...], \"redirect\": id-or--1, \"prefixes\": [...]} — flags is [\"off\"] when tracking is off, else [\"on\", ...] with any of \"bcast\", \"optin\", \"optout\" and \"noloop\", and prefixes lists the BCAST prefixes (empty unless bcast, where an empty-string prefix means every key). Honest limit: connections here are short-lived, so standalone this always answers off / -1 / []; read it inside the same atomic kv_batch that turned tracking on. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_getredir",
        "description": "The connection tracking invalidations are redirected to: CLIENT GETREDIR (cinder 0.136.0). Takes no arguments and returns that connection id, or -1 when there is no redirect (tracking off, no redirect_id given, or the redirect named this connection itself). Honest limit: connections here are short-lived, so standalone this always answers -1; read it inside the same atomic kv_batch that set the redirect. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_client_caching",
        "description": "Gate the next read's tracking: CLIENT CACHING YES|NO (cinder 0.136.0). Takes a required `enabled` boolean and returns OK: with tracking in optin mode, `enabled: true` records the keys the next read command touches; in optout mode, `enabled: false` leaves the next read unrecorded. Outside optin/optout tracking cinder refuses it (\"CLIENT CACHING can be called only when the client is in OPTIN or OPTOUT mode\"), so standalone — a fresh connection, tracking off — this always fails with that error; it composes inside one atomic kv_batch (kv_client_tracking optin, kv_client_caching, then the read). A non-boolean enabled fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {"enabled": {"type": "boolean"}},
            "required": ["enabled"],
        },
    },
    {
        "name": "kv_client_no_evict",
        "description": "Exempt this connection from client eviction: CLIENT NO-EVICT ON|OFF (cinder 0.136.0). Takes a required `enabled` boolean and returns OK; the flag shows as `e` in kv_client_info / kv_client_list. Honest limit: cinder evicts no clients (there is no maxmemory-clients), so there is nothing to be exempt from — this records the flag and nothing else, and on this bridge's short-lived connections it dies with the call unless set and read back inside one atomic kv_batch. A non-boolean enabled fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {"enabled": {"type": "boolean"}},
            "required": ["enabled"],
        },
    },
    {
        "name": "kv_client_no_touch",
        "description": "Keep this connection's accesses from touching LRU/idle stamps: CLIENT NO-TOUCH ON|OFF (cinder 0.136.0). Takes a required `enabled` boolean and returns OK; the flag shows as `T` in kv_client_info / kv_client_list. With it on, keys this connection reads keep their idle time (kv_object IDLETIME does not restart), for monitoring scans that must not make cold keys look hot; a key it creates still gets its creation stamp. Honest limit: connections here are short-lived, so standalone it dies with the call — inside one atomic kv_batch it lands at EXEC and covers the reads queued after it in that transaction. A non-boolean enabled fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {"enabled": {"type": "boolean"}},
            "required": ["enabled"],
        },
    },
    {
        "name": "kv_client_reply",
        "description": "Control whether cinder answers this connection: CLIENT REPLY ON|OFF|SKIP (cinder 0.137.0). Takes a required `mode` (\"on\", \"off\", or \"skip\", any case) and returns OK. In cinder, ON (the default) answers every command and answers OK itself, OFF answers nothing — not its own OK, not later errors — until ON, and SKIP answers nothing itself and suppresses exactly the next command's reply (a pending SKIP suppresses even a following REPLY ON, chained SKIPs chain); commands still run while suppressed, writes land and replicate, only the reply bytes are dropped, decided when the command starts, tracking invalidations are never suppressed, and kv_reset re-enables replies and answers itself even from OFF. Honest limit: this bridge opens a short-lived connection per call, so no reply state can carry to a later call — standalone (and in a plain kv_batch, one connection per op) an `off` is verified by pipelining CLIENT REPLY ON behind it as a completion marker and returning that marker's OK, and a `skip` by a sacrificial PING the SKIP absorbs ahead of the same marker, instead of waiting out a timeout for a reply cinder will never send; the state then dies with the connection either way, and an answered refusal (NOAUTH on a --requirepass server, where the command never runs) still fails the call. Inside an atomic kv_batch it queues like the rest of the family: each queued REPLY answers OK as an EXEC array element, the EXEC array itself is answered or not by the state when EXEC starts, and the state applies from its place in the queue on (a queued SKIP is consumed by the next queued command, or dies with the connection when queued last) — so an atomic batch's results are never silently swallowed. A mode other than on/off/skip fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {"mode": {"type": "string"}},
            "required": ["mode"],
        },
    },
    {
        "name": "kv_client_unblock",
        "description": "End another connection's blocking command: CLIENT UNBLOCK id [TIMEOUT|ERROR] (cinder 0.137.0). Takes a required `id` (the connection id kv_client_list prints, whose `flags` carry B while it is parked) and an optional `reason`: \"timeout\" (the default) answers the blocked client exactly as its own timeout would (a nil array, a nil bulk for a blocking move), \"error\" answers it -UNBLOCKED instead. Returns 1 when a blocked client was unblocked, 0 when the id names no blocked client — unknown, not blocked, already gone, or 0/negative, which cinder answers 0 rather than erroring. The blocking commands are the blocking pops/moves and XREAD/XREADGROUP BLOCK; there is no WAIT to unblock. Commands pipelined behind the block wait in that connection's buffer until it ends, then run in order behind the blocking reply, so unblocking releases them too — nothing the blocked command was waiting for is consumed. CLIENT is exempt from kv_client_pause, so this lands during a pause (on a --requirepass server the connection must still authenticate first). Find the target first with kv_client_list. A non-integer id or a reason other than timeout/error fails as invalid params and unblocks nothing (cinder validates the reason before the id, and so does this tool). Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "id": {"type": "integer"},
                "reason": {"type": "string"},
            },
            "required": ["id"],
        },
    },
    {
        "name": "kv_client_help",
        "description": "The CLIENT subcommands cinder implements: CLIENT HELP (cinder 0.133.0). Takes no arguments and returns cinder's help as a list of lines. The family is complete: KILL landed in cinder 0.134.0 as kv_client_kill, PAUSE/UNPAUSE in 0.135.0 as kv_client_pause / kv_client_unpause, TRACKING/TRACKINGINFO/GETREDIR/CACHING/NO-EVICT/NO-TOUCH in 0.136.0 as the kv_client_tracking / kv_client_trackinginfo / kv_client_getredir / kv_client_caching / kv_client_no_evict / kv_client_no_touch tools, and REPLY/UNBLOCK in 0.137.0 as kv_client_reply / kv_client_unblock — there is no not-implemented tail left. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_memory_usage",
        "description": "How many bytes a key owns: MEMORY USAGE key [SAMPLES count] (cinder 0.138.0). Takes a required `key` and an optional `samples` count, and answers the exact number of bytes the key's allocations own — the entry and key string, the value's container and its capacity arrays (spare capacity included, it is allocated whether used or not), the index dicts a set/hash/zset carries, each skip-list node at its allocated height, and a stream's entries, groups, consumers and pending entries — or null when the key does not exist or has expired. `samples` is accepted for Redis compatibility and changes nothing: cinder's walk is exact rather than a sampled estimate, so every count (0 meaning all, as in Redis) answers the same number; it is sent only when given. Honest limits: allocator rounding and fragmentation are not counted (cinder uses libc malloc and tracks no per-allocation overhead), and neither are the shared keyspace bucket array or tombstones, which belong to no one key — so this is the key's own footprint, not a share of the process RSS. A read like kv_object: never AOF-logged or replicated, it stamps no access (asking does not reset kv_object IDLETIME or make a cold key look hot to the LRU), invalidates no WATCH, and runs during a kv_client_pause WRITE pause. A non-string key, or a samples that is not an integer of 0 or more, fails as invalid params and sends nothing (cinder would syntax-error a negative count). Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "samples": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_memory_help",
        "description": "The MEMORY subcommands cinder implements: MEMORY HELP (cinder 0.138.0). Takes no arguments and returns cinder's help as a list of lines. USAGE is kv_memory_usage; STATS, DOCTOR, MALLOC-STATS and PURGE are listed as not supported — cinder keeps no allocator statistics and has no allocator to purge, so those subcommands answer that honest error in cinder and are not exposed as tools here rather than dressed up as invented reports. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_config_get",
        "description": "Read cinder's server parameters: CONFIG GET pattern [pattern ...] (cinder 0.139.0). Takes an optional `patterns` list of glob patterns (`*` and `?` only, case-insensitive; at most 1000), defaulting to `[\"*\"]` for every parameter, and answers an object of name to value for the parameters cinder actually has: `port`, `dir`, `databases` (always \"1\"), `appendonly` (always \"yes\"), `appendfsync`, `requirepass`, `masterauth`, `max-entries` (cinder's key-count limit, not Redis's byte-denominated `maxmemory`, which cinder does not have and never lists), `repl-backlog-size`, `threads`, and (cinder 0.140.0) `slowlog-log-slower-than` / `slowlog-max-len`, the kv_slowlog_* threshold and capacity, and (cinder 0.141.0) `latency-monitor-threshold`, the kv_latency_* sampling threshold in milliseconds (0 = disabled), and (cinder 0.142.0) `latency-tracking` (`\"yes\"` by default; while yes, every dispatched command feeds kv_latency_histogram), and `latency-tracking-info-percentiles` (default `\"50 99 99.9\"`, the percentiles kv_info latencystats reports). Each parameter appears once however the patterns overlap, an unmatched pattern contributes nothing (so no match answers an empty object), and a parameter cinder does not implement is absent rather than reported with an invented value. Honest warning: like Redis, cinder answers `requirepass` and `masterauth` in plain text, so a `*` read returns the configured passwords — narrow the patterns when that matters. Values are strings, as cinder sends them. A read: it changes nothing, and answers during a kv_client_pause WRITE pause. A `patterns` that is not a non-empty list of at most 1000 strings fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "patterns": {"type": "array",
                             "items": {"type": "string"}},
            },
        },
    },
    {
        "name": "kv_config_set",
        "description": "Set cinder's server parameters at runtime: CONFIG SET parameter value [parameter value ...] (cinder 0.139.0). Takes a required `parameters` object of parameter names to values (strings, or integers for the numeric ones; at most 100 pairs, at least one) and answers OK. Only nine parameters are settable at runtime: `appendfsync` (`\"always\"` or `\"everysec\"`, any case; `\"no\"` is refused — cinder will not stop fsyncing the AOF), `requirepass` and `masterauth` (an empty string clears; a new `requirepass` gates new connections and kv_reset at once while already-authenticated connections stay authenticated, so setting one this bridge's CINDER_PASSWORD does not match locks later tool calls out with NOAUTH, and clearing one removes the password gate entirely), `max-entries` (a non-negative integer, 0 = unlimited; a lowered limit evicts from the next write on), and (cinder 0.140.0) `slowlog-log-slower-than` (integer microseconds, 0 = log everything, negative = disabled) and `slowlog-max-len` (non-negative, 0 = record nothing; lowering it drops the oldest slow log entries at once), and (cinder 0.141.0) `latency-monitor-threshold` (a non-negative integer number of milliseconds, 0 = disabled; while positive, commands taking at least that long are sampled for kv_latency_latest), and (cinder 0.142.0) `latency-tracking` (`\"yes\"` or `\"no\"`, any case, default `\"yes\"`; `\"no\"` stops kv_latency_histogram recording and freezes kv_info latencystats where it is, the counts already gathered stay, and kv_info commandstats keeps counting either way, as in Redis), and `latency-tracking-info-percentiles` (1 to 16 space-separated percentiles, each above 0 and at most 100, at most 6 decimal places, default `\"50 99 99.9\"`; read back canonicalized — trailing zeros dropped, `.5` as `0.5` — order and duplicates kept; it changes only which percentiles kv_info latencystats reports, the histograms keep recording either way). `port`, `dir`, `databases`, `appendonly`, `repl-backlog-size` and `threads` are fixed at startup and answer cinder's error naming the startup flag; an unknown parameter (Redis's `maxmemory` included) is cinder's Unknown option error. Every pair is validated before any is applied, so one bad pair changes nothing. Per-node admin state: never AOF-logged or replicated, and it does not persist across a restart; held during a kv_client_pause WRITE pause like other writes. Parameter names and values are cinder's to judge — only a malformed `parameters` object fails as invalid params before anything is sent, and its values are never echoed in an error. Batchable, plain and atomic (inside MULTI it queues and lands at EXEC)",
        "inputSchema": {
            "type": "object",
            "properties": {
                "parameters": {"type": "object"},
            },
            "required": ["parameters"],
        },
    },
    {
        "name": "kv_config_resetstat",
        "description": "Zero cinder's cumulative statistics: CONFIG RESETSTAT (cinder 0.143.0). Takes no arguments and answers OK. It zeroes exactly the statistics cinder actually keeps: INFO's total_commands_processed, the per-command latency histograms kv_latency_histogram reads and (cinder 0.147.0) the INFO commandstats lines kv_info reports (failed_calls, cinder 0.149.0, and rejected_calls since cinder 0.150.0, zeroed with the rest of each line) and (cinder 0.148.0) its errorstats lines and (cinder 0.151.0) its latencystats lines (cleared with the histograms they are derived from), threadpool_jobs_completed, aof_flushes_completed, and (cinder 0.144.0) the keyspace counters kv_info reports — keyspace_hits, keyspace_misses, expired_keys and evicted_keys — and (cinder 0.145.0) the connection/network counters beside total_commands_processed: total_connections_received, total_net_input_bytes and total_net_output_bytes, and (cinder 0.162.0, live-verified) the INFO stats read/write event counters total_reads_processed and total_writes_processed and (cinder 0.163.0, live-verified) its replication-sync counters sync_full, sync_partial_ok and sync_partial_err and (cinder 0.164.0, live-verified) total_error_replies and (cinder 0.174.0, live-verified) unexpected_error_replies, its subset streamed from a primary, and (cinder 0.175.0, live-verified) dump_payload_sanitizations, the client RESTORE payloads put through deep validation, and (cinder 0.176.0, live-verified) total_net_repl_input_bytes / total_net_repl_output_bytes, the replication share of the net byte counters, and (cinder 0.165.0, live-verified) it clears the sample window behind instantaneous_ops_per_sec and (cinder 0.166.0, live-verified) instantaneous_input_kbps / instantaneous_output_kbps and (cinder 0.177.0, live-verified) instantaneous_input_repl_kbps / instantaneous_output_repl_kbps, the replication counters' rates off the same window, and (cinder 0.167.0, live-verified) the INFO stats eventloop_cycles counter and (cinder 0.168.0, live-verified) its eventloop_duration_sum (the in-progress cycle's clock restarts at the reset, so only its post-reset remainder is added when it closes) and (cinder 0.169.0, live-verified) its eventloop_duration_cmd_sum (the reset call's own execution then restarts it, as CONFIG's commandstats line restarts at the reset call), and (cinder 0.170.0, live-verified) it clears the sample ring behind instantaneous_eventloop_cycles_per_sec with the eventloop_cycles counter it samples, and (cinder 0.171.0, live-verified) instantaneous_eventloop_duration_usec with it, read off the same ring, and (cinder 0.179.0, live-verified) rdb_saves, the completed snapshot saves (a SAVE that wrote dump.rdb or a BGSAVE whose worker landed it; last-save state stands, and a save in flight across the reset counts when it lands, in the new window), and (cinder 0.178.0, live-verified) it resets concurrent_connections_peak, the high-water mark of connected_clients, to the connected-client count at the reset, not to 0: the clients still connected (this call's own connection among them) are the new window's peak until more arrive. Nothing else moves: the slow log and the latency monitor keep their entries and samples (they have their own kv_slowlog_reset / kv_latency_reset, as in Redis), and uptime, key count, replication offsets/backlog, last-save state, (cinder 0.180.0, live-verified) rdb_changes_since_last_save (mutating commands propagated since the last snapshot that landed; persistence state, not a statistic — only a landed SAVE/BGSAVE clears it, and only the changes its snapshot held) and (cinder 0.181.0, live-verified) rdb_last_bgsave_time_sec (how long the last BGSAVE took in whole seconds, -1 until one finishes in this process; persistence state, not a statistic — only a BGSAVE that finishes, landed or failed, moves it, a synchronous SAVE does not) and (cinder 0.182.0, live-verified) rdb_current_bgsave_time_sec (how long the BGSAVE now in progress has been running in whole seconds, -1 when none is in progress; persistence state, not a statistic — the reset does not zero it or stop an in-flight BGSAVE's clock) and (cinder 0.183.0, live-verified) rdb_last_cow_size (the byte size of the last BGSAVE's serialized snapshot buffer, cinder's copy-on-write counterpart since it does not fork, 0 until one finishes in this process; persistence state, not a statistic — only a BGSAVE that finishes, landed or failed, moves it, a synchronous SAVE does not) and (cinder 0.184.0, live-verified) rdb_last_load_keys_expired (how many keys the snapshot load at startup dropped as already expired, 0 when there was no snapshot to load; persistence state, not a statistic — set once by that load, a SAVE or BGSAVE does not move it) and (cinder 0.185.0, live-verified) rdb_last_load_keys_loaded (how many keys that same load actually restored, 0 when there was no snapshot to load, a key dropped as already expired counting in rdb_last_load_keys_expired, never here; persistence state, not a statistic — set once by that load, a SAVE or BGSAVE does not move it, and neither does the AOF replay that follows the load) and (cinder 0.186.0, live-verified) aof_enabled (whether the append-only file is on, always 1 in cinder — the AOF is opened at startup, CONFIG GET appendonly answers yes and CONFIG SET appendonly is refused, so nothing turns it off; persistence state, not a statistic) and (cinder 0.187.0, live-verified) aof_rewrite_in_progress (whether an AOF rewrite is running, always 0 in cinder — it has no AOF rewrite, no BGREWRITEAOF, the AOF only appended to and replayed, so none is ever in flight, SAVE/BGSAVE included; persistence state, not a statistic) and (cinder 0.188.0, live-verified) aof_rewrite_scheduled (whether an AOF rewrite is scheduled to run, always 0 in cinder — it has no AOF rewrite to schedule, SAVE/BGSAVE schedule none either; persistence state, not a statistic) and (cinder 0.189.0, live-verified) aof_last_rewrite_time_sec (how long the last AOF rewrite took in whole seconds, always -1 in cinder — it has no AOF rewrite, so none has ever finished, SAVE/BGSAVE are snapshots and do not move it; persistence state, not a statistic) and (cinder 0.190.0, live-verified) aof_current_rewrite_time_sec (how long the in-flight AOF rewrite has been running in whole seconds, always -1 in cinder — it has no AOF rewrite, so none is ever in flight, SAVE/BGSAVE are snapshots and do not move it; persistence state, not a statistic) and (cinder 0.191.0, live-verified) aof_last_bgrewrite_status (whether the last AOF rewrite succeeded, always ok in cinder — it has no AOF rewrite, so none has ever run, let alone failed, SAVE/BGSAVE are snapshots and do not move it; persistence state, not a statistic) and (cinder 0.153.0) the INFO clients counts (connected_clients/blocked_clients, tracking_clients since cinder 0.154.0, watching_clients since 0.155.0, total_watching_keys since 0.156.0, total_blocking_keys since 0.157.0, total_blocking_keys_on_nokey since 0.158.0, clients_in_timeout_table since 0.159.0, live-verified, client_recent_max_input_buffer since cinder 0.160.0, live-verified, client_recent_max_output_buffer since 0.161.0, live-verified, live connection state) and (cinder 0.172.0, live-verified) the INFO stats tracking totals tracking_total_keys / tracking_total_items and (cinder 0.173.0, live-verified) tracking_total_prefixes, the live CLIENT TRACKING table's size, are state, not statistics, so they stand. The reset counts itself away — the next INFO reads total_commands_processed:1, itself — while CONFIG's own histogram and commandstats line restart at this call, since the recorder runs after dispatch; its own request bytes are counted away with the rest and its OK is the first output bytes after it, so an INFO right after reads its own request as the input total (and, on a fresh connection, itself as the one connection received), a reply being counted when written, not when composed; likewise an INFO stats right after reads instantaneous_ops_per_sec:0, instantaneous_input_kbps:0.00, instantaneous_output_kbps:0.00, sync_full:0, sync_partial_ok:0, sync_partial_err:0, total_error_replies:0, unexpected_error_replies:0, dump_payload_sanitizations:0, total_net_repl_input_bytes:0, total_net_repl_output_bytes:0, instantaneous_input_repl_kbps:0.00, instantaneous_output_repl_kbps:0.00, rdb_saves:0 and concurrent_connections_peak:1 (the connected-client count at the reset, this bridge's reset connection alone; more with other clients connected, and raised by any client joining since), rdb_last_bgsave_time_sec standing at whatever it held (-1 if no BGSAVE has finished in this process) and rdb_current_bgsave_time_sec standing at whatever it held (-1 if no BGSAVE is in progress) and rdb_last_cow_size standing at whatever it held (0 if no BGSAVE has finished in this process) and rdb_last_load_keys_expired standing at whatever it held (0 if there was no snapshot to load at startup) beside total_reads_processed:1 and total_writes_processed:1, its own request read and the reset's OK write, eventloop_cycles at least 1 — its own cycle, the reset's cycle counted away, plus any idle timeout turns since (at least 2 on a fresh connection, its accept turn included) — and instantaneous_eventloop_cycles_per_sec:0 and instantaneous_eventloop_duration_usec:0, their ring cleared, unless idle turns since the reset have already spanned the 100 ms minimum window. Per-node admin state: never AOF-logged or replicated, not persisted. Held during a kv_client_pause WRITE pause like other writes. Batchable, plain and atomic (inside MULTI it queues and lands at EXEC, clearing the histograms, commandstats and errorstats of commands queued before it)",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_config_help",
        "description": "The CONFIG subcommands cinder implements: CONFIG HELP (cinder 0.139.0). Takes no arguments and returns cinder's help as a list of lines. GET is kv_config_get, SET is kv_config_set and (cinder 0.143.0) RESETSTAT is kv_config_resetstat; REWRITE is listed as not supported — there is no config file to rewrite since settings come from the command line — so that subcommand answers that honest error in cinder and is not exposed as a tool here rather than dressed up as a pretend success. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_slowlog_get",
        "description": "The newest slow log entries: SLOWLOG GET [count] (cinder 0.140.0). Takes an optional `count` (at most 1000; a negative count means every entry, 0 means none) and answers the newest entries first — 10 by default, as cinder does — each as an object with `id`, `timestamp` (Unix seconds, when the command finished), `duration_us` (execution microseconds; network and reply time are not measured, and a queued command is timed when EXEC runs it), `command` (the argument list as recorded: at most 32 arguments, each truncated past 128 bytes with a '... (N more bytes)' suffix, so a huge value cannot bloat the log — and a recorded SET or AUTH argument is in there in plain text, so treat entries as sensitive), `client_addr` (the ip:port that ran it) and `client_name` (empty when unnamed). What gets recorded is set by kv_config_set: `slowlog-log-slower-than` (default 10000 microseconds, 0 logs everything, negative disables) and `slowlog-max-len` (default 128, 0 records nothing, the newest kept). SLOWLOG itself is never recorded, and neither are the per-client family (CLIENT/AUTH/HELLO), transaction control, or the blocking commands, whose wait is not execution; a command that errored is recorded like any other, and a command applied from the replication link is recorded on the replica with the primary's address. Ids increase for the life of the process and are not reset by kv_slowlog_reset. Per-node admin state: never AOF-logged or replicated, not persisted across a restart. A read: it changes nothing and answers during a kv_client_pause WRITE pause. A `count` that is not an integer, or over 1000, fails as invalid params and sends nothing; a log holding more than 1000 entries asked for all at once fails the same way — pass a count. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "count": {"type": "integer"},
            },
        },
    },
    {
        "name": "kv_slowlog_len",
        "description": "How many entries the slow log holds: SLOWLOG LEN (cinder 0.140.0). Takes no arguments and answers the entry count, at most the `slowlog-max-len` capacity kv_config_set controls (default 128). A read: it changes nothing, is itself never recorded, and answers during a kv_client_pause WRITE pause. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_slowlog_reset",
        "description": "Drop every slow log entry: SLOWLOG RESET (cinder 0.140.0). Takes no arguments and answers OK. The entries are gone for good — there is no undo and nothing is persisted — but entry ids keep increasing, so a gap in ids afterwards means a reset (or trimming at the `slowlog-max-len` capacity), not lost data. No key changes, and the threshold and capacity (kv_config_set's `slowlog-log-slower-than` / `slowlog-max-len`) are untouched. Per-node admin state: never AOF-logged or replicated. Held during a kv_client_pause WRITE pause like other writes. Batchable, plain and atomic (inside MULTI it queues and lands at EXEC)",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_slowlog_help",
        "description": "The SLOWLOG subcommands cinder implements: SLOWLOG HELP (cinder 0.140.0). Takes no arguments and returns cinder's help as a list of lines. GET is kv_slowlog_get, LEN is kv_slowlog_len and RESET is kv_slowlog_reset — the family is complete, with no not-implemented tail; the threshold and capacity are kv_config_set's `slowlog-log-slower-than` and `slowlog-max-len` parameters. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_latency_latest",
        "description": "The latest latency sample of every event that has samples: LATENCY LATEST (cinder 0.141.0). Takes no arguments and answers a list of objects with `event`, `timestamp` (Unix seconds, when the sampled command finished), `latest_ms` and `max_ms` (the highest since the last reset), in whole milliseconds. Sampling is off until kv_config_set's `latency-monitor-threshold` (milliseconds, default 0 = disabled, as in Redis) is set positive; then a command whose execution (dispatch only, as for kv_slowlog_get: no network or reply time, and a queued command is timed when EXEC runs it) takes at least that long adds a sample to the `command` event, keeping the newest 160. `command` is the only event cinder measures: there is no fork to time and the AOF fsync runs on the flush thread, so Redis's `fork` / `aof-fsync` events are never invented and never appear. LATENCY itself is never sampled, and neither are the per-client family (CLIENT/AUTH/HELLO), transaction control, or the blocking commands, whose wait is not execution; a command that errored is sampled like any other, and a command applied from the replication link is sampled on the replica. Per-node admin state: never AOF-logged or replicated, not persisted across a restart. A read: it changes nothing and answers during a kv_client_pause WRITE pause. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_latency_history",
        "description": "One latency event's samples, oldest first: LATENCY HISTORY event (cinder 0.141.0). Takes a required `event` string (case-insensitive) and answers its samples as objects with `timestamp` (Unix seconds) and `latency_ms` (whole milliseconds), at most the newest 160 cinder keeps. An unknown event, or one with no samples, answers an empty list: cinder only measures `command` (sampling while kv_config_set's `latency-monitor-threshold` is positive), so Redis's `fork` / `aof-fsync` answer [] rather than invented samples. A read: it changes nothing and answers during a kv_client_pause WRITE pause. A missing, empty, or non-string `event` fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "event": {"type": "string"},
            },
            "required": ["event"],
        },
    },
    {
        "name": "kv_latency_graph",
        "description": "An ASCII graph of one latency event's samples: LATENCY GRAPH event (cinder 0.141.0). Takes a required `event` string (case-insensitive) and returns cinder's graph as text: a `command - high H ms, low L ms (all time high M ms)` header (the all-time high is the highest since the last reset), a blank line, then one bar per sample, oldest first, scaled so the highest sample is 60 columns. An event with no samples, unknown ones included, is cinder's error (`No latency samples available for event '...'`, as in Redis), not an empty graph: cinder only measures `command`, so `fork` / `aof-fsync` always error. A read: it changes nothing and answers (or errors) during a kv_client_pause WRITE pause. A missing, empty, or non-string `event` fails as invalid params and sends nothing. Batchable, plain and atomic (inside MULTI the no-samples error is recorded in place)",
        "inputSchema": {
            "type": "object",
            "properties": {
                "event": {"type": "string"},
            },
            "required": ["event"],
        },
    },
    {
        "name": "kv_latency_doctor",
        "description": "A short human-readable latency report: LATENCY DOCTOR (cinder 0.141.0). Takes no arguments and returns cinder's report as text: that monitoring is disabled (kv_config_set's `latency-monitor-threshold` is 0, the default), that no event at or above the threshold has been observed since the last reset, or per event its sample count, latest and highest latency, pointing at kv_slowlog_get for the commands behind the spikes. `command` is the only event cinder measures. A read: it changes nothing and answers during a kv_client_pause WRITE pause. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_latency_reset",
        "description": "Drop latency samples: LATENCY RESET [event ...] (cinder 0.141.0). Takes an optional `events` list (non-empty when given, at most 1000 non-empty strings, case-insensitive; omit it to reset every event) and answers how many events were reset. An event counts once it has ever recorded a sample and keeps counting on later resets, as in Redis, while an unknown event counts for nothing; a name listed twice counts twice, though its samples drop once. The samples and the since-reset maximum are gone for good (nothing is persisted), but the event stays known, and the `latency-monitor-threshold` kv_config_set controls is untouched; kv_latency_histogram counts are not cleared either, as in Redis — kv_config_resetstat is their reset. Per-node admin state: never AOF-logged or replicated. Held during a kv_client_pause WRITE pause like other writes. An `events` that is not a non-empty list of at most 1000 non-empty strings fails as invalid params and sends nothing. Batchable, plain and atomic (inside MULTI it queues and lands at EXEC)",
        "inputSchema": {
            "type": "object",
            "properties": {
                "events": {
                    "type": "array",
                    "items": {"type": "string"},
                },
            },
        },
    },
    {
        "name": "kv_latency_histogram",
        "description": "Per-command latency histograms: LATENCY HISTOGRAM [command ...] (cinder 0.142.0). Takes an optional `commands` list (non-empty when given, at most 1000 non-empty strings, case-insensitive; omit it for every command with recorded calls, in cinder's COMMAND-table order) and answers a list of objects with `command` (lower-case, top-level name only — cinder does not split subcommands the way Redis splits `config|get`, so CONFIG is one histogram and `config|get` matches nothing), `calls`, and `histogram`: a list of `bucket_us` / `cumulative_count` objects, empty buckets left out. Buckets are powers of two microseconds (1, 2, 4, ... 2^30); a call lands in the smallest bucket at or above its execution duration (dispatch only, as for kv_slowlog_get: no network or reply time, a queued command timed when EXEC runs it, a replicated command counted on the replica, AOF replay never), the top bucket also catching anything slower, so the cumulative counts always end at `calls`. Recording is on by default: while kv_config_set's `latency-tracking` is `yes` every dispatched command adds to its histogram, success or error alike, LATENCY and SLOWLOG themselves included (this very call shows up from the next histogram on), whether or not it crossed the `latency-monitor-threshold`; turning tracking `no` stops recording and the counts already gathered stay, kv_info's latencystats percentiles freezing with them (kv_info's commandstats section keeps counting calls and microseconds either way, as in Redis), and kv_latency_reset does not clear them — kv_config_resetstat (cinder 0.143.0) is the reset; otherwise they live for the life of the process, per node, never AOF-logged or replicated. Commands handled outside dispatch (the per-client family CLIENT/AUTH/HELLO, transaction control, a blocking command's wait — though a blocking command queued in MULTI records its single try at EXEC) and unknown command names get no histogram. Named commands answer in the order asked, each once however often named; an unknown name or one with no calls is left out, so asking only for those answers []. A read: it changes nothing and answers during a kv_client_pause WRITE pause. A `commands` that is not a non-empty list of at most 1000 non-empty strings fails as invalid params and sends nothing. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {
                "commands": {
                    "type": "array",
                    "items": {"type": "string"},
                },
            },
        },
    },
    {
        "name": "kv_latency_help",
        "description": "The LATENCY subcommands cinder implements: LATENCY HELP (cinder 0.141.0). Takes no arguments and returns cinder's help as a list of lines. LATEST is kv_latency_latest, HISTORY is kv_latency_history, GRAPH is kv_latency_graph, DOCTOR is kv_latency_doctor and RESET is kv_latency_reset and (cinder 0.142.0) HISTOGRAM is kv_latency_histogram — the family is complete, with no not-implemented tail; the sampling threshold is kv_config_set's `latency-monitor-threshold` parameter and histogram recording its `latency-tracking` parameter. Batchable, plain and atomic",
        "inputSchema": {
            "type": "object",
            "properties": {},
        },
    },
    {
        "name": "kv_sort",
        "description": "Sort the elements of a list, set, or sorted set: SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA] [STORE destination] (cinder 0.128.0). Numeric ascending by default — every element must parse as a number, checked over the whole key before any limit applies, or the call fails with cinder's \"One or more scores can't be converted into double\" — with `alpha=true` for bytewise order instead, and `sort` \"asc\" (the default) or \"desc\" for the exact reverse. A sorted set sorts by its members, not their scores. `by` sorts by external weights instead: the first `*` in the pattern is replaced by the element to name a key (\"weight:*\"), and a `->field` after it reads that field of a hash (\"user:*->score\"); a missing or wrong-type weight counts as 0 numerically and sorts before any present value under `alpha`, and a non-numeric weight fails like a non-numeric element. A `by` pattern with no `*` (\"nosort\") skips sorting: a list keeps its order and a sorted set its score order, `desc` reversing either, while a set stored with `store` is forced alpha order so the stored list is deterministic. `get` is a list of patterns (at most 1000) answering one value per element in the slice, in pattern order — \"#\" is the element itself, \"user:*->name\" reads a hash field, and a missing or wrong-type lookup, or a pattern with no `*`, answers null; without `get` the elements themselves are answered. `offset` / `count` page through the ordered result (offset defaults to 0 and a negative offset is clamped to 0; count defaults to all the rest and a negative count means the same); at most 1000 values are returned, so narrow the count for a larger key or fewer `get` patterns. A missing key answers an empty list; a string, hash, or stream key fails with WRONGTYPE. With `store`, the answered values are written to that destination as a list instead of being returned, and the call answers how many were stored: it overwrites whatever the destination held and clears its TTL, an empty slice deletes the destination instead, a null `get` value is stored as an empty string, and the destination may be the source key or a `by` / `get` key. Without `store` it is a read and changes nothing",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "sort": {"type": "string"},
                "alpha": {"type": "boolean"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
                "by": {"type": "string"},
                "get": {"type": "array",
                        "items": {"type": "string"}},
                "store": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_sort_ro",
        "description": "Sort the elements of a list, set, or sorted set, read-only: SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC | DESC] [ALPHA] (cinder 0.129.0). Exactly the same sort as kv_sort — numeric ascending by default with every element (or `by` weight) required to parse as a number, `alpha=true` for bytewise order, `sort` \"asc\" (the default) or \"desc\", `by` / `get` patterns with hash fields and `by` \"nosort\" keeping list or sorted-set score order, and `offset` / `count` paging with at most 1000 values returned — but no `store`: cinder refuses STORE on the read-only variant (\"STORE is not compatible with the read-only variant\"), so the tool rejects a `store` argument before anything is sent; use kv_sort to store the slice. The command never writes, never logs to the AOF, and never replicates, so it is safe to run on a replica. A missing key answers an empty list; a string, hash, or stream key fails with WRONGTYPE",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "sort": {"type": "string"},
                "alpha": {"type": "boolean"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
                "by": {"type": "string"},
                "get": {"type": "array",
                        "items": {"type": "string"}},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_dump",
        "description": "Serialize the value at a key: DUMP key (cinder 0.130.0). Answers a hex payload string that kv_restore can recreate the value from, whatever type the key holds, or null when the key does not exist (or has expired). The payload is cinder's own snapshot encoding with a format-version and CRC64 trailer, hex-encoded so it survives as an ordinary command argument — a Redis DUMP payload does not restore here, and vice versa. A hash field's expiry rides along in the payload; the key's own TTL does not, kv_restore takes its own. A read, so it changes nothing and does not disturb a WATCH",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_restore",
        "description": "Recreate a value from a kv_dump payload: RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds] (cinder 0.130.0). `payload` is the hex string kv_dump answered; `ttl_ms` is the new key's lifetime in milliseconds (0, the default, means no expiry), or an absolute Unix time in milliseconds with `absttl: true` (0 still means no expiry, and an absolute time already past restores a key that is already gone). An existing key without `replace: true` fails with BUSYKEY, checked before the payload is looked at; with replace it is overwritten whatever it held. A bad payload fails (\"DUMP payload version or checksum are wrong\", or \"Bad data format\") and changes nothing, destination included, even with replace. A client payload that reaches the whole-payload parse counts in kv_info stats' dump_payload_sanitizations (cinder 0.175.0, live-verified), adopted or refused as Bad data format; one refused before the parse (BUSYKEY, malformed hex, a wrong version or checksum, or refused arguments) counts nothing, and kv_config_resetstat zeroes the counter. `idle_time_seconds` backdates the idle time kv_object reports. There is no freq: cinder evicts by LRU, not LFU, and refuses FREQ, so a `freq` argument fails as invalid params and sends nothing. Answers OK",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "payload": {"type": "string"},
                "ttl_ms": {"type": "integer"},
                "replace": {"type": "boolean"},
                "absttl": {"type": "boolean"},
                "idle_time_seconds": {"type": "integer"},
            },
            "required": ["key", "payload"],
        },
    },
    {
        "name": "kv_migrate",
        "description": "Move keys to another cinder instance: MIGRATE host port key destination-db timeout [COPY] [REPLACE] [AUTH password | AUTH2 user password] [KEYS key ...] (cinder 0.131.0). DESTRUCTIVE: without `copy: true` each migrated key is deleted here once the destination confirms it, so the data leaves this instance — there is no undo. Takes `host` and `port` of the destination, exactly one of `key` (one key) or `keys` (a list of at most 1000, sent as the KEYS form), `destination_db` (default 0; cinder has only database 0, so any other index fails with the destination's out-of-range error wrapped as \"Target instance replied with error: ...\") and `timeout_ms` (default 1000, at most 4000: the socket to cinder times out after 5 seconds, so a longer wait would die as a connection error instead of cinder's own IOERR). Answers \"OK\" when every existing key landed, or \"NOKEY\" when none of the named keys exist (or all have expired) — then the destination is never even contacted. Missing keys in a `keys` list are skipped. The value moves whole, whatever type it holds, with its remaining TTL and any hash-field expiries. Without `replace: true` a key the destination already holds fails the call with the destination's BUSYKEY wrapped as \"Target instance replied with error: BUSYKEY ...\" and that key stays here; with replace it overwrites whatever the destination held. Keys move one at a time in list order, not atomically: if a later key fails, the earlier ones have already moved (and, without copy, are already deleted here). An unreachable destination fails with IOERR and every key stays here. `auth` sends AUTH password to the destination, `auth_user` with `auth_password` sends AUTH2 — the two forms cannot combine; since cinder 0.132.0 a destination started with --requirepass accepts the migration when the password matches, while a destination with no password configured refuses the AUTH (wrapped) and nothing moves. Never migrate to this same instance: cinder is single-threaded, so it cannot answer itself and the call blocks until the timeout, then fails with IOERR, keys intact. Bad arguments (a non-string host, a port outside 1-65535, both or neither of key/keys, an empty keys list, a negative destination_db, a timeout_ms outside 0-4000, non-boolean copy/replace) fail as invalid params and send nothing",
        "inputSchema": {
            "type": "object",
            "properties": {
                "host": {"type": "string"},
                "port": {"type": "integer"},
                "key": {"type": "string"},
                "keys": {"type": "array",
                         "items": {"type": "string"}},
                "destination_db": {"type": "integer"},
                "timeout_ms": {"type": "integer"},
                "copy": {"type": "boolean"},
                "replace": {"type": "boolean"},
                "auth": {"type": "string"},
                "auth_user": {"type": "string"},
                "auth_password": {"type": "string"},
            },
            "required": ["host", "port"],
        },
    },
    {
        "name": "kv_incr",
        "description": "Increment the integer stored at a key by a given amount (default 1).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "by": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_ttl",
        "description": "Seconds until a key expires. -1 means no expiry, -2 means the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_pttl",
        "description": "Milliseconds until a key expires. -1 means no expiry, -2 means the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_exists",
        "description": "Check whether one key, or several at once, exist: EXISTS key [key ...]. Takes `key` for one key, or `keys` as a list of key names (at most 1000) — exactly one of the two. Returns the number of the keys that exist; a key named twice counts twice.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
        },
    },
    {
        "name": "kv_type",
        "description": "The type of the value stored at a key: TYPE key. Returns \"string\", \"list\", \"set\", \"hash\", \"zset\" or \"stream\"; \"none\" when the key does not exist (or has expired). A HyperLogLog key reads as \"string\" and a geo key as \"zset\", as in Redis. One native TYPE command (cinder has had it since 0.98.0); a read, so it changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_expire",
        "description": "Set a key to expire after a number of seconds: EXPIRE key seconds [NX | XX | GT | LT]. Returns 1 if the timeout was set, 0 if the key does not exist. `condition` is \"nx\" (only when the key has no expiry), \"xx\" (only when it already has one), \"gt\" (only when the new expiry is later than the current one) or \"lt\" (only when it is sooner); a key with no expiry counts as never expiring, so gt never applies to it and lt always does. A timeout of 0 deletes the key at once and still returns 1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "seconds": {"type": "integer"},
                "condition": {"type": "string"},
            },
            "required": ["key", "seconds"],
        },
    },
    {
        "name": "kv_pexpire",
        "description": "Set a key to expire after a number of milliseconds: PEXPIRE key milliseconds [NX | XX | GT | LT]. Returns 1 if the timeout was set, 0 if the key does not exist. `condition` is \"nx\" (only when the key has no expiry), \"xx\" (only when it already has one), \"gt\" (only when the new expiry is later than the current one) or \"lt\" (only when it is sooner); a key with no expiry counts as never expiring, so gt never applies to it and lt always does. A timeout of 0 deletes the key at once and still returns 1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "milliseconds": {"type": "integer"},
                "condition": {"type": "string"},
            },
            "required": ["key", "milliseconds"],
        },
    },
    {
        "name": "kv_expireat",
        "description": "Set a key to expire at an absolute Unix time in seconds: EXPIREAT key seconds [NX | XX | GT | LT]. Returns 1 if the timeout was set, 0 if the key does not exist. `condition` is \"nx\" (only when the key has no expiry), \"xx\" (only when it already has one), \"gt\" (only when the new expiry is later than the current one) or \"lt\" (only when it is sooner); a key with no expiry counts as never expiring, so gt never applies to it and lt always does. A time already past deletes the key at once and still returns 1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "seconds": {"type": "integer"},
                "condition": {"type": "string"},
            },
            "required": ["key", "seconds"],
        },
    },
    {
        "name": "kv_pexpireat",
        "description": "Set a key to expire at an absolute Unix time in milliseconds: PEXPIREAT key milliseconds [NX | XX | GT | LT]. Returns 1 if the timeout was set, 0 if the key does not exist. `condition` is \"nx\" (only when the key has no expiry), \"xx\" (only when it already has one), \"gt\" (only when the new expiry is later than the current one) or \"lt\" (only when it is sooner); a key with no expiry counts as never expiring, so gt never applies to it and lt always does. A time already past deletes the key at once and still returns 1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "milliseconds": {"type": "integer"},
                "condition": {"type": "string"},
            },
            "required": ["key", "milliseconds"],
        },
    },
    {
        "name": "kv_persist",
        "description": "Remove a key's expiry, whatever type it holds: PERSIST key (cinder 0.123.0). Returns 1 when a timeout was actually removed, 0 when the key does not exist or has no expiry to remove. Only a real removal changes anything: the no-op answers leave the key alone and do not disturb a WATCH on it, while a real removal does.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_mget",
        "description": "Get the string values of several keys at once: MGET key [key ...]. Takes `keys` as a list of key names. Returns the values in the same order, with null for a key that does not exist — and for a key holding a non-string, which is real Redis behaviour: unlike kv_get, MGET does not fail on a wrong type. At most 1000 keys per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_mset",
        "description": "Set several keys to string values at once: MSET key value [key value ...]. Takes `values` as an object mapping key names to values. Returns \"OK\". Overwrites any type, as in Redis, and a key given twice takes the last value.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "values": {"type": "object"},
            },
            "required": ["values"],
        },
    },
    {
        "name": "kv_getdel",
        "description": "Get the string value of a key and delete it: GETDEL key. Returns the old value, or null when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_setnx",
        "description": "Set a key to a string value only if it does not already exist: SETNX key value. Returns 1 if the key was set, 0 if it already existed — whatever it holds, a list or hash counts as existing too.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "value": {"type": "string"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "kv_setex",
        "description": "Set a key to a string value with a TTL in seconds: SETEX key seconds value. Returns \"OK\". The seconds must be more than 0; overwrites any type, like a plain SET.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "seconds": {"type": "integer"},
                "value": {"type": "string"},
            },
            "required": ["key", "seconds", "value"],
        },
    },
    {
        "name": "kv_getset",
        "description": "Set a key to a string value and return its old value: GETSET key value. Returns the old value, or null when the key did not exist. Clears the key's TTL, like a plain SET.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "value": {"type": "string"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "kv_append",
        "description": "Append a value to the string stored at a key: APPEND key value. Creates the key when it does not exist. Returns the length of the string after the append. Preserves the key's TTL.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "value": {"type": "string"},
            },
            "required": ["key", "value"],
        },
    },
    {
        "name": "kv_strlen",
        "description": "The length of the string stored at a key: STRLEN key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_decr",
        "description": "Decrement the integer stored at a key by a given amount (default 1).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "by": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_decrby",
        "description": "Decrement the integer stored at a key by a given amount: DECRBY key n. Creates the key holding -n when it does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "by": {"type": "integer"},
            },
            "required": ["key", "by"],
        },
    },
    {
        "name": "kv_getex",
        "description": "Get the string value of a key and set, refresh, or remove its TTL: GETEX key [EX seconds | PX milliseconds | PERSIST]. Returns the value, or null when the key does not exist. With no option the TTL is left alone; ex sets it in seconds, px in milliseconds, persist removes it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "ex": {"type": "integer"},
                "px": {"type": "integer"},
                "persist": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_getrange",
        "description": "A substring of the string stored at a key: GETRANGE key start stop. Negative indices count from the end, as in Redis; out-of-range ends are clamped, so GETRANGE key 0 -1 returns the whole value. Returns \"\" when the key does not exist or the range is empty — including a range past the end of a SETRANGE zero-pad, whose zero bytes come back intact. start defaults to 0 and stop to -1.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_setrange",
        "description": "Overwrite the string stored at a key starting at an offset: SETRANGE key offset value. Creates the key zero-padded to the offset when it does not exist, and extends it when the write runs past the end. Returns the length of the string after the write. Preserves the key's TTL. An empty value changes nothing and creates nothing: it returns the current length, or 0 when the key does not exist. The offset must be 0 or more.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "offset": {"type": "integer"},
                "value": {"type": "string"},
            },
            "required": ["key", "offset", "value"],
        },
    },
    {
        "name": "kv_setbit",
        "description": "Set one bit of the string stored at a key: SETBIT key offset bit. The offset must be 0 or more (at most 4294967295) and the bit 0 or 1. Returns the bit's old value (0 or 1). Creates the key zero-padded to the byte holding the offset when it does not exist — even when the bit being set is 0, the key comes into being — and preserves the key's TTL. Setting a bit that already holds the requested value changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "offset": {"type": "integer"},
                "bit": {"type": "integer"},
            },
            "required": ["key", "offset", "bit"],
        },
    },
    {
        "name": "kv_getbit",
        "description": "The bit of the string stored at a key: GETBIT key offset. The offset must be 0 or more (at most 4294967295). Returns 0 or 1; 0 when the key does not exist or the offset is past the end of the string.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "offset": {"type": "integer"},
            },
            "required": ["key", "offset"],
        },
    },
    {
        "name": "kv_bitcount",
        "description": "The number of bits set to 1 in the string stored at a key: BITCOUNT key [start end]. `start` and `end` are byte indexes, both or neither; negative indexes count from the end and out-of-range ends are clamped, as in Redis. Returns 0 when the key does not exist. Cinder has no BYTE|BIT mode: the range is always in bytes.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "end": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_bitop",
        "description": "Combine the strings stored at several keys bitwise and store the result: BITOP AND|OR|XOR|NOT destination key [key ...]. `operation` is \"and\", \"or\", \"xor\" or \"not\"; `sources` is the list of source keys. NOT takes exactly one source, the rest take at least two. Returns the length of the destination string in bytes — the length of the longest source. A missing source counts as empty, so when every source is missing or empty the destination is deleted and 0 is returned. Overwrites the destination wholesale and clears its TTL; the destination may also be one of the sources.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "operation": {"type": "string"},
                "destination": {"type": "string"},
                "sources": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["operation", "destination", "sources"],
        },
    },
    {
        "name": "kv_bitfield",
        "description": "Read and write packed integer fields of the string stored at a key: BITFIELD key [GET type offset | SET type offset value | INCRBY type offset increment | OVERFLOW WRAP|SAT|FAIL ...]. `ops` is a list of subcommands in order: {\"op\": \"get\", \"type\": \"i8\", \"offset\": 0}, {\"op\": \"set\", ...} with a \"value\", {\"op\": \"incrby\", ...} with a \"value\" to add, and {\"op\": \"overflow\", \"policy\": \"wrap\"|\"sat\"|\"fail\"} which sets the overflow policy for the SET / INCRBY ops that follow it (default WRAP). Types are i1..i64 and u1..u63 (u64 is not supported: a u64 field cannot come back as a signed 64-bit integer); offsets are bit offsets, or \"#n\" for the n-th field of that width; a field must end within 2^32 bits. Returns one result per GET / SET / INCRBY, in order: GET returns the field's current value (0 when the key does not exist or the field is past the end), SET returns the old value, INCRBY returns the new value; a SET or INCRBY that overflows under OVERFLOW FAIL answers null and writes nothing. A syntax error anywhere in the ops fails the whole call before anything runs. A write creates the key zero-padded when it does not exist and preserves the TTL — even a write that answers null under OVERFLOW FAIL leaves the grown string behind, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "ops": {"type": "array", "items": {"type": "object"}},
            },
            "required": ["key", "ops"],
        },
    },
    {
        "name": "kv_hset",
        "description": "Set fields on a hash: HSET key field value [field value ...]. Takes `fields` as an object mapping field names to values. Returns the number of fields that were newly added (updating an existing field returns 0 for it).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "object"},
            },
            "required": ["key", "fields"],
        },
    },
    {
        "name": "kv_hmset",
        "description": "Set several fields on a hash at once: HMSET key field value [field value ...] (cinder 0.122.0, the deprecated spelling of the multi-field HSET). Takes `fields` as an object mapping field names to values, like kv_hset, but returns \"OK\" instead of the number of fields newly added. Creates the hash when the key does not exist and preserves its TTL; WRONGTYPE on a non-hash key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "object"},
            },
            "required": ["key", "fields"],
        },
    },
    {
        "name": "kv_hget",
        "description": "Get one field of a hash. Returns null when the key or the field does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "field": {"type": "string"},
            },
            "required": ["key", "field"],
        },
    },
    {
        "name": "kv_hgetall",
        "description": "Get every field of a hash as an object mapping field names to values. Returns an empty object when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_hdel",
        "description": "Remove fields from a hash: HDEL key field [field ...]. Takes `fields` as a list of field names. Returns the number of fields actually removed (removing a field that is not present counts 0). Removing the last field deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "fields"],
        },
    },
    {
        "name": "kv_hexists",
        "description": "Test whether a field exists in a hash: HEXISTS key field. Returns 1 if the field is present, 0 if it is not or the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "field": {"type": "string"},
            },
            "required": ["key", "field"],
        },
    },
    {
        "name": "kv_hlen",
        "description": "The number of fields in a hash: HLEN key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_hstrlen",
        "description": "The length in bytes of one hash field's value: HSTRLEN key field (cinder 0.118.0). Returns 0 when the key or the field does not exist, and 0 for a field holding an empty string; a multi-byte character counts by its bytes, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "field": {"type": "string"},
            },
            "required": ["key", "field"],
        },
    },
    {
        "name": "kv_hrandfield",
        "description": "A random field (or fields) of a hash: HRANDFIELD key [count [WITHVALUES]] (cinder 0.121.0). Without a count returns one field name as a string, or null when the key does not exist. With a count returns a list of field names: a positive count returns distinct fields (at most the whole hash), a negative count samples with replacement so fields may repeat, and 0 returns an empty list. Pass withvalues=true with a count for a list of {\"field\": ..., \"value\": ...} objects instead of plain field names. The hash is not changed. At most 1000 fields per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
                "withvalues": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_hmget",
        "description": "Get several fields of a hash at once: HMGET key field [field ...]. Takes `fields` as a list of field names. Returns the values in the same order, with null for a field that does not exist — and null for every field when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "fields"],
        },
    },
    {
        "name": "kv_hsetnx",
        "description": "Set one field of a hash only when the field does not already exist: HSETNX key field value. Returns 1 if the field was set, 0 if it already existed (the old value is left alone).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "field": {"type": "string"},
                "value": {"type": "string"},
            },
            "required": ["key", "field", "value"],
        },
    },
    {
        "name": "kv_hincrby",
        "description": "Increment the integer stored in one field of a hash: HINCRBY key field increment. Creates the field holding the increment when it does not exist, and the key when it does not exist. Returns the new value as a number. A negative increment counts down, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "field": {"type": "string"},
                "increment": {"type": "integer"},
            },
            "required": ["key", "field", "increment"],
        },
    },
    {
        "name": "kv_hscan",
        "description": "Walk the fields of a hash one bounded page at a time with cinder's real HSCAN. Returns {\"fields\": {...}, \"cursor\": str, \"done\": bool, \"batch_size\": n}: at most `batch_size` fields per page (default 100) — COUNT is exact here, cinder stops the page at that many matching fields. Pass the returned `cursor` back to fetch the next page; pass \"\" (or omit it) to start. When `done` is true the cursor is \"\" and the walk is finished. The cursor is opaque: pass it back verbatim, do not read meaning into it. Pass `pattern` to match field names only, with the same glob (* and ?). A missing key is done at once, with no fields. Fields come back in hash order, not sorted; fields added or deleted between pages can shift the window, the same caveats real HSCAN has.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "pattern": {"type": "string"},
                "batch_size": {"type": "integer"},
                "cursor": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_hkeys",
        "description": "The field names of a hash: HKEYS key. Returns the field names in cinder's order. At most 1000 fields per call; a larger hash fails instead of returning a silently truncated list — page it with kv_hscan instead. Returns an empty list when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_hvals",
        "description": "The values of a hash: HVALS key. Returns the field values in cinder's order, matching kv_hkeys field for field. At most 1000 values per call; a larger hash fails instead of returning a silently truncated list — page it with kv_hscan instead. Returns an empty list when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_hincrbyfloat",
        "description": "Increment the float stored in one field of a hash: HINCRBYFLOAT key field increment. Creates the field holding the increment when it does not exist, and the key when it does not exist. Returns the new value as a number. A negative increment counts down, as in Redis. The increment may be an integer or a float, but not NaN or an infinity; a field holding a non-float fails.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": { "type": "string" },
                "field": { "type": "string" },
                "increment": { "type": "number" },
            },
            "required": ["key", "field", "increment"],
        },
    },
    {
        "name": "kv_hexpire",
        "description": "Set fields of a hash to expire after a number of seconds: HEXPIRE key seconds [NX | XX | GT | LT] FIELDS numfields field [field ...]. Takes `seconds` and `fields` as a list of field names (at most 1000). Returns one integer per field, in order: -2 the key or the field does not exist, 0 the condition was not met, 1 the expiry was set, 2 the field was deleted at once (a zero TTL). With condition \"nx\" only fields with no expiry are set, \"xx\" only fields that already have one, \"gt\" only when the new expiry is later than the current one, \"lt\" only when it is sooner — a field with no expiry counts as never expiring, so gt never applies to it and lt always does. Seconds must be 0 or more.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "seconds": {"type": "integer"},
                "fields": {"type": "array", "items": {"type": "string"}},
                "condition": {"type": "string"},
           },
            "required": ["key", "seconds", "fields"],
       },
   },
    {
        "name": "kv_hpexpire",
        "description": "Set fields of a hash to expire after a number of milliseconds: HPEXPIRE key milliseconds [NX | XX | GT | LT] FIELDS numfields field [field ...]. Takes `milliseconds` and `fields` as a list of field names (at most 1000). Returns one integer per field, in order: -2 the key or the field does not exist, 0 the condition was not met, 1 the expiry was set, 2 the field was deleted at once (a zero TTL). With condition \"nx\" only fields with no expiry are set, \"xx\" only fields that already have one, \"gt\" only when the new expiry is later than the current one, \"lt\" only when it is sooner — a field with no expiry counts as never expiring, so gt never applies to it and lt always does. Milliseconds must be 0 or more.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "milliseconds": {"type": "integer"},
                "fields": {"type": "array", "items": {"type": "string"}},
                "condition": {"type": "string"},
           },
            "required": ["key", "milliseconds", "fields"],
       },
   },
    {
        "name": "kv_hexpireat",
        "description": "Set fields of a hash to expire at an absolute Unix time in seconds: HEXPIREAT key seconds [NX | XX | GT | LT] FIELDS numfields field [field ...]. Takes `seconds` as a Unix timestamp and `fields` as a list of field names (at most 1000). Returns one integer per field, in order: -2 the key or the field does not exist, 0 the condition was not met, 1 the expiry was set, 2 the field was deleted at once (a time already past). With condition \"nx\" only fields with no expiry are set, \"xx\" only fields that already have one, \"gt\" only when the new expiry is later than the current one, \"lt\" only when it is sooner — a field with no expiry counts as never expiring, so gt never applies to it and lt always does.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "seconds": {"type": "integer"},
                "fields": {"type": "array", "items": {"type": "string"}},
                "condition": {"type": "string"},
           },
            "required": ["key", "seconds", "fields"],
       },
   },
    {
        "name": "kv_hpexpireat",
        "description": "Set fields of a hash to expire at an absolute Unix time in milliseconds: HPEXPIREAT key milliseconds [NX | XX | GT | LT] FIELDS numfields field [field ...]. Takes `milliseconds` as a Unix timestamp in milliseconds and `fields` as a list of field names (at most 1000). Returns one integer per field, in order: -2 the key or the field does not exist, 0 the condition was not met, 1 the expiry was set, 2 the field was deleted at once (a time already past). With condition \"nx\" only fields with no expiry are set, \"xx\" only fields that already have one, \"gt\" only when the new expiry is later than the current one, \"lt\" only when it is sooner — a field with no expiry counts as never expiring, so gt never applies to it and lt always does.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "milliseconds": {"type": "integer"},
                "fields": {"type": "array", "items": {"type": "string"}},
                "condition": {"type": "string"},
           },
            "required": ["key", "milliseconds", "fields"],
       },
   },
    {
        "name": "kv_httl",
        "description": "Seconds until fields of a hash expire: HTTL key FIELDS numfields field [field ...]. Takes `fields` as a list of field names (at most 1000). Returns one integer per field, in order: the remaining TTL in seconds, -1 when the field has no expiry, -2 when the key or the field does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "array", "items": {"type": "string"}},
           },
            "required": ["key", "fields"],
       },
   },
    {
        "name": "kv_hpttl",
        "description": "Milliseconds until fields of a hash expire: HPTTL key FIELDS numfields field [field ...]. Takes `fields` as a list of field names (at most 1000). Returns one integer per field, in order: the remaining TTL in milliseconds, -1 when the field has no expiry, -2 when the key or the field does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "array", "items": {"type": "string"}},
           },
            "required": ["key", "fields"],
       },
   },
    {
        "name": "kv_hpersist",
        "description": "Remove the expiry from fields of a hash: HPERSIST key FIELDS numfields field [field ...]. Takes `fields` as a list of field names (at most 1000). Returns one integer per field, in order: 1 an expiry was removed, -1 the field had no expiry, -2 the key or the field does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "fields": {"type": "array", "items": {"type": "string"}},
           },
            "required": ["key", "fields"],
       },
   },
    {
        "name": "kv_xadd",
        "description": "Append one entry to a stream: XADD key [MAXLEN [~] threshold [KEEPREF | DELREF | ACKED]] id field value [field value ...]. Takes `fields` as an object of field names to values (at least one) and returns the new entry's ID as a string. The `id` defaults to \"*\" (auto: the current time in milliseconds, sequence 0, or the top ID's sequence plus one when the millisecond is not past it); \"ms-seq\" is explicit, and \"ms-*\" or \"ms-\" takes the millisecond and the next sequence in it — a bare millisecond is not an ID. An ID at or below the stream's top ID fails, and an explicit \"0-0\" fails, while a partial \"0-*\" on an empty stream resolves to \"0-0\", as in cinder. Pass `maxlen` to trim the oldest entries down to that many after the append (0 trims the entry just added, so the key is deleted at once); `approximate: true` sends MAXLEN ~, which cinder trims exactly like the plain form. Pass `ref` as \"keepref\", \"delref\" or \"acked\" (keepref is the default) with `maxlen` to say what happens to entries still pending in a consumer group: keepref leaves them in the pending lists, delref drops them from every pending list as they go, acked trims only entries no group still holds pending and stops at the first pending one. Creates the stream when it does not exist, and preserves its TTL.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "id": {"type": "string"},
                "fields": {"type": "object"},
                "maxlen": {"type": "integer"},
                "approximate": {"type": "boolean"},
                "ref": {"type": "string"},
            },
            "required": ["key", "fields"],
        },
    },
    {
        "name": "kv_xrange",
        "description": "Entries of a stream in an ID range, oldest first: XRANGE key start end [COUNT count]. Takes `start` and `end` as stream IDs (\"-\" for the first entry, \"+\" for the last, a bare millisecond for the whole millisecond, or \"ms-seq\"), defaulting to \"-\" and \"+\". Returns a list of {\"id\": ..., \"fields\": {...}} objects, in ID order, the bounds inclusive. Pass `count` to take at most that many entries (0 answers an empty list); without a count at most 1000 entries are returned, and a wider range fails instead of returning a truncated list. A missing key answers an empty list, and a start past the end does too. A field named twice in one entry keeps only its last value in the object.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "string"},
                "end": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_xrevrange",
        "description": "Entries of a stream in an ID range, newest first: XREVRANGE key end start [COUNT count]. Takes `end` and `start` as stream IDs (\"+\" for the last entry, \"-\" for the first, a bare millisecond for the whole millisecond, or \"ms-seq\"), defaulting to \"+\" and \"-\" — the bounds are given end-first, as in Redis, and the entries come back in reverse ID order, the bounds inclusive. Pass `count` to take at most that many entries, highest first (0 answers an empty list); without a count at most 1000 entries are returned, and a wider range fails instead of returning a truncated list. A missing key answers an empty list, and an end below the start does too. A field named twice in one entry keeps only its last value in the object.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "end": {"type": "string"},
                "start": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_xlen",
        "description": "The number of entries in a stream: XLEN key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_xread",
        "description": "Entries added to several streams after given IDs: XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]. Takes `streams` as an object mapping stream keys to IDs (\"$\" for the top ID at read time, so only entries added after the read qualify, \"-\" for every entry, a bare millisecond for the entries after that whole millisecond, or \"ms-seq\"), and returns one {\"key\": ..., \"entries\": [{\"id\": ..., \"fields\": {...}}]} object per stream that has anything new, in stream order — streams with nothing new are left out, and a read with nothing new at all answers an empty list. Pass `count` for at most that many entries per stream (1 to 1000); without a count at most 1000 entries per stream are returned, and a wider stream fails instead of returning a truncated list. Pass `block` to wait up to that many milliseconds for new entries instead of answering at once (1 to 4000: BLOCK 0 would wait forever, and the socket to cinder times out after 5 seconds, so a longer block would die as a connection error instead of a clean timeout); a block that times out answers an empty list. \">\" is not an ID: use kv_xreadgroup for consumer-group reads.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "streams": {"type": "object"},
                "count": {"type": "integer"},
                "block": {"type": "integer"},
            },
            "required": ["streams"],
        },
    },
    {
        "name": "kv_xreadgroup",
        "description": "Read a stream as a consumer of a consumer group: XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]. Takes `group` and `consumer` as strings and `streams` as an object mapping stream keys to IDs (\">\" for the entries after the group's cursor — the new entries, delivered to this consumer and recorded in the group's pending list — or an explicit ID like \"0\" or \"ms-seq\" to re-read this consumer's pending entries after that ID, without changing delivery state). Returns one {\"key\": ..., \"entries\": [{\"id\": ..., \"fields\": {...}}]} object per stream that has anything to deliver, in stream order — streams with nothing new are left out, and a read with nothing new at all answers an empty list. Pass `count` for at most that many entries per stream (1 to 1000); without a count at most 1000 entries per stream are returned, and a wider stream fails instead of returning a truncated list. Pass `block` to wait up to that many milliseconds for new entries instead of answering at once (1 to 4000: BLOCK 0 would wait forever, and the socket to cinder times out after 5 seconds, so a longer block would die as a connection error instead of a clean timeout); a block that times out answers an empty list. A blocked read with an explicit ID never wakes on new entries — only entries already pending for this consumer answer it — so it waits out the whole block and answers an empty list when nothing is pending. A read for a missing key or a group that does not exist fails with NOGROUP. Create the group first with kv_xgroup_create. At most 100 streams per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "group": {"type": "string"},
                "consumer": {"type": "string"},
                "streams": {"type": "object"},
                "count": {"type": "integer"},
                "block": {"type": "integer"},
            },
            "required": ["group", "consumer", "streams"],
        },
    },
    {
        "name": "kv_xpending",
        "description": "Pending entries of a consumer group: XPENDING key group [start end count [consumer]]. Takes `key` and `group` as strings. With no range arguments it returns the summary as {\"total\": ..., \"min_id\": ... or null, \"max_id\": ... or null, \"consumers\": [{\"consumer\": ..., \"count\": ...}]} — the number of pending entries, the lowest and highest pending IDs (null when nothing is pending), and one count per consumer that has anything pending, in the order the consumers first read. Pass `start`, `end` and `count` together for the extended form, which returns one {\"id\": ..., \"consumer\": ..., \"idle_ms\": ..., \"deliveries\": ...} object per pending entry in the ID range, in ID order — the consumer the entry was last delivered to, how many milliseconds since it was last delivered, and how many times it has been delivered; `count` takes at most that many entries (1 to 1000), and `consumer` narrows the list to the entries last delivered to one consumer. A read for a missing key or a group that does not exist fails with NOGROUP. A read, so it changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "start": {"type": "string"},
                "end": {"type": "string"},
                "count": {"type": "integer"},
                "consumer": {"type": "string"},
            },
            "required": ["key", "group"],
        },
    },
    {
        "name": "kv_xgroup_create",
        "description": "Create a consumer group on a stream: XGROUP CREATE key group id [MKSTREAM]. Takes `key` and `group` as strings and `id` as the ID the group starts at (\"$\" by default — only entries added after the group is created, \"0\" for every entry from the beginning, or an explicit ID like \"ms-seq\"), and returns \"OK\". Pass `mkstream: true` to create the stream empty when it does not exist; without it, creating a group on a missing key fails. Creating a group that already exists fails with BUSYGROUP, and a key that is not a stream fails with WRONGTYPE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "id": {"type": "string"},
                "mkstream": {"type": "boolean"},
            },
            "required": ["key", "group"],
        },
    },
    {
        "name": "kv_xack",
        "description": "Acknowledge entries of a consumer group: XACK key group id [id ...]. Takes `key` and `group` as strings and `ids` as a list of entry IDs (\"ms-seq\", at least one, at most 1000) and returns how many were dropped from the group's pending list — an ID that is not pending counts 0, so acking the same entry twice answers 1 then 0. The entries stay in the stream; only their pending record is dropped. A missing key or a group that does not exist fails with NOGROUP.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "ids": {"type": "array"},
            },
            "required": ["key", "group", "ids"],
        },
    },
    {
        "name": "kv_xclaim",
        "description": "Claim pending entries of a consumer group for another consumer: XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms-unix-time] [RETRYCOUNT count] [FORCE] [JUSTID]. Takes `key`, `group` and `consumer` as strings, `min_idle_ms` as the milliseconds an entry must have been idle since its last delivery before it can be claimed (0 claims at once), and `ids` as a list of entry IDs (\"ms-seq\", or a bare millisecond for the first sequence of that millisecond; at least one, at most 1000). Returns the claimed entries as [{\"id\": ..., \"fields\": {...}}] in the order the IDs were given — an entry that is not in the stream, is not idle enough, or is not pending is left out, and a repeated ID is claimed once. Pass `force: true` to claim an entry even when it has not been idle long enough, and to claim an entry that is in the stream but not pending at all, creating a pending record for it. Pass `idle_ms` to set the claimed entries' delivery time that many milliseconds ago, or `time_ms` for an absolute Unix time in milliseconds — the two cannot be combined. Pass `retrycount` to set the delivery count instead of bumping it by one, and `justid: true` to answer only the claimed IDs instead of the entries. A claimed entry moves to this consumer, its delivery count bumps by one (or is set by `retrycount`), and it stays pending until XACK. A missing key or a group that does not exist fails with NOGROUP.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "consumer": {"type": "string"},
                "min_idle_ms": {"type": "integer"},
                "ids": {"type": "array"},
                "idle_ms": {"type": "integer"},
                "time_ms": {"type": "integer"},
                "retrycount": {"type": "integer"},
                "force": {"type": "boolean"},
                "justid": {"type": "boolean"},
            },
            "required": ["key", "group", "consumer", "min_idle_ms", "ids"],
        },
    },
    {
        "name": "kv_xdel",
        "description": "Delete entries from a stream by ID: XDEL key id [id ...]. Takes `key` and `ids` as a list of entry IDs (\"ms-seq\", a bare millisecond for the first sequence of that millisecond, \"-\" for the first ID or \"+\" for the last; \">\" is not a stream ID and fails as invalid params), at least one, at most 1000, and returns how many were deleted — a repeated ID counts once, an ID that is not in the stream counts 0, and a missing key deletes nothing and answers 0. The deleted entries stay in the consumer groups' pending lists, as in Redis, so XPENDING still reports them and a later XAUTOCLAIM sweep reports them as deleted; the highest ID deleted becomes the stream's max-deleted-entry-id, as XINFO STREAM reports it. Deleting the last entry leaves an empty stream behind — the key survives, with its top ID and groups intact, so a later XADD keeps sequencing from the same top ID.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "ids": {"type": "array"},
            },
            "required": ["key", "ids"],
        },
    },
    {
        "name": "kv_xautoclaim",
        "description": "Sweep a consumer group's pending list, claiming the entries idle longer than a minimum for another consumer: XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]. Takes `key`, `group` and `consumer` as strings, `min_idle_ms` as the milliseconds an entry must have been idle since its last delivery before it can be claimed (0 claims at once — idle strictly longer than that long, so an entry idle exactly that long is filtered out), and `start` as the stream ID the sweep starts at (\"0-0\" by default — the pending entries with an ID at or above it, in ID order). Returns {\"next_start\": ..., \"claimed\": [...], \"deleted\": [...]}: `claimed` is the claimed entries as [{\"id\": ..., \"fields\": {...}}] in ID order, or only their IDs with `justid: true` (which also leaves their delivery counts alone), `deleted` is the pending entries whose stream entry is gone (trimmed or XDELed), dropped from the pending list as they are found, and `next_start` is the first pending entry the sweep did not reach, or \"0-0\" when it walked to the end of the pending list — pass it back as `start` to continue the scan, and run the scan again from \"0-0\" later to pick up entries that were not idle yet, since entries skipped before the cursor are not revisited by continuing it. `count` takes at most that many claimed entries (1 to 1000; 100 by default — at most COUNT * 10 pending entries are examined, as in Redis, so a call may claim fewer than COUNT when most of what it saw was not idle yet). A claimed entry is moved to this consumer, its delivery time set to now and its delivery count bumped (or left alone under JUSTID), and stays pending until XACK. A missing key or a group that does not exist fails with NOGROUP.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "consumer": {"type": "string"},
                "min_idle_ms": {"type": "integer"},
                "start": {"type": "string"},
                "count": {"type": "integer"},
                "justid": {"type": "boolean"},
            },
            "required": ["key", "group", "consumer", "min_idle_ms"],
        },
    },
    {
        "name": "kv_xgroup_setid",
        "description": "Move a consumer group's last-delivered ID: XGROUP SETID key group id [ENTRIESREAD n]. Takes `key` and `group` as strings and `id` as the ID the group moves to (\"$\" by default — the top ID at call time, so the next \">\" read delivers only entries added after it, \"0\" for every entry from the beginning, or an explicit ID like \"ms-seq\"). Returns \"OK\". The next \">\" read delivers the entries after the new ID, and entries already pending stay pending for their consumers — the pending list is untouched. `entries_read` (0 or more, optional) sets the group's entries-read counter at the same time, so the next \">\" read counts from there instead of from the group's old total; omitted, the counter is left alone. A missing key or a group that does not exist fails with NOGROUP, and a key that is not a stream fails with WRONGTYPE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "id": {"type": "string"},
                "entries_read": {"type": "integer"},
            },
            "required": ["key", "group"],
        },
    },
    {
        "name": "kv_xgroup_destroy",
        "description": "Destroy a consumer group on a stream: XGROUP DESTROY key group. Takes `key` and `group` as strings and returns 1 when the group was destroyed, 0 when there was no such group on the stream. Destroying a group drops its cursor, its consumers and its pending list — the stream and its entries survive, and so do the other groups. A missing key fails with NOGROUP, and a key that is not a stream fails with WRONGTYPE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
            },
            "required": ["key", "group"],
        },
    },
    {
        "name": "kv_xgroup_delconsumer",
        "description": "Drop one consumer from a consumer group: XGROUP DELCONSUMER key group consumer. Takes `key`, `group` and `consumer` as strings and returns how many pending entries the consumer had. Dropping the consumer deletes its pending entries with it — as in real Redis they become unclaimable, so claim or acknowledge them first — while the group, its cursor, the other consumers and their pending entries survive, and the stream is untouched. Returns 0 when there was no such consumer. A missing key or a group that does not exist fails with NOGROUP, and a key that is not a stream fails with WRONGTYPE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "consumer": {"type": "string"},
            },
            "required": ["key", "group", "consumer"],
        },
    },
    {
        "name": "kv_xgroup_createconsumer",
        "description": "Create a consumer on a consumer group before it ever reads: XGROUP CREATECONSUMER key group consumer. Takes `key`, `group` and `consumer` as strings and returns 1 when the consumer was created, 0 when it already existed. A consumer otherwise comes into being only when it first reads, so creating it up front means it shows in the group's consumer list with no pending entries until a \">\" read delivers some to it. Creating a consumer changes no delivery state: the group's cursor, the other consumers and their pending entries are untouched, and the stream is untouched. A missing key or a group that does not exist fails with NOGROUP, and a key that is not a stream fails with WRONGTYPE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
                "consumer": {"type": "string"},
            },
            "required": ["key", "group", "consumer"],
        },
    },
    {
        "name": "kv_xinfo_stream",
        "description": "Stream info: XINFO STREAM key. Takes `key` as a string and returns {\"length\": ..., \"last_generated_id\": ..., \"max_deleted_entry_id\": ..., \"entries_added\": ..., \"groups\": ..., \"first_entry\": ... or null, \"last_entry\": ... or null} — the entry count, the top ID, the highest ID trimmed away by MAXLEN (\"0-0\" when nothing was trimmed), how many entries were ever added, how many consumer groups the stream has, and its first and last entries as {\"id\": ..., \"fields\": {...}} (null when the stream is empty). A missing key fails, and a key that is not a stream fails with WRONGTYPE. A read, so it changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_xinfo_groups",
        "description": "Consumer groups of a stream: XINFO GROUPS key. Takes `key` as a string and returns one {\"name\": ..., \"consumers\": ..., \"pending\": ..., \"last_delivered_id\": ..., \"entries_read\": ... or null} object per consumer group, in creation order — the group's name, how many consumers it has, how many entries are pending in it, the last ID it delivered, and how many new entries it has read (null for a group that has never read; a pending re-read does not count). A missing key answers an empty list, and a key that is not a stream fails with WRONGTYPE. A read, so it changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_xinfo_consumers",
        "description": "Consumers of a consumer group: XINFO CONSUMERS key group. Takes `key` and `group` as strings and returns one {\"name\": ..., \"pending\": ..., \"idle_ms\": ..., \"inactive_ms\": ...} object per consumer, in the order the consumers first read (or were created) — the consumer's name, how many of the group's pending entries it holds, the milliseconds since it last attempted to interact (an XREADGROUP or XCLAIM), and the milliseconds since it last successfully read (an XREADGROUP that delivered entries). A missing key or a group that does not exist fails with NOGROUP, and a key that is not a stream fails with WRONGTYPE. A read, so it changes nothing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "group": {"type": "string"},
            },
            "required": ["key", "group"],
        },
    },
    {
        "name": "kv_xtrim",
        "description": "Trim a stream from the front: XTRIM key MAXLEN [~] maxlen [KEEPREF | DELREF | ACKED] or XTRIM key MINID [~] minid [KEEPREF | DELREF | ACKED]. Takes `key` as a string and exactly one of `maxlen` (an integer 0 or more) and `minid` (a stream ID: \"ms-seq\", a bare millisecond, \"-\" or \"+\"): MAXLEN trims down to at most `maxlen` entries, the oldest first, so the newest `maxlen` survive; MINID trims every entry below `minid`, so every remaining entry has an ID at or above it. Pass approximate=true to send `~` before the threshold, which trims exactly the same way in cinder (the ~ is accepted but not approximate). Pass `ref` as \"keepref\", \"delref\" or \"acked\" (keepref is the default) to say what happens to entries still pending in a consumer group: keepref leaves them in the pending lists, delref drops them from every pending list as they go, acked trims only entries no group still holds pending and stops at the first pending one. Returns how many entries were removed. A missing key trims nothing and answers 0, and a key that is not a stream fails with WRONGTYPE. Trimming to 0 entries, or past the top ID with MINID, deletes the key outright, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "maxlen": {"type": "integer"},
                "minid": {"type": "string"},
                "approximate": {"type": "boolean"},
                "ref": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zadd",
        "description": "Add members with scores to a sorted set: ZADD key [NX | XX | GT | LT | CH | INCR] score member [score member ...]. Takes `members` as an object mapping member names to scores. Returns the number of members that were newly added (updating an existing member's score returns 0 for it), or with ch=true the number of members added or updated. With nx=true only members not already present are added, with xx=true only members already present are updated, with gt=true an existing member's score only moves up, with lt=true it only moves down; nx cannot combine with xx, gt or lt, and gt cannot combine with lt. With incr=true exactly one member is given and the call returns that member's new score as a number (or null when the conditions rejected the update), like ZINCRBY.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "object"},
                "nx": {"type": "boolean"},
                "xx": {"type": "boolean"},
                "gt": {"type": "boolean"},
                "lt": {"type": "boolean"},
                "ch": {"type": "boolean"},
                "incr": {"type": "boolean"},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_zrange",
        "description": "Members of a sorted set in an index range, lowest score first: ZRANGE key start stop [WITHSCORES]. Negative indices count from the end, as in Redis. Pass withscores=true for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names, and rev=true to read highest score first (ZREVRANGE). At most 1000 members per call; narrow the range for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
                "withscores": {"type": "boolean"},
                "rev": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zrevrange",
        "description": "Members of a sorted set in an index range, highest score first: ZREVRANGE key start stop [WITHSCORES]. Negative indices count from the end, as in Redis. Pass withscores=true for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. At most 1000 members per call; narrow the range for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
                "withscores": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zrangebyscore",
        "description": "Members of a sorted set whose scores fall in a range, lowest score first: ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]. `min` and `max` default to -inf and +inf; pass a number or a string like \"5\", \"(5\" for an exclusive bound, \"-inf\" or \"+inf\". Pass withscores=true for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names, and rev=true to read highest score first (ZREVRANGEBYSCORE, bounds still given min then max). Pass offset/count to page through the matches (count defaults to all); at most 1000 members per call, so narrow the range or pass a smaller count for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": ["number", "string"]},
                "max": {"type": ["number", "string"]},
                "withscores": {"type": "boolean"},
                "rev": {"type": "boolean"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zrevrangebyscore",
        "description": "Members of a sorted set whose scores fall in a range, highest score first: ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]. `min` and `max` default to -inf and +inf; pass a number or a string like \"5\", \"(5\" for an exclusive bound, \"-inf\" or \"+inf\" — bounds are still given min then max, cinder reads them max-first. Pass withscores=true for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. Pass offset/count to page through the matches (count defaults to all); at most 1000 members per call, so narrow the range or pass a smaller count for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": ["number", "string"]},
                "max": {"type": ["number", "string"]},
                "withscores": {"type": "boolean"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zrangebylex",
        "description": "Members of a sorted set whose names fall in a lex range, in lex order: ZRANGEBYLEX key min max [LIMIT offset count] [REV]. `min` and `max` default to \"-\" and \"+\"; pass \"[a\" for an inclusive bound, \"(a\" for an exclusive one, \"-\" for no lower bound and \"+\" for no upper bound — a bare member name is a syntax error in cinder, as is the wrong infinity on a side. Members come back in lex order regardless of their scores, and cinder has no WITHSCORES for this command. Pass rev=true to read highest lex order first (bounds still given min then max). Pass offset/count to page through the matches (count defaults to all); at most 1000 members per call, so narrow the range or pass a smaller count for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": "string"},
                "max": {"type": "string"},
                "rev": {"type": "boolean"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zrevrangebylex",
        "description": "Members of a sorted set whose names fall in a lex range, highest lex order first: ZREVRANGEBYLEX key max min [LIMIT offset count] (cinder 0.120.0), the deprecated max-first spelling of ZRANGEBYLEX ... REV. `min` and `max` default to \"-\" and \"+\"; pass \"[a\" for an inclusive bound, \"(a\" for an exclusive one, \"-\" for no lower bound and \"+\" for no upper bound — bounds are still given min then max, cinder reads them max-first, and a bare member name is a syntax error in cinder, as is the wrong infinity on a side. Members come back in reverse lex order regardless of their scores, and cinder has no REV or WITHSCORES for this command. Pass offset/count to page through the matches (count defaults to all); at most 1000 members per call, so narrow the range or pass a smaller count for a larger set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": "string"},
                "max": {"type": "string"},
                "offset": {"type": "integer"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zlexcount",
        "description": "The number of members of a sorted set whose names fall in a lex range: ZLEXCOUNT key min max. `min` and `max` default to \"-\" and \"+\"; pass \"[a\" for an inclusive bound, \"(a\" for an exclusive one, \"-\" for no lower bound and \"+\" for no upper bound — a bare member name is a syntax error in cinder, as is the wrong infinity on a side. There is no REV and no LIMIT: the count does not depend on order, and cinder counts server-side, so there is no member cap and a range holding any number of members counts honestly. Returns 0 when the key does not exist or the range is empty, including a finite min above the max.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": "string"},
                "max": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zcount",
        "description": "The number of members of a sorted set whose scores fall in a range: ZCOUNT key min max (cinder 0.119.0). `min` and `max` default to -inf and +inf; pass a number or a string like \"5\", \"(5\" for an exclusive bound, \"-inf\" or \"+inf\". Cinder counts server-side, so there is no member cap and a range holding any number of members counts honestly. Returns 0 when the key does not exist or the range is empty, including a min above the max.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": ["number", "string"]},
                "max": {"type": ["number", "string"]},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zcard",
        "description": "The number of members in a sorted set: ZCARD key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_zscore",
        "description": "The score of one member of a sorted set: ZSCORE key member. Returns null when the key or the member does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
            },
            "required": ["key", "member"],
        },
    },
    {
        "name": "kv_zmscore",
        "description": "The scores of several members of a sorted set at once: ZMSCORE key member [member ...]. Takes `members` as a list of member names. Returns the scores in the same order, as numbers, with null for a member that is not in the set — and null for every member when the key does not exist. At most 1000 members per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_zrank",
        "description": "The rank of one member of a sorted set, lowest score first: ZRANK key member. Returns null when the key or the member does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
            },
            "required": ["key", "member"],
        },
    },
    {
        "name": "kv_zrevrank",
        "description": "The rank of one member of a sorted set, highest score first: ZREVRANK key member. Returns null when the key or the member does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
            },
            "required": ["key", "member"],
        },
    },
    {
        "name": "kv_zrem",
        "description": "Remove members from a sorted set: ZREM key member [member ...]. Takes `members` as a list of member names. Returns the number of members actually removed.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_zremrangebyscore",
        "description": "Remove the members of a sorted set whose scores fall in a range: ZREMRANGEBYSCORE key min max. `min` and `max` default to -inf and +inf; pass a number or a string like \"5\", \"(5\" for an exclusive bound, \"-inf\" or \"+inf\". Returns the number of members removed; 0 when the key does not exist or the range is empty, including a finite min above the max. Removing the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": ["number", "string"]},
                "max": {"type": ["number", "string"]},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zremrangebyrank",
        "description": "Remove the members of a sorted set ranked in a range: ZREMRANGEBYRANK key start stop. `start` defaults to 0 and `stop` to -1; negative indices count from the end, as in ZRANGE, and out-of-range ends are clamped. Returns the number of members removed; 0 when the key does not exist or the range is empty, including a start past the end. Removing the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zremrangebylex",
        "description": "Remove the members of a sorted set whose names fall in a lex range: ZREMRANGEBYLEX key min max. `min` and `max` default to \"-\" and \"+\"; pass \"[a\" for an inclusive bound, \"(a\" for an exclusive one, \"-\" for no lower bound and \"+\" for no upper bound — a bare member name is a syntax error in cinder, as is the wrong infinity on a side. There is no REV: the removed set does not depend on order. Returns the number of members removed; 0 when the key does not exist or the range is empty, including a finite min above the max. Removing the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "min": {"type": "string"},
                "max": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zincrby",
        "description": "Add to the score of one member of a sorted set: ZINCRBY key increment member. Creates the member with the increment as its score when it is not already present. Returns the member's new score as a number.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "increment": {"type": "number"},
                "member": {"type": "string"},
            },
            "required": ["key", "increment", "member"],
        },
    },
    {
        "name": "kv_zpopmin",
        "description": "Remove and return the lowest-scoring member(s) of a sorted set: ZPOPMIN key [count]. Returns a list of {\"member\": ..., \"score\": ...} objects, lowest score first; count defaults to 1. A count past the end pops the whole set, and a missing key returns an empty list. Popping the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zpopmax",
        "description": "Remove and return the highest-scoring member(s) of a sorted set: ZPOPMAX key [count]. Returns a list of {\"member\": ..., \"score\": ...} objects, highest score first; count defaults to 1. A count past the end pops the whole set, and a missing key returns an empty list. Popping the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zmpop",
        "description": "Remove and return member(s) from the first non-empty sorted set in a key list: ZMPOP numkeys key [key ...] <MIN|MAX> [COUNT count]. Takes `keys` as a list of key names, at most 1000, and `where` as \"min\" or \"max\" (any case) for the lowest- or highest-scoring members; `count` defaults to 1 and must be positive. Returns {\"key\": ..., \"members\": [{\"member\": ..., \"score\": ...}]} naming the key popped from, or null when every key is missing. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty sorted set is a WRONGTYPE error that pops nothing, and keys after the one popped from are never looked at. A count past the end pops the whole set, and popping the last member deletes the key. This never waits for a member to appear; use kv_bzmpop to block until one does.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "where": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["keys", "where"],
        },
    },
    {
        "name": "kv_bzmpop",
        "description": "Blocking kv_zmpop: BZMPOP timeout numkeys key [key ...] <MIN|MAX> [COUNT count]. Takes `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging), `keys` as a list of key names, at most 1000, `where` as \"min\" or \"max\" (any case), and an optional positive `count` (default 1). Pops at once from the first non-empty sorted set in the list, exactly like kv_zmpop, answering {\"key\": ..., \"members\": [{\"member\": ..., \"score\": ...}]}; when every key is missing it waits up to `timeout` seconds for a member to appear and answers null on timeout. COUNT pops up to that many of what is there when it wakes — it does not wait for the full count. A wrong-type key met before any non-empty sorted set errors at once with WRONGTYPE and pops nothing; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "timeout": {"type": "number"},
                "keys": {"type": "array", "items": {"type": "string"}},
                "where": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["timeout", "keys", "where"],
        },
    },
    {
        "name": "kv_bzpopmin",
        "description": "Blocking single-member sorted-set pop: BZPOPMIN key [key ...] timeout. Takes `keys` as a list of key names, at most 1000, and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging). Pops the lowest-scoring member of the first non-empty sorted set in the list at once, answering {\"key\": ..., \"member\": ..., \"score\": ...}; when every key is missing it waits up to `timeout` seconds for a member to appear and answers null on timeout. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty sorted set errors at once with WRONGTYPE and pops nothing, and keys after the one popped from are never looked at; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Popping the last member deletes the key. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing. Use kv_bzmpop to pop several members or choose min/max per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "timeout": {"type": "number"},
            },
            "required": ["keys", "timeout"],
        },
    },
    {
        "name": "kv_bzpopmax",
        "description": "Blocking single-member sorted-set pop: BZPOPMAX key [key ...] timeout. Takes `keys` as a list of key names, at most 1000, and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging). Pops the highest-scoring member of the first non-empty sorted set in the list at once, answering {\"key\": ..., \"member\": ..., \"score\": ...}; when every key is missing it waits up to `timeout` seconds for a member to appear and answers null on timeout. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty sorted set errors at once with WRONGTYPE and pops nothing, and keys after the one popped from are never looked at; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Popping the last member deletes the key. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing. Use kv_bzmpop to pop several members or choose min/max per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "timeout": {"type": "number"},
            },
            "required": ["keys", "timeout"],
        },
    },
    {
        "name": "kv_zrandmember",
        "description": "A random member (or members) of a sorted set: ZRANDMEMBER key [count [WITHSCORES]]. Without a count returns one member as a string, or null when the key does not exist. With a count returns a list of member names: a positive count returns distinct members (at most the whole set), a negative count samples with replacement so members may repeat, and 0 returns an empty list. Pass withscores=true with a count for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. The set is not changed. At most 1000 members per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
                "withscores": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zscan",
        "description": "Walk the members of a sorted set one bounded page at a time with cinder's real ZSCAN. Returns {\"members\": [...], \"cursor\": str, \"done\": bool, \"batch_size\": n}: at most `batch_size` members per page (default 100) — COUNT is exact here, cinder stops the page at that many matching members. Pass the returned `cursor` back to fetch the next page; pass \"\" (or omit it) to start. When `done` is true the cursor is \"\" and the walk is finished. The cursor is opaque: pass it back verbatim, do not read meaning into it. Pass `pattern` to match member names only, with the same glob (* and ?), and `withscores: true` for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. A missing key is done at once, with no members. Members come back in score order, lowest first, not sorted by name; members added or deleted between pages can shift the window, the same caveats real ZSCAN has.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "pattern": {"type": "string"},
                "batch_size": {"type": "integer"},
                "cursor": {"type": "string"},
                "withscores": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_zunion",
        "description": "The union of several sorted sets: ZUNION numkeys key [key ...] [WITHSCORES]. Takes `keys` as a list of key names, at most 1000. A member in several sets appears once, with the sum of its scores, lowest score first, member name breaking ties. A missing key counts as an empty set. Pass `withscores: true` for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. The union holds at most 1000 members; a wider union fails instead of returning a truncated list. Cinder has no WEIGHTS or AGGREGATE variants for ZUNION itself; `kv_zunionstore` stores the union at a destination key instead of returning it, and does take WEIGHTS and AGGREGATE.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "withscores": {"type": "boolean"},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_zinter",
        "description": "The intersection of several sorted sets: ZINTER numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]. Takes `keys` as a list of key names, at most 1000. A member must be in every set to appear, once, lowest score first, member name breaking ties. Pass `weights` as a list of numbers, one per key, to multiply each set's scores before aggregating (defaults to 1 per key); pass `aggregate` as \"sum\", \"min\" or \"max\" to combine a member's weighted scores (defaults to \"sum\"). A missing key counts as an empty set, so an intersection with one is empty. Pass `withscores: true` for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. The intersection holds at most 1000 members; a wider intersection fails instead of returning a truncated list. Use `kv_zinterstore` to store the intersection at a destination key instead of returning it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "weights": {"type": "array", "items": {"type": "number"}},
                "aggregate": {"type": "string"},
                "withscores": {"type": "boolean"},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_zintercard",
        "description": "How many members the sorted sets have in common, without returning them: ZINTERCARD numkeys key [key ...] [LIMIT limit]. Takes `keys` as a list of key names, at most 1000, and returns the cardinality of their intersection; scores play no part. A missing key counts as an empty set, so an intersection with any missing key counts 0, and a single key counts the whole set. The optional `limit` stops counting as soon as the cardinality reaches it, so a result equal to the limit means at least that many; `limit: 0` (the default) means no limit, and a negative limit fails. The sorted sets are not changed.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "limit": {"type": "integer"},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_zdiff",
        "description": "The difference of several sorted sets: ZDIFF numkeys key [key ...] [WITHSCORES]. Takes `keys` as a list of key names, at most 1000. The members of the first set that are in none of the other sets, once each, in the first set's score order, member name breaking ties, with the first set's scores. A missing key counts as an empty set, so a difference against only missing keys is the whole first set, and a missing first key diffs to nothing. Pass `withscores: true` for a list of {\"member\": ..., \"score\": ...} objects instead of plain member names. The difference holds at most 1000 members; a wider difference fails instead of returning a truncated list. Use `kv_zdiffstore` to store the difference at a destination key instead of returning it.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "withscores": {"type": "boolean"},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_zunionstore",
        "description": "Store the union of several sorted sets at a destination key: ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]. Takes `destination` and `keys` as a list of key names, at most 1000, and returns the number of members stored. A member in several sets is stored once, with the sum of its scores by default; pass `weights` as a list of numbers, one per key, to multiply each set's scores before combining them (defaults to 1 per key), and `aggregate` as \"sum\", \"min\" or \"max\" to combine a member's weighted scores (defaults to \"sum\"). A missing key counts as an empty set. The destination is overwritten whatever it held — any type — and its TTL is cleared; an empty result deletes the destination instead of leaving an empty set, and the destination may itself be one of the input keys, since the union is computed before it is touched. When the destination already holds exactly the result, nothing is written and its TTL is kept. Fails with WRONGTYPE on an input key holding anything but a sorted set, and a failed store leaves the destination and its TTL untouched.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
                "weights": {"type": "array", "items": {"type": "number"}},
                "aggregate": {"type": "string"},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_zinterstore",
        "description": "Store the intersection of several sorted sets at a destination key: ZINTERSTORE destination numkeys key [key ...] [WEIGHTS weight ...] [AGGREGATE SUM|MIN|MAX]. Takes `destination` and `keys` as a list of key names, at most 1000, and returns the number of members stored. A member must be in every set to be stored, once, with its weighted scores combined by the aggregate; pass `weights` as a list of numbers, one per key, to multiply each set's scores before aggregating (defaults to 1 per key), and `aggregate` as \"sum\", \"min\" or \"max\" (defaults to \"sum\"). A missing key counts as an empty set, so an intersection with one stores nothing. The destination is overwritten whatever it held — any type — and its TTL is cleared; an empty result deletes the destination instead of leaving an empty set, and the destination may itself be one of the input keys, since the intersection is computed before it is touched. When the destination already holds exactly the result, nothing is written and its TTL is kept. Fails with WRONGTYPE on an input key holding anything but a sorted set, and a failed store leaves the destination and its TTL untouched.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
                "weights": {"type": "array", "items": {"type": "number"}},
                "aggregate": {"type": "string"},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_zdiffstore",
        "description": "Store the difference of several sorted sets at a destination key: ZDIFFSTORE destination numkeys key [key ...]. Takes `destination` and `keys` as a list of key names, at most 1000, and returns the number of members stored. The members of the first set that are in none of the other sets are stored, once each, with the first set's scores. A missing key counts as an empty set, so a difference against only missing keys stores the whole first set, and a missing first key stores nothing. There are no WEIGHTS or AGGREGATE options — the scores come from the first set, as in Redis — so the tool does not offer them. The destination is overwritten whatever it held — any type — and its TTL is cleared; an empty result deletes the destination instead of leaving an empty set, and the destination may itself be one of the input keys, since the difference is computed before it is touched. When the destination already holds exactly the result, nothing is written and its TTL is kept. Fails with WRONGTYPE on an input key holding anything but a sorted set, and a failed store leaves the destination and its TTL untouched.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_pfadd",
        "description": "Add elements to a HyperLogLog: PFADD key element [element ...]. Takes `key` and `elements` as a list of strings, at least one. Returns 1 when the estimate changed (at least one register moved), 0 when every element was already counted. Creates the key when it does not exist and preserves its TTL; fails with WRONGTYPE on a key holding a container or a plain string that is not a HyperLogLog. Cinder stores the HyperLogLog as a string value with an HLL1 header, so PFADD never changes the key's type.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "elements": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "elements"],
        },
    },
    {
        "name": "kv_pfcount",
        "description": "Estimate the number of distinct elements in one or more HyperLogLogs: PFCOUNT key [key ...]. Takes `keys` as a list of key names, at most 1000. Returns the estimate as an integer; several keys are merged register-wise, so the estimate is for the union of the keys. A missing key counts as an empty set, so PFCOUNT of only missing keys is 0. Fails with WRONGTYPE on a key holding a container or a plain string that is not a HyperLogLog. The estimate is approximate: small cardinalities come back exact, large ones within about one percent — the same approximation real HyperLogLog gives.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_pfmerge",
        "description": "Merge several HyperLogLogs into a destination key: PFMERGE destination source [source ...]. Takes `destination` and `sources` as a list of key names, at least one, at most 1000. Returns \"OK\". The destination is created when it does not exist and overwritten wholesale when it does — its old registers are discarded, not unioned in, unless it is itself one of the sources — and its TTL is cleared. A missing source counts as an empty set, so merging only missing sources creates an empty HyperLogLog. Sources are never modified, and the destination may itself be a source. Fails with WRONGTYPE on a key holding a container or a plain string that is not a HyperLogLog, at either end. Cinder stores the HyperLogLog as a string value with an HLL1 header, so PFMERGE never changes the key's type.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "sources": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["destination", "sources"],
        },
    },
    {
        "name": "kv_geoadd",
        "description": "Add members with coordinates to a geo set: GEOADD key [NX | XX | CH] longitude latitude member [longitude latitude member ...]. Takes `members` as an object mapping member names to [longitude, latitude] pairs. Longitude is -180 to 180, latitude -85.05112878 to 85.05112878, as in Redis. With `nx: true` only members not already in the set are added, with `xx: true` only members already in the set are updated (a new member is skipped, and on a missing key nothing is created), and `nx` and `xx` cannot be used together; with `ch: true` the call returns the number of members added or changed instead of just the number added. Returns the number of members newly added; re-adding a member at its current coordinates is a no-op (0), and moving a member to new coordinates returns 0 added but updates its position. Every coordinate is checked before anything is applied, so a bad one fails the whole call with nothing written. Cinder stores the set as a sorted set of 52-bit geohash scores, so it reads back as a zset (ZRANGE, ZSCORE, ZCARD all work on it), and preserves the key's TTL. Fails with WRONGTYPE on a key holding anything but a sorted set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "object"},
                "nx": {"type": "boolean"},
                "xx": {"type": "boolean"},
                "ch": {"type": "boolean"},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_geodist",
        "description": "The distance between two members of a geo set: GEODIST key member1 member2 [m | km | ft | mi]. Returns the distance as a number in the requested unit (\"m\" by default), or null when the key or either member does not exist. Cinder answers with four decimals, so the distance is rounded to four decimal places in the requested unit. The distance is the Haversine distance between the centres of the members' geohash cells, as in Redis, not between the coordinates as given. Fails with WRONGTYPE on a key holding anything but a sorted set, and with a bad unit even when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member1": {"type": "string"},
                "member2": {"type": "string"},
                "unit": {"type": "string"},
            },
            "required": ["key", "member1", "member2"],
        },
    },
    {
        "name": "kv_geopos",
        "description": "The positions of several members of a geo set: GEOPOS key member [member ...]. Takes `members` as a list of member names, at most 1000. Returns the positions in the same order as a list of {\"longitude\": ..., \"latitude\": ...} objects, with null for a member that is not in the set — and null for every member when the key does not exist. The coordinates are the centres of the members' geohash cells, as in Redis, so they come back a hair off the coordinates as given. A member whose score does not decode as a geohash (a member added with ZADD holding a score of 0, a negative score, NaN, or 2^64 or more) also answers null. Fails with WRONGTYPE on a key holding anything but a sorted set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_geohash",
        "description": "The geohash strings of several members of a geo set: GEOHASH key member [member ...]. Takes `members` as a list of member names, at most 1000. Returns the 11-character base32 geohash strings in the same order, with null for a member that is not in the set — and null for every member when the key does not exist. The string is re-encoded from the centre of the member's geohash cell over the standard [-90, 90] latitude range, as in Redis, and its eleventh character is always \"0\": 52 bits cannot fill 55, so the last five are assumed zero. A member whose score does not decode as a geohash (a member added with ZADD holding a score of 0, a negative score, NaN, or 2^64 or more) also answers null. Fails with WRONGTYPE on a key holding anything but a sorted set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_geosearch",
        "description": "Search a geo set for the members inside a circle or a box: GEOSEARCH key <FROMMEMBER member | FROMLONLAT longitude latitude> <BYRADIUS radius <m | km | ft | mi> | BYBOX width height <m | km | ft | mi>> [ASC | DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]. Takes `key` plus exactly one centre — `member` for FROMMEMBER, or `longitude` and `latitude` for FROMLONLAT — and exactly one shape — `radius` for BYRADIUS, or `width` and `height` for BYBOX — with `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). `sort` is \"asc\" (nearest-first, the default) or \"desc\"; `count` limits the hits (at most 1000 returned), and `any: true` with a count takes the first N in (score, member) order without sorting. Returns the member names in distance order, or with `withdist` / `withhash` / `withcoord` one object per hit — {\"member\": ..., \"distance\": ..., \"hash\": ..., \"coord\": {\"longitude\": ..., \"latitude\": ...}} with only the requested fields, in that order: the distance is in the shape's unit with four decimals, the hash is the 52-bit geohash score as an integer, the coordinates are the centres of the members' geohash cells. A missing key answers an empty list. Fails with WRONGTYPE on a key holding anything but a sorted set, and when a FROMMEMBER member does not exist or has no position.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
                "longitude": {"type": "number"},
                "latitude": {"type": "number"},
                "radius": {"type": "number"},
                "width": {"type": "number"},
                "height": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "withdist": {"type": "boolean"},
                "withhash": {"type": "boolean"},
                "withcoord": {"type": "boolean"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_geosearchstore",
        "description": "Store the members of a geo set inside a circle or a box at a destination key: GEOSEARCHSTORE destination key <FROMMEMBER member | FROMLONLAT longitude latitude> <BYRADIUS radius <m | km | ft | mi> | BYBOX width height <m | km | ft | mi>> [ASC | DESC] [COUNT count [ANY]] [STOREDIST]. Takes `destination` and `key` plus exactly one centre — `member` for FROMMEMBER, or `longitude` and `latitude` for FROMLONLAT — and exactly one shape — `radius` for BYRADIUS, or `width` and `height` for BYBOX — with `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). `sort` is \"asc\" (nearest-first, the default) or \"desc\"; `count` limits the hits (at most 1000 stored), and `any: true` with a count takes the first N in (score, member) order without sorting. The hits are stored at the destination as a sorted set with their geohash scores, or with `storedist: true` with their distances in the shape's unit as scores, and the call returns the number stored. Either overwrites the destination whatever it held and clears its TTL; an empty result deletes the destination instead; the destination may be the source key itself. A missing key stores 0. Fails with WRONGTYPE on a key holding anything but a sorted set, and when a FROMMEMBER member does not exist or has no position. Cinder has no WITH* options for GEOSEARCHSTORE, so the tool does not offer them.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "key": {"type": "string"},
                "member": {"type": "string"},
                "longitude": {"type": "number"},
                "latitude": {"type": "number"},
                "radius": {"type": "number"},
                "width": {"type": "number"},
                "height": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "storedist": {"type": "boolean"},
            },
            "required": ["destination", "key"],
        },
    },
    {
        "name": "kv_georadius",
        "description": "Search a geo set for the members inside a circle around a point: GEORADIUS key longitude latitude radius <m | km | ft | mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC | DESC] [STORE key | STOREDIST key]. Takes `key`, `longitude`, `latitude`, `radius`, and `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). The same `sort` / `count` / `any` / `withdist` / `withhash` / `withcoord` options as kv_geosearch, returning the member names or the member objects. With `store`, the hits are stored at the destination as a sorted set with their geohash scores and the call returns the number stored; with `storedist`, they are stored with their distances in the radius unit as scores. Either overwrites the destination whatever it held and clears its TTL; an empty result deletes the destination instead; the destination may be the source key itself. `store` / `storedist` cannot be combined with the `with*` options. A missing key answers an empty list (or 0 stored). Fails with WRONGTYPE on a key holding anything but a sorted set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "longitude": {"type": "number"},
                "latitude": {"type": "number"},
                "radius": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "withdist": {"type": "boolean"},
                "withhash": {"type": "boolean"},
                "withcoord": {"type": "boolean"},
                "store": {"type": "string"},
                "storedist": {"type": "string"},
            },
            "required": ["key", "longitude", "latitude", "radius"],
        },
    },
    {
        "name": "kv_georadiusbymember",
        "description": "Search a geo set for the members inside a circle around one of its members: GEORADIUSBYMEMBER key member radius <m | km | ft | mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC | DESC] [STORE key | STOREDIST key]. Takes `key`, `member`, `radius`, and `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). The same `sort` / `count` / `any` / `withdist` / `withhash` / `withcoord` options and the same `store` / `storedist` behaviour as kv_georadius: the hits are stored at the destination with their geohash scores or their distances, overwriting it whatever it held and clearing its TTL, an empty result deletes it, and the destination may be the source key itself. A missing key answers an empty list (or 0 stored). Fails with WRONGTYPE on a key holding anything but a sorted set, and when the centre member does not exist or has no position.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
                "radius": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "withdist": {"type": "boolean"},
                "withhash": {"type": "boolean"},
                "withcoord": {"type": "boolean"},
                "store": {"type": "string"},
                "storedist": {"type": "string"},
            },
            "required": ["key", "member", "radius"],
        },
    },
    {
        "name": "kv_georadius_ro",
        "description": "Search a geo set for the members inside a circle around a point, read-only: GEORADIUS_RO key longitude latitude radius <m | km | ft | mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC | DESC]. Takes `key`, `longitude`, `latitude`, `radius`, and `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). The same `sort` / `count` / `any` / `withdist` / `withhash` / `withcoord` options as kv_georadius, returning the member names or the member objects — but no `store` / `storedist`: cinder refuses STORE and STOREDIST on the read-only variant, so the tool rejects them before anything is sent. The command never writes, never logs to the AOF, and never replicates, so it is safe to run on a replica. A missing key answers an empty list. Fails with WRONGTYPE on a key holding anything but a sorted set.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "longitude": {"type": "number"},
                "latitude": {"type": "number"},
                "radius": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "withdist": {"type": "boolean"},
                "withhash": {"type": "boolean"},
                "withcoord": {"type": "boolean"},
            },
            "required": ["key", "longitude", "latitude", "radius"],
        },
    },
    {
        "name": "kv_georadiusbymember_ro",
        "description": "Search a geo set for the members inside a circle around one of its members, read-only: GEORADIUSBYMEMBER_RO key member radius <m | km | ft | mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC | DESC]. Takes `key`, `member`, `radius`, and `unit` (\"m\" by default, \"km\" / \"ft\" / \"mi\" in any case). The same `sort` / `count` / `any` / `withdist` / `withhash` / `withcoord` options as kv_georadiusbymember, returning the member names or the member objects — but no `store` / `storedist`: cinder refuses STORE and STOREDIST on the read-only variant, so the tool rejects them before anything is sent. The command never writes, never logs to the AOF, and never replicates, so it is safe to run on a replica. A missing key answers an empty list. Fails with WRONGTYPE on a key holding anything but a sorted set, and when the centre member does not exist or has no position.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
                "radius": {"type": "number"},
                "unit": {"type": "string"},
                "sort": {"type": "string"},
                "count": {"type": "integer"},
                "any": {"type": "boolean"},
                "withdist": {"type": "boolean"},
                "withhash": {"type": "boolean"},
                "withcoord": {"type": "boolean"},
            },
            "required": ["key", "member", "radius"],
        },
    },
    {
        "name": "kv_lpush",
        "description": "Push elements onto the head of a list: LPUSH key element [element ...]. Takes `elements` as a list of strings. Returns the length of the list after the push; several elements at once are pushed left one at a time, so the last element ends up at the head. Creates the list when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "elements": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "elements"],
        },
    },
    {
        "name": "kv_rpush",
        "description": "Push elements onto the tail of a list: RPUSH key element [element ...]. Takes `elements` as a list of strings. Returns the length of the list after the push; several elements at once are appended in order. Creates the list when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "elements": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "elements"],
        },
    },
    {
        "name": "kv_lrange",
        "description": "Elements of a list in an index range: LRANGE key start stop. Negative indices count from the end, as in Redis. start defaults to 0 and stop to -1. At most 1000 elements per call; narrow the range for a longer list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_llen",
        "description": "The length of a list: LLEN key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_lpop",
        "description": "Remove and return the first element of a list: LPOP key [count]. Without count, returns one element, or null when the key does not exist. With count (0 to 1000), returns up to that many elements as a list in pop order, head first — a count past the end pops the whole list, and null when the key does not exist or count is 0, as cinder 0.115.0 answers. Popping the last element deletes the key, as in Redis; a partial pop keeps the TTL.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_rpop",
        "description": "Remove and return the last element of a list: RPOP key [count]. Without count, returns one element, or null when the key does not exist. With count (0 to 1000), returns up to that many elements as a list in pop order, tail first — a count past the end pops the whole list, and null when the key does not exist or count is 0, as cinder 0.115.0 answers. Popping the last element deletes the key, as in Redis; a partial pop keeps the TTL.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_lmpop",
        "description": "Remove and return element(s) from the first non-empty list in a key list: LMPOP numkeys key [key ...] <LEFT|RIGHT> [COUNT count]. Takes `keys` as a list of key names, at most 1000, and `where` as \"left\" or \"right\" (any case) for the head or tail end; `count` defaults to 1 and must be positive. Returns {\"key\": ..., \"elements\": [...]} naming the key popped from, elements in pop order (head-first for left, tail-first for right), or null when every key is missing. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty list is a WRONGTYPE error that pops nothing, and keys after the one popped from are never looked at. A count past the end pops the whole list, and popping the last element deletes the key. This never waits for an element to appear; use kv_blmpop to block until one does.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "where": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["keys", "where"],
        },
    },
    {
        "name": "kv_blmpop",
        "description": "Blocking kv_lmpop: BLMPOP timeout numkeys key [key ...] <LEFT|RIGHT> [COUNT count]. Takes `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging), `keys` as a list of key names, at most 1000, `where` as \"left\" or \"right\" (any case), and an optional positive `count` (default 1). Pops at once from the first non-empty list in the list, exactly like kv_lmpop, answering {\"key\": ..., \"elements\": [...]} in pop order; when every key is missing it waits up to `timeout` seconds for an element to appear and answers null on timeout. COUNT pops up to that many of what is there when it wakes — it does not wait for the full count. A wrong-type key met before any non-empty list errors at once with WRONGTYPE and pops nothing; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "timeout": {"type": "number"},
                "keys": {"type": "array", "items": {"type": "string"}},
                "where": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["timeout", "keys", "where"],
        },
    },
    {
        "name": "kv_blpop",
        "description": "Blocking single-element list pop from the head: BLPOP key [key ...] timeout. Takes `keys` as a list of key names, at most 1000, and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging). Pops the first element of the first non-empty list in the list at once, answering {\"key\": ..., \"element\": ...}; when every key is missing it waits up to `timeout` seconds for an element to appear and answers null on timeout. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty list errors at once with WRONGTYPE and pops nothing, and keys after the one popped from are never looked at; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Popping the last element deletes the key. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing. Use kv_blmpop to pop several elements or choose the end per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "timeout": {"type": "number"},
            },
            "required": ["keys", "timeout"],
        },
    },
    {
        "name": "kv_brpop",
        "description": "Blocking single-element list pop from the tail: BRPOP key [key ...] timeout. Takes `keys` as a list of key names, at most 1000, and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging). Pops the last element of the first non-empty list in the list at once, answering {\"key\": ..., \"element\": ...}; when every key is missing it waits up to `timeout` seconds for an element to appear and answers null on timeout. Keys are scanned in order: a missing key is skipped, a wrong-type key met before any non-empty list errors at once with WRONGTYPE and pops nothing, and keys after the one popped from are never looked at; a key that turns wrong-type while waiting is skipped, so a later key can still release the wait. Popping the last element deletes the key. Waiters on a key are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when every key is missing. Use kv_blmpop to pop several elements or choose the end per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "timeout": {"type": "number"},
            },
            "required": ["keys", "timeout"],
        },
    },
    {
        "name": "kv_lindex",
        "description": "The element of a list at an index: LINDEX key index. Negative indices count from the end, as in Redis. Returns null when the key does not exist or the index is out of range.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "index": {"type": "integer"},
            },
            "required": ["key", "index"],
        },
    },
    {
        "name": "kv_lset",
        "description": "Set the element of a list at an index: LSET key index value. Negative indices count from the end, as in Redis. Returns OK. Fails when the key does not exist or the index is out of range.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "index": {"type": "integer"},
                "value": {"type": "string"},
            },
            "required": ["key", "index", "value"],
        },
    },
    {
        "name": "kv_linsert",
        "description": "Insert an element into a list before or after a pivot: LINSERT key BEFORE|AFTER pivot element. Takes `where` as \"before\" or \"after\" and `pivot` as the element to insert beside. Returns the length of the list after the insert, 0 when the pivot is not found, -1 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "where": {"type": "string"},
                "pivot": {"type": "string"},
                "element": {"type": "string"},
            },
            "required": ["key", "where", "pivot", "element"],
        },
    },
    {
        "name": "kv_lpushx",
        "description": "Push elements onto the head of an existing list: LPUSHX key element [element ...]. Takes `elements` as a list of strings. Returns the length of the list after the push, or 0 when the key does not exist — unlike kv_lpush it never creates the list. Several elements at once are pushed left one at a time, so the last element ends up at the head.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "elements": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "elements"],
        },
    },
    {
        "name": "kv_rpushx",
        "description": "Push elements onto the tail of an existing list: RPUSHX key element [element ...]. Takes `elements` as a list of strings. Returns the length of the list after the push, or 0 when the key does not exist — unlike kv_rpush it never creates the list. Several elements at once are appended in order.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "elements": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "elements"],
        },
    },
    {
        "name": "kv_ltrim",
        "description": "Trim a list to an index range: LTRIM key start stop. Negative indices count from the end, as in Redis. Returns OK. A range that keeps nothing deletes the key, as in Redis; a missing key is a no-op that still returns OK.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "start": {"type": "integer"},
                "stop": {"type": "integer"},
            },
            "required": ["key", "start", "stop"],
        },
    },
    {
        "name": "kv_lpos",
        "description": "Indexes of the elements of a list equal to an element: LPOS key element [RANK rank] [COUNT count] [MAXLEN len]. Without count, returns the index of the rank-th match (rank defaults to 1 from the head; a negative rank counts from the tail, so -1 is the last match), or null when the key does not exist or nothing matches. With count (0 to 1000), returns up to that many indexes starting at the rank-th match, in search order (a negative rank descends); count 0 means every match from there on, at most 1000 indexes per call, and a missing key or no match answers an empty list. maxlen limits how many elements are examined from the search end (0, the default, examines the whole list). A rank of 0, a negative count, or a negative maxlen fails as invalid params, as cinder 0.116.0 answers. A read: the list is untouched.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "element": {"type": "string"},
                "rank": {"type": "integer"},
                "count": {"type": "integer"},
                "maxlen": {"type": "integer"},
            },
            "required": ["key", "element"],
        },
    },
    {
        "name": "kv_lrem",
        "description": "Remove elements of a list equal to an element: LREM key count element. A positive count removes up to that many matches from the head, a negative count up to that many from the tail, and a count of 0 removes every match. Returns how many were removed; 0 when the key does not exist or nothing matches. Removing the last element deletes the key, as in Redis; a partial removal keeps the TTL.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
                "element": {"type": "string"},
            },
            "required": ["key", "count", "element"],
        },
    },
    {
        "name": "kv_lmove",
        "description": "Move one element between lists: LMOVE source destination LEFT|RIGHT LEFT|RIGHT. Takes `source` and `destination` as key names and `from` / `to` as \"left\" or \"right\". Removes the element from one end of the source and puts it at one end of the destination, creating the destination when it does not exist, and returns the moved element. Returns null when the source does not exist or is empty; moving the last element out deletes the source key, as in Redis. When source and destination are the same key the element is rotated within the list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "from": {"type": "string"},
                "to": {"type": "string"},
            },
            "required": ["source", "destination", "from", "to"],
        },
    },
    {
        "name": "kv_blmove",
        "description": "Blocking kv_lmove: BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout. Takes `source` and `destination` as key names, `from` / `to` as \"left\" or \"right\" (any case), and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging), sent last in cinder's syntax. Moves at once when the source has an element, exactly like kv_lmove — creating the destination when it does not exist, deleting the source when its last element leaves, rotating within the list when source and destination are the same key, and keeping the destination's TTL — and returns the moved element. When the source is missing it waits up to `timeout` seconds for an element to appear and answers null on timeout, changing nothing. A wrong-type source, or a wrong-type destination once the source has an element, errors at once with WRONGTYPE and leaves the source untouched; a missing source with a wrong-type destination waits and times out null, because the destination is only checked once there is an element to move, and a source or destination that turns wrong-type while waiting is skipped on re-check, so fixing it while the element is still there can still release the wait. Waiters on a source are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when the source is missing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "from": {"type": "string"},
                "to": {"type": "string"},
                "timeout": {"type": "number"},
            },
            "required": ["source", "destination", "from", "to",
                         "timeout"],
        },
    },
    {
        "name": "kv_rpoplpush",
        "description": "Move the tail element of a list to the head of another: RPOPLPUSH source destination, cinder 0.117.0's deprecated alias for LMOVE source destination RIGHT LEFT (kv_lmove with from=\"right\", to=\"left\" does the same). Takes `source` and `destination` as key names. Returns the moved element, creating the destination when it does not exist and keeping its TTL; returns null when the source does not exist or is empty, moving the last element out deletes the source key, and a same-key move rotates the list, as in Redis. A wrong-type source, or a wrong-type destination once the source has an element, errors with WRONGTYPE and leaves the source untouched.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
            },
            "required": ["source", "destination"],
        },
    },
    {
        "name": "kv_brpoplpush",
        "description": "Blocking kv_rpoplpush: BRPOPLPUSH source destination timeout, cinder 0.117.0's deprecated alias for BLMOVE source destination RIGHT LEFT timeout (kv_blmove with from=\"right\", to=\"left\" does the same). Takes `source` and `destination` as key names and `timeout` in seconds (a number, more than 0 and at most 4: cinder's 0 would wait forever and the socket to cinder times out after 5 seconds, so both fail here as invalid params instead of hanging), sent last in cinder's syntax. Moves the source's tail element to the destination's head at once when the source has an element, exactly like kv_rpoplpush — creating the destination when it does not exist, deleting the source when its last element leaves, rotating within the list when source and destination are the same key, and keeping the destination's TTL — and returns the moved element. When the source is missing it waits up to `timeout` seconds for an element to appear and answers null on timeout, changing nothing. A wrong-type source, or a wrong-type destination once the source has an element, errors at once with WRONGTYPE and leaves the source untouched; a missing source with a wrong-type destination waits and times out null, because the destination is only checked once there is an element to move, and a source or destination that turns wrong-type while waiting is skipped on re-check, so fixing it while the element is still there can still release the wait. Waiters on a source are served in the order they arrived. In an atomic kv_batch it tries once at EXEC instead of blocking, answering null when the source is missing.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "timeout": {"type": "number"},
            },
            "required": ["source", "destination", "timeout"],
        },
    },
    {
        "name": "kv_rename",
        "description": "Rename a key: RENAME source destination. Moves the value, whatever type it holds, to the destination, overwriting the destination whatever it held, and keeps the source's TTL, as in Redis. Returns OK. Fails when the source does not exist or when source and destination are the same key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
            },
            "required": ["source", "destination"],
        },
    },
    {
        "name": "kv_renamenx",
        "description": "Rename a key only when the destination does not exist: RENAMENX source destination. Moves the value, whatever type it holds, and keeps the source's TTL, as in Redis. Returns 1 when it renamed, 0 when the destination already existed and nothing moved. Fails when the source does not exist or when source and destination are the same key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
            },
            "required": ["source", "destination"],
        },
    },
    {
        "name": "kv_copy",
        "description": "Copy a key: COPY source destination [REPLACE]. Deep-copies the value, whatever type it holds, to the destination, keeping the source's TTL, as in Redis — the source is left untouched. Returns 1 when it copied, 0 when the source does not exist or the destination already exists and replace was not given. With replace: true an existing destination is overwritten whatever it held. Fails when source and destination are the same key.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "replace": {"type": "boolean"},
            },
            "required": ["source", "destination"],
        },
    },
    {
        "name": "kv_unlink",
        "description": "Delete keys without blocking: UNLINK key [key ...]. Takes `key` for one key, or `keys` as a list of key names (at most 1000) — exactly one of the two. Returns the number of keys deleted; a key that does not exist counts 0, and a key named twice is deleted once and counts once. Cinder is single-threaded with no reclamation thread, so it deletes synchronously, exactly like DEL — the command exists so clients that unlink work unchanged.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": [],
        },
    },
    {
        "name": "kv_sadd",
        "description": "Add members to a set: SADD key member [member ...]. Takes `members` as a list of member names. Returns the number of members that were newly added (adding a member already present returns 0 for it). Creates the set when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_smembers",
        "description": "The members of a set: SMEMBERS key. Returns the members in cinder's order. At most 1000 members per call; a larger set fails instead of returning a silently truncated list.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_sscan",
        "description": "Walk the members of a set one bounded page at a time with cinder's real SSCAN. Returns {\"members\": [...], \"cursor\": str, \"done\": bool, \"batch_size\": n}: at most `batch_size` members per page (default 100) — COUNT is exact here, cinder stops the page at that many matching members. Pass the returned `cursor` back to fetch the next page; pass \"\" (or omit it) to start. When `done` is true the cursor is \"\" and the walk is finished. The cursor is opaque: pass it back verbatim, do not read meaning into it. Pass `pattern` to match member names only, with the same glob (* and ?). A missing key is done at once, with no members. Members come back in the set's storage order, which is insertion order; members added or deleted between pages can shift the window, the same caveats real SSCAN has.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "pattern": {"type": "string"},
                "batch_size": {"type": "integer"},
                "cursor": {"type": "string"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_scard",
        "description": "The number of members in a set: SCARD key. Returns 0 when the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {"key": {"type": "string"}},
            "required": ["key"],
        },
    },
    {
        "name": "kv_srem",
        "description": "Remove members from a set: SREM key member [member ...]. Takes `members` as a list of member names. Returns the number of members actually removed (removing a member that is not present counts 0). Removing the last member deletes the key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_sismember",
        "description": "Test whether a value is a member of a set: SISMEMBER key member. Returns 1 if the member is present, 0 if it is not or the key does not exist.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "member": {"type": "string"},
            },
            "required": ["key", "member"],
        },
    },
    {
        "name": "kv_object",
        "description": "Inspect a key's internals: OBJECT ENCODING|IDLETIME|REFCOUNT|FREQ key. Pass `subcommand` as \"encoding\", \"idletime\", \"refcount\" or \"freq\". ENCODING answers the value's real internal representation — \"raw\" for a string, \"quicklist\" for a list, \"hashtable\" for a set or hash, \"skiplist\" for a sorted set, \"stream\" for a stream — or null when the key does not exist. IDLETIME answers whole seconds since the key was last read or written, or null when the key does not exist; calling it does not reset the clock. REFCOUNT and FREQ are honest errors on an existing key — cinder tracks no reference counts and evicts by LRU, not LFU, so there is nothing to report — and null on a missing key, as in Redis.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "subcommand": {"type": "string"},
            },
            "required": ["key", "subcommand"],
        },
    },
    {
        "name": "kv_smismember",
        "description": "Test several values for membership in a set at once: SMISMEMBER key member [member ...]. Takes `members` as a list of member names. Returns one 0 or 1 per member, in order — 1 if the member is present, 0 if it is not or the key does not exist. At most 1000 members per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "members": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["key", "members"],
        },
    },
    {
        "name": "kv_srandmember",
        "description": "A random member (or members) of a set: SRANDMEMBER key [count]. Without a count returns one member as a string, or null when the key does not exist. With a count returns a list of member names: a positive count returns distinct members (at most the whole set), a negative count samples with replacement so members may repeat, and 0 returns an empty list. The set is not changed. At most 1000 members per call. Cinder has no WITHSCORES form for sets.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_spop",
        "description": "Remove and return a random member (or members) of a set: SPOP key [count]. Without a count returns one member as a string, or null when the key does not exist. With a count returns a list of member names: distinct members (at most the whole set), and 0 returns an empty list. A count past the end pops the whole set. Popping the last member deletes the key, as in Redis. Preserves the TTL. Cinder rejects a negative count as out of range. At most 1000 members per call.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "key": {"type": "string"},
                "count": {"type": "integer"},
            },
            "required": ["key"],
        },
    },
    {
        "name": "kv_sdiff",
        "description": "The members of the first set that are in none of the other sets: SDIFF key [key ...]. Takes `keys` as a list of key names, at most 1000. The members of the first set, once each, in the first set's insertion order. A missing key counts as an empty set, so a difference against only missing keys is the whole first set, and a missing first key diffs to nothing. The sets are not changed. The difference holds at most 1000 members; a wider difference fails instead of returning a truncated list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_sdiffstore",
        "description": "Store the difference of several sets at a destination key: SDIFFSTORE destination key [key ...]. Takes `destination` and `keys` as a list of key names, at most 1000. Returns the number of members stored. The destination is overwritten whatever it held and its TTL is cleared, an empty result deletes it instead, and it may itself be one of the inputs, since the difference is computed before it is touched. When the destination already holds exactly the difference nothing is written and its TTL is kept.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_sinter",
        "description": "The members common to every set: SINTER key [key ...]. Takes `keys` as a list of key names, at most 1000. The members present in all of the sets, once each, in the first set's insertion order. A missing key counts as an empty set, so an intersection with any missing key is empty, and a single key intersects to the whole set. The sets are not changed. The intersection holds at most 1000 members; a wider intersection fails instead of returning a truncated list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_sinterstore",
        "description": "Store the intersection of several sets at a destination key: SINTERSTORE destination key [key ...]. Takes `destination` and `keys` as a list of key names, at most 1000. Returns the number of members stored. The destination is overwritten whatever it held and its TTL is cleared, an empty result deletes it instead, and it may itself be one of the inputs, since the intersection is computed before it is touched. When the destination already holds exactly the intersection nothing is written and its TTL is kept.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_sintercard",
        "description": "How many members the sets have in common, without returning them: SINTERCARD numkeys key [key ...] [LIMIT limit]. Takes `keys` as a list of key names, at most 1000, and returns the cardinality of their intersection. A missing key counts as an empty set, so an intersection with any missing key counts 0, and a single key counts the whole set. The optional `limit` stops counting as soon as the cardinality reaches it, so a result equal to the limit means at least that many; `limit: 0` (the default) means no limit, and a negative limit fails. The sets are not changed.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
                "limit": {"type": "integer"},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_sunion",
        "description": "The members present in any of the sets: SUNION key [key ...]. Takes `keys` as a list of key names, at most 1000. Every member of every set, once each, in first-seen order: each set's members in its insertion order, skipping members an earlier set already contributed. A missing key counts as an empty set, so a union with a missing key is the other sets' members, and a single key unions to the whole set. The sets are not changed. The union holds at most 1000 members; a wider union fails instead of returning a truncated list.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["keys"],
        },
    },
    {
        "name": "kv_sunionstore",
        "description": "Store the union of several sets at a destination key: SUNIONSTORE destination key [key ...]. Takes `destination` and `keys` as a list of key names, at most 1000. Returns the number of members stored. The destination is overwritten whatever it held and its TTL is cleared, an empty result deletes it instead, and it may itself be one of the inputs, since the union is computed before it is touched. When the destination already holds exactly the union nothing is written and its TTL is kept.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "destination": {"type": "string"},
                "keys": {"type": "array", "items": {"type": "string"}},
            },
            "required": ["destination", "keys"],
        },
    },
    {
        "name": "kv_smove",
        "description": "Move one member from one set to another: SMOVE source destination member. Returns 1 when the member moved, 0 when the source does not exist or does not hold the member, and then the destination is not created. The destination is created when it does not exist; a member the destination already holds still leaves the source and returns 1. Emptying the source deletes it, and both keys keep their TTLs. Moving a member within the same key returns 1 but changes nothing. A wrong-type destination fails with WRONGTYPE even for a member the source does not hold, while a missing source returns 0 before the destination is looked at.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source": {"type": "string"},
                "destination": {"type": "string"},
                "member": {"type": "string"},
            },
            "required": ["source", "destination", "member"],
        },
    },
    {
        "name": "kv_batch",
        "description": "Run several kv operations in one call, in order, and get one summary back. Each op is an object with an \"op\" naming one of kv_get, kv_set, kv_del, kv_keys, kv_dbsize, kv_lastsave, kv_info, kv_bgsave, kv_flushdb, kv_flushall, kv_randomkey, kv_select, kv_reset, kv_auth, kv_hello, kv_client_id, kv_client_info, kv_client_list, kv_client_setname, kv_client_getname, kv_client_setinfo, kv_client_kill, kv_client_pause, kv_client_unpause, kv_client_tracking, kv_client_trackinginfo, kv_client_getredir, kv_client_caching, kv_client_no_evict, kv_client_no_touch, kv_client_reply, kv_client_unblock, kv_client_help, kv_memory_usage, kv_memory_help, kv_config_get, kv_config_set, kv_config_resetstat, kv_config_help, kv_slowlog_get, kv_slowlog_len, kv_slowlog_reset, kv_slowlog_help, kv_latency_latest, kv_latency_history, kv_latency_graph, kv_latency_doctor, kv_latency_reset, kv_latency_histogram, kv_latency_help, kv_sort, kv_sort_ro, kv_dump, kv_restore, kv_migrate, kv_incr, kv_ttl, kv_pttl, kv_exists, kv_type, kv_expire, kv_pexpire, kv_expireat, kv_pexpireat, kv_persist, kv_mget, kv_mset, kv_getdel, kv_setnx, kv_setex, kv_getset, kv_append, kv_strlen, kv_decr, kv_decrby, kv_getex, kv_getrange, kv_setrange, kv_setbit, kv_getbit, kv_bitcount, kv_bitop, kv_bitfield, kv_hset, kv_hmset, kv_hget, kv_hgetall, kv_hdel, kv_hexists, kv_hlen, kv_hstrlen, kv_hrandfield, kv_hmget, kv_hsetnx, kv_hincrby, kv_hscan, kv_hkeys, kv_hvals, kv_hincrbyfloat, kv_hexpire, kv_hpexpire, kv_hexpireat, kv_hpexpireat, kv_httl, kv_hpttl, kv_hpersist, kv_xadd, kv_xrange, kv_xrevrange, kv_xlen, kv_xread, kv_xreadgroup, kv_xpending, kv_xgroup_create, kv_xack, kv_xclaim, kv_xdel, kv_xautoclaim, kv_xgroup_setid, kv_xgroup_destroy, kv_xgroup_delconsumer, kv_xgroup_createconsumer, kv_xinfo_stream, kv_xinfo_groups, kv_xinfo_consumers, kv_xtrim, kv_zadd, kv_zrange, kv_zrevrange, kv_zrangebyscore, kv_zrevrangebyscore, kv_zrangebylex, kv_zrevrangebylex, kv_zlexcount, kv_zcount, kv_zcard, kv_zscore, kv_zmscore, kv_zrank, kv_zrevrank, kv_zrem, kv_zremrangebyscore, kv_zremrangebyrank, kv_zremrangebylex, kv_zincrby, kv_zpopmin, kv_zpopmax, kv_zmpop, kv_bzmpop, kv_bzpopmin, kv_bzpopmax, kv_zrandmember, kv_zscan, kv_zunion, kv_zinter, kv_zintercard, kv_zdiff, kv_zunionstore, kv_zinterstore, kv_zdiffstore, kv_pfadd, kv_pfcount, kv_pfmerge, kv_geoadd, kv_geodist, kv_geopos, kv_geohash, kv_geosearch, kv_geosearchstore, kv_georadius, kv_georadiusbymember, kv_georadius_ro, kv_georadiusbymember_ro, kv_lpush, kv_rpush, kv_lrange, kv_llen, kv_lpop, kv_rpop, kv_lmpop, kv_blmpop, kv_blpop, kv_brpop, kv_lindex, kv_lset, kv_linsert, kv_lpushx, kv_rpushx, kv_ltrim, kv_lpos, kv_lrem, kv_lmove, kv_blmove, kv_rpoplpush, kv_brpoplpush, kv_rename, kv_renamenx, kv_copy, kv_unlink, kv_sadd, kv_smembers, kv_sscan, kv_scard, kv_srem, kv_sismember, kv_object, kv_smismember, kv_srandmember, kv_spop, kv_sdiff, kv_sdiffstore, kv_sinter, kv_sinterstore, kv_sintercard, kv_sunion, kv_sunionstore or kv_smove plus that tool's arguments. Ops run sequentially and the batch keeps going past a failed op; each op's result or error is reported. At most 100 ops per call. Pass atomic=true to run the ops as one MULTI/EXEC transaction instead: they execute together with no other client interleaved, and an op that fails at EXEC time is recorded in place while the rest still run. An atomic batch only takes the single-command ops (kv_keys_scan cannot run inside a transaction, and neither can kv_reset: RESET inside MULTI discards the transaction instead of queueing); an op that cannot be queued fails the whole call before anything runs, so check the ops first. A kv_xread or kv_xreadgroup with block cannot run in an atomic batch: cinder refuses to queue a BLOCK inside MULTI/EXEC, so the whole call fails; a plain kv_xread or kv_xreadgroup queues and runs at EXEC. A kv_blmpop, kv_bzmpop, kv_blpop, kv_brpop, kv_bzpopmin, kv_bzpopmax, kv_blmove or kv_brpoplpush in an atomic batch tries once at EXEC instead of blocking, answering null when every key is missing (for kv_blmove and kv_brpoplpush, when the source is missing); in a plain batch it blocks for up to its timeout like any other op. Pass watch=[...] with atomic=true to watch keys first (optimistic locking, cinder's WATCH): the transaction runs only if none of the watched keys changed since the watch was set — a watched key created, modified, deleted, expired, or created and deleted again aborts the whole batch, which answers with aborted=true and every op recorded as failed without running, so the caller can retry; cinder remembers the last deleted keys, so a create-plus-delete round trip still aborts. A write that changes nothing does not abort it — adding a member that is already in a set, or setting a hash field to the value it already holds — but setting a string to the value it already holds does count as a change, as does INCRBY 0 or appending an empty string. watch needs atomic=true and at most 1000 keys.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "atomic": {"type": "boolean"},
                "watch": {"type": "array",
                          "items": {"type": "string"}},
                "ops": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "op": {"type": "string"},
                            "key": {"type": "string"},
                            "value": {"type": "string"},
                            "ex": {"type": "integer"},
                            "px": {"type": "integer"},
                            "by": {"type": "integer"},
                            "bit": {"type": "integer"},
                            "seconds": {"type": "integer"},
                            "milliseconds": {"type": "integer"},
                            "persist": {"type": "boolean"},
                            "keys": {"type": "array", "items": {"type": "string"}},
                            "values": {"type": "object"},
                            "field": {"type": "string"},
                            # `fields` is an object for kv_hset/kv_hmset and a list
                            # of field names for kv_hdel.
                            "fields": {"type": ["object", "array"]},
                            "members": {"type": ["object", "array"]},
                            "member": {"type": "string"},
                            "increment": {"type": "number"},
                            "nx": {"type": "boolean"},
                            "xx": {"type": "boolean"},
                            "gt": {"type": "boolean"},
                            "lt": {"type": "boolean"},
                            "ch": {"type": "boolean"},
                            "incr": {"type": "boolean"},
                            "start": {"type": "integer"},
                            "stop": {"type": "integer"},
                            "min": {"type": ["number", "string"]},
                            "max": {"type": ["number", "string"]},
                            "offset": {"type": "integer"},
                            "operation": {"type": "string"},
                            "sources": {"type": "array", "items": {"type": "string"}},
                            "count": {"type": "integer"},
                            "streams": {"type": "object"},
                            "block": {"type": "integer"},
                            "timeout": {"type": "number"},
                            "withscores": {"type": "boolean"},
                            "weights": {"type": "array",
                                        "items": {"type": "number"}},
                            "aggregate": {"type": "string"},
                            "rev": {"type": "boolean"},
                            "pattern": {"type": "string"},
                            "limit": {"type": "integer"},
                            "full": {"type": "boolean"},
                            "seed": {"type": "string"},
                            "elements": {"type": "array", "items": {"type": "string"}},
                            "index": {"type": "integer"},
                            "where": {"type": "string"},
                            "pivot": {"type": "string"},
                            "element": {"type": "string"},
                            "source": {"type": "string"},
                            "destination": {"type": "string"},
                            "from": {"type": "string"},
                            "to": {"type": "string"},
                            "batch_size": {"type": "integer"},
                            "cursor": {"type": "string"},
                            "host": {"type": "string"},
                            "port": {"type": "integer"},
                            "destination_db": {"type": "integer"},
                            "timeout_ms": {"type": "integer"},
                            "copy": {"type": "boolean"},
                            "replace": {"type": "boolean"},
                        },
                        "required": ["op"],
                    },
                },
            },
            "required": ["ops"],
        },
    },
]


def _format_ms(ms):
    """A budget threshold as short text: 100, not 100.0; 0.002 as-is."""
    return str(int(ms)) if float(ms).is_integer() else "%.3f" % ms


def tools_with_budgets(metrics):
    """The tool list for tools/list, with each tool's latency budget
    advertised in its description, so a client sees the budget before
    calling instead of discovering it from a warning. Budgets come
    from the given metrics object, so per-tool env overrides are
    honoured. The TOOLS definitions themselves are not mutated."""
    listed = []
    for tool in TOOLS:
        warn_ms, slow_ms = metrics.budget_for(tool["name"])
        advertised = dict(tool)
        advertised["description"] = (
            "%s Latency budget: warn >%sms, slow >%sms."
            % (
                tool["description"],
                _format_ms(warn_ms),
                _format_ms(slow_ms),
            )
        )
        listed.append(advertised)
    return listed


def _require(args, field):
    if field not in args or args[field] is None:
        raise ValueError("missing required argument: %s" % field)
    return args[field]


def call_tool(client, name, args):
    """Run one tool against cinder. Returns a plain value for the result text."""
    args = args or {}
    if name == "kv_batch":
        return _call_batch(client, args)
    return _call_single(client, name, args)


# Ops a batch may contain: the single-key tools, not kv_batch itself
# (no nesting — a batch inside a batch buys nothing and complicates
# the summary).
BATCHABLE_TOOLS = {
    "kv_get", "kv_set", "kv_del", "kv_keys", "kv_keys_scan",
    "kv_dbsize", "kv_lastsave", "kv_info", "kv_bgsave", "kv_flushdb", "kv_flushall",
    "kv_randomkey", "kv_select", "kv_reset", "kv_auth", "kv_hello",
    "kv_client_id", "kv_client_info", "kv_client_list", "kv_client_setname", "kv_client_getname", "kv_client_setinfo", "kv_client_kill", "kv_client_pause", "kv_client_unpause", "kv_client_tracking", "kv_client_trackinginfo", "kv_client_getredir", "kv_client_caching", "kv_client_no_evict", "kv_client_no_touch", "kv_client_reply", "kv_client_unblock", "kv_client_help",
    "kv_memory_usage", "kv_memory_help",
    "kv_config_get", "kv_config_set", "kv_config_resetstat",
    "kv_config_help",
    "kv_slowlog_get", "kv_slowlog_len", "kv_slowlog_reset",
    "kv_slowlog_help",
    "kv_latency_latest", "kv_latency_history",
    "kv_latency_graph", "kv_latency_doctor",
    "kv_latency_reset", "kv_latency_histogram",
    "kv_latency_help",
    "kv_sort", "kv_sort_ro",
    "kv_dump", "kv_restore", "kv_migrate",
    "kv_incr", "kv_ttl", "kv_pttl", "kv_exists", "kv_type", "kv_expire", "kv_pexpire",
    "kv_expireat", "kv_pexpireat", "kv_persist",
    "kv_mget", "kv_mset", "kv_getdel", "kv_setnx", "kv_setex", "kv_getset",
    "kv_append", "kv_strlen", "kv_decr", "kv_decrby", "kv_getex",
    "kv_getrange", "kv_setrange",
    "kv_setbit", "kv_getbit", "kv_bitcount", "kv_bitop", "kv_bitfield",
    "kv_hset", "kv_hmset", "kv_hget", "kv_hgetall", "kv_hdel",
    "kv_hexists", "kv_hlen",
    "kv_hstrlen", "kv_hrandfield",
    "kv_hmget", "kv_hsetnx", "kv_hincrby", "kv_hscan",
    "kv_hkeys", "kv_hvals", "kv_hincrbyfloat",
    "kv_hexpire", "kv_hpexpire", "kv_hexpireat", "kv_hpexpireat",
    "kv_httl", "kv_hpttl", "kv_hpersist",
    "kv_xadd", "kv_xrange", "kv_xrevrange", "kv_xlen", "kv_xread",
    "kv_xreadgroup", "kv_xpending", "kv_xgroup_create", "kv_xack",
    "kv_xclaim", "kv_xdel", "kv_xautoclaim", "kv_xgroup_setid", "kv_xgroup_destroy",
    "kv_xgroup_delconsumer", "kv_xgroup_createconsumer",
    "kv_xinfo_stream", "kv_xinfo_groups", "kv_xinfo_consumers",
    "kv_xtrim",
    "kv_zadd", "kv_zrange", "kv_zrevrange", "kv_zrangebyscore",
    "kv_zrevrangebyscore", "kv_zrangebylex", "kv_zrevrangebylex",
    "kv_zlexcount", "kv_zcount", "kv_zcard",
    "kv_zscore", "kv_zmscore", "kv_zrank", "kv_zrevrank", "kv_zrem",
    "kv_zremrangebyscore", "kv_zremrangebyrank", "kv_zremrangebylex",
    "kv_zincrby",
    "kv_zpopmin", "kv_zpopmax", "kv_zmpop", "kv_bzmpop",
    "kv_bzpopmin", "kv_bzpopmax",
    "kv_zrandmember", "kv_zscan", "kv_zunion", "kv_zinter",
    "kv_zintercard", "kv_zdiff",
    "kv_zunionstore", "kv_zinterstore", "kv_zdiffstore",
    "kv_pfadd", "kv_pfcount", "kv_pfmerge",
    "kv_geoadd", "kv_geodist", "kv_geopos", "kv_geohash",
    "kv_geosearch", "kv_geosearchstore", "kv_georadius",
    "kv_georadiusbymember", "kv_georadius_ro",
    "kv_georadiusbymember_ro",
    "kv_lpush", "kv_rpush", "kv_lrange", "kv_llen", "kv_lpop", "kv_rpop",
    "kv_lmpop", "kv_blmpop", "kv_blpop", "kv_brpop",
    "kv_lindex", "kv_lset", "kv_linsert",
    "kv_lpushx", "kv_rpushx", "kv_ltrim", "kv_lpos", "kv_lrem",
    "kv_lmove", "kv_blmove", "kv_rpoplpush", "kv_brpoplpush",
    "kv_rename", "kv_renamenx", "kv_copy", "kv_unlink",
    "kv_sadd", "kv_smembers", "kv_sscan", "kv_scard", "kv_srem", "kv_sismember",
    "kv_object", "kv_smismember", "kv_srandmember", "kv_spop",
    "kv_sdiff", "kv_sdiffstore", "kv_sinter", "kv_sinterstore",
    "kv_sintercard", "kv_sunion", "kv_sunionstore", "kv_smove",
}

MAX_BATCH_OPS = 100

# The most keys one atomic kv_batch may watch; a wider watch list
# fails as invalid params instead of sending a huge WATCH.
MAX_WATCH_KEYS = 1000


def _call_batch(client, args):
    """Run several kv ops in order and return one summary.

    Ops run sequentially against cinder; a failed op is recorded in
    place and the batch keeps going, so one bad op never discards
    the rest. The summary is {"results": [...], "ok": n, "failed": m,
    "atomic": bool} where each result is {"op": ..., "ok": true,
    "result": ...} or {"op": ..., "ok": false, "error": ...}.
    Batch-level problems (ops missing, not a list, empty, over the
    cap) raise ValueError and fail the whole call. With
    atomic=true the ops run as one MULTI/EXEC transaction instead;
    see _call_batch_atomic. With atomic=true and watch=[...] the
    transaction is watched first: it runs only if none of the
    watched keys changed since the watch was set, and an abort
    answers with "aborted": true and every op recorded as failed
    without running. A watch needs atomic=true — a plain batch runs
    each op on its own connection, so there is no connection to
    watch on — and a watch list must hold at least one key name."""
    ops = args.get("ops")
    if not isinstance(ops, list):
        raise ValueError("kv_batch requires ops to be a list")
    if not ops:
        raise ValueError("kv_batch requires at least one op")
    if len(ops) > MAX_BATCH_OPS:
        raise ValueError(
            "kv_batch accepts at most %d ops, got %d" % (MAX_BATCH_OPS, len(ops))
        )
    atomic = args.get("atomic", False)
    if not isinstance(atomic, bool):
        raise ValueError("kv_batch atomic must be true or false")
    watch = args.get("watch")
    if watch is not None:
        if not atomic:
            raise ValueError("kv_batch watch needs atomic=true")
        if not isinstance(watch, list) or not watch:
            raise ValueError(
                "kv_batch watch needs a list of at least one key")
        if len(watch) > MAX_WATCH_KEYS:
            raise ValueError(
                "kv_batch watches at most %d keys, got %d"
                % (MAX_WATCH_KEYS, len(watch)))
        for key in watch:
            if not isinstance(key, str):
                raise ValueError(
                    "kv_batch watch keys must be strings")
    if atomic:
        return _call_batch_atomic(client, ops, watch)
    results = []
    ok_count = 0
    for op in ops:
        if not isinstance(op, dict) or not isinstance(op.get("op"), str):
            results.append(
                {"op": None, "ok": False, "error": "each op needs an op name"}
            )
            continue
        op_name = op["op"]
        if op_name not in BATCHABLE_TOOLS:
            results.append(
                {"op": op_name, "ok": False,
                 "error": "unknown or unbatchable op: %s" % op_name}
            )
            continue
        try:
            value = _call_single(client, op_name, op)
        except Exception as exc:
            results.append({"op": op_name, "ok": False, "error": str(exc)})
            continue
        results.append({"op": op_name, "ok": True, "result": value})
        ok_count += 1
    return {
        "results": results,
        "ok": ok_count,
        "failed": len(results) - ok_count,
        "atomic": False,
    }


# Ops an atomic batch may contain: the single-command tools, not
# kv_keys_scan — its cursor walk needs several round trips, one
# SCAN per page, which cannot happen inside a transaction — not
# kv_reset — RESET inside MULTI discards the transaction instead
# of queueing, so it can never be one op among others — and not
# kv_batch itself. kv_select queues like any other command; a
# non-zero index fails at EXEC time, recorded in place.
ATOMIC_BATCHABLE_TOOLS = {
    "kv_get", "kv_set", "kv_del", "kv_keys",
    "kv_dbsize", "kv_lastsave", "kv_info", "kv_bgsave", "kv_flushdb", "kv_flushall",
    "kv_randomkey", "kv_select", "kv_auth", "kv_hello",
    "kv_client_id", "kv_client_info", "kv_client_list", "kv_client_setname", "kv_client_getname", "kv_client_setinfo", "kv_client_kill", "kv_client_pause", "kv_client_unpause", "kv_client_tracking", "kv_client_trackinginfo", "kv_client_getredir", "kv_client_caching", "kv_client_no_evict", "kv_client_no_touch", "kv_client_reply", "kv_client_unblock", "kv_client_help",
    "kv_memory_usage", "kv_memory_help",
    "kv_config_get", "kv_config_set", "kv_config_resetstat",
    "kv_config_help",
    "kv_slowlog_get", "kv_slowlog_len", "kv_slowlog_reset",
    "kv_slowlog_help",
    "kv_latency_latest", "kv_latency_history",
    "kv_latency_graph", "kv_latency_doctor",
    "kv_latency_reset", "kv_latency_histogram",
    "kv_latency_help", "kv_sort",
    "kv_sort_ro",
    "kv_dump", "kv_restore", "kv_migrate",
    "kv_incr", "kv_ttl", "kv_pttl", "kv_exists", "kv_type", "kv_expire", "kv_pexpire",
    "kv_expireat", "kv_pexpireat", "kv_persist",
    "kv_mget", "kv_mset", "kv_getdel", "kv_setnx", "kv_setex", "kv_getset",
    "kv_append", "kv_strlen", "kv_decr", "kv_decrby", "kv_getex",
    "kv_getrange", "kv_setrange",
    "kv_setbit", "kv_getbit", "kv_bitcount", "kv_bitop", "kv_bitfield",
    "kv_hset", "kv_hmset", "kv_hget", "kv_hgetall", "kv_hdel",
    "kv_hexists", "kv_hlen",
    "kv_hstrlen", "kv_hrandfield",
    "kv_hmget", "kv_hsetnx", "kv_hincrby", "kv_hscan",
    "kv_hkeys", "kv_hvals", "kv_hincrbyfloat",
    "kv_hexpire", "kv_hpexpire", "kv_hexpireat", "kv_hpexpireat",
    "kv_httl", "kv_hpttl", "kv_hpersist",
    "kv_xadd", "kv_xrange", "kv_xrevrange", "kv_xlen", "kv_xread",
    "kv_xreadgroup", "kv_xpending", "kv_xgroup_create", "kv_xack",
    "kv_xclaim", "kv_xdel", "kv_xautoclaim", "kv_xgroup_setid", "kv_xgroup_destroy",
    "kv_xgroup_delconsumer", "kv_xgroup_createconsumer",
    "kv_xinfo_stream", "kv_xinfo_groups", "kv_xinfo_consumers",
    "kv_xtrim",
    "kv_zadd", "kv_zrange", "kv_zrevrange", "kv_zrangebyscore",
    "kv_zrevrangebyscore", "kv_zrangebylex", "kv_zrevrangebylex",
    "kv_zlexcount", "kv_zcount", "kv_zcard",
    "kv_zscore", "kv_zmscore", "kv_zrank", "kv_zrevrank", "kv_zrem",
    "kv_zremrangebyscore", "kv_zremrangebyrank", "kv_zremrangebylex",
    "kv_zincrby",
    "kv_zpopmin", "kv_zpopmax", "kv_zmpop", "kv_bzmpop",
    "kv_bzpopmin", "kv_bzpopmax",
    "kv_zrandmember", "kv_zscan", "kv_zunion", "kv_zinter",
    "kv_zintercard", "kv_zdiff",
    "kv_zunionstore", "kv_zinterstore", "kv_zdiffstore",
    "kv_pfadd", "kv_pfcount", "kv_pfmerge",
    "kv_geoadd", "kv_geodist", "kv_geopos", "kv_geohash",
    "kv_geosearch", "kv_geosearchstore", "kv_georadius",
    "kv_georadiusbymember", "kv_georadius_ro",
    "kv_georadiusbymember_ro",
    "kv_lpush", "kv_rpush", "kv_lrange", "kv_llen", "kv_lpop", "kv_rpop",
    "kv_lmpop", "kv_blmpop", "kv_blpop", "kv_brpop",
    "kv_lindex", "kv_lset", "kv_linsert",
    "kv_lpushx", "kv_rpushx", "kv_ltrim", "kv_lpos", "kv_lrem",
    "kv_lmove", "kv_blmove", "kv_rpoplpush", "kv_brpoplpush",
    "kv_rename", "kv_renamenx", "kv_copy", "kv_unlink",
    "kv_sadd", "kv_smembers", "kv_sscan", "kv_scard", "kv_srem",
    "kv_sismember", "kv_object", "kv_smismember", "kv_srandmember",
    "kv_spop", "kv_sdiff", "kv_sdiffstore",
    "kv_sinter", "kv_sinterstore", "kv_sintercard",
    "kv_sunion", "kv_sunionstore", "kv_smove",
}


def _call_batch_atomic(client, ops, watch=None):
    """Run the ops as one MULTI/EXEC transaction and return the same
    summary shape as the plain batch, with "atomic": true.

    Every op is turned into its argv and validated before anything
    is sent, so an op that cannot be queued (unknown name,
    kv_keys_scan, a missing required argument) fails the whole call
    up front and nothing runs. Once queued, the ops execute together
    with no other client interleaved; an op that fails at EXEC time
    (INCR on a non-integer, EXPIRE with a bad time) is recorded in
    place as an error while the rest still run, exactly as cinder's
    EXEC reports it. With `watch` the transaction is watched first:
    WATCH runs on the transaction's connection, so if any watched
    key was created, modified, deleted, expired, or created and
    deleted again between the watch and EXEC, EXEC answers nil and
    the whole batch aborts — nothing runs, and the summary carries
    "aborted": true with every op recorded as failed."""
    argv_list = []
    for op in ops:
        if not isinstance(op, dict) or not isinstance(op.get("op"), str):
            raise ValueError(
                "atomic kv_batch: each op needs an op name")
        op_name = op["op"]
        if op_name not in ATOMIC_BATCHABLE_TOOLS:
            raise ValueError(
                "atomic kv_batch: op cannot run in a transaction: %s"
                % op_name
            )
        if op_name in ("kv_zrange", "kv_zrevrange"):
            # A range with a negative bound needs the set's size to
            # know how wide it is; check the bound before anything
            # is queued, like the standalone tool does.
            _check_zrange_window(client, op, op_name)
        if op_name == "kv_lrange":
            # A range with a negative bound needs the list's length
            # to know how wide it is; check the bound before anything
            # is queued, like the standalone tool does.
            _check_lrange_window(client, op)
        argv_list.extend(_op_argvs(op_name, op))
    try:
        replies = client.transaction(argv_list, watch=watch)
    except TransactionAbortedError as exc:
        # A watched key changed, so EXEC answered nil and nothing
        # ran: every op is recorded as failed, in place, and the
        # summary names the abort so the caller can retry.
        return {
            "results": [
                {"op": op["op"], "ok": False, "error": str(exc)}
                for op in ops
            ],
            "ok": 0,
            "failed": len(ops),
            "atomic": True,
            "aborted": True,
        }
    results = []
    ok_count = 0
    # Replies are consumed in order, one per op.
    ri = 0
    for op in ops:
        op_name = op["op"]
        reply = replies[ri]
        ri += 1
        if isinstance(reply, RespError):
            results.append(
                {"op": op_name, "ok": False, "error": str(reply)})
            continue
        if op_name == "kv_keys":
            # KEYS came back as a raw list inside the transaction;
            # apply the same sampling the standalone tool does.
            value = _keys_result(reply or [], op)
        elif op_name == "kv_hello":
            # HELLO came back as the flat key/value array inside
            # the transaction; shape it into the handshake object
            # like the standalone tool does.
            value = _hello_result(reply)
        elif op_name == "kv_info":
            # INFO came back as its sectioned text inside the
            # transaction; parse it into the section object
            # like the standalone tool does. A section cinder
            # does not report is recorded as this op's error,
            # in place — the rest still run.
            try:
                value = _info_result(
                    reply, op.get("section"),
                    op.get("sections"))
            except ValueError as exc:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": str(exc)})
                continue
        elif op_name == "kv_client_info":
            # CLIENT INFO came back as the key=value line inside
            # the transaction; parse it into an object like the
            # standalone tool does.
            value = _client_info_result(reply)
        elif op_name == "kv_client_trackinginfo":
            # TRACKINGINFO came back as the flat key/value
            # array inside the transaction; shape it into an
            # object like the standalone tool does.
            value = _client_trackinginfo_result(reply)
        elif op_name == "kv_client_list":
            # CLIENT LIST came back as key=value lines inside the
            # transaction; parse them like the standalone tool
            # does. A list wider than the cap is recorded as
            # this op's error, in place, like an EXEC-time
            # failure — the rest still run.
            try:
                value = _client_list_result(reply)
            except ValueError as exc:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": str(exc)})
                continue
        elif op_name == "kv_config_get":
            # CONFIG GET came back as a flat [name, value, ...]
            # list inside the transaction; shape it into an
            # object like the standalone tool does.
            value = _config_result(reply or [])
        elif op_name == "kv_slowlog_get":
            # SLOWLOG GET came back as raw six-element
            # entry arrays inside the transaction; shape
            # them into objects like the standalone tool
            # does. A log wider than the cap is recorded
            # as this op's error, in place — the rest
            # still run.
            try:
                value = _slowlog_result(reply or [])
            except ValueError as exc:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": str(exc)})
                continue
        elif op_name == "kv_latency_latest":
            # LATENCY LATEST came back as raw [event,
            # timestamp, latest-ms, max-ms] rows inside the
            # transaction; shape them into objects like the
            # standalone tool does.
            value = _latency_latest_result(reply or [])
        elif op_name == "kv_latency_history":
            # LATENCY HISTORY came back as raw [timestamp,
            # latency-ms] pairs inside the transaction;
            # shape them into objects like the standalone
            # tool does.
            value = _latency_history_result(reply or [])
        elif op_name == "kv_latency_histogram":
            # LATENCY HISTOGRAM came back as the flat
            # [name, ["calls", n, "histogram", [bucket,
            # cumulative, ...]], ...] map inside the
            # transaction; shape it into objects like the
            # standalone tool does.
            value = _latency_histogram_result(reply or [])
        elif op_name == "kv_hgetall":
            # HGETALL came back as a flat [field, value, ...] list
            # inside the transaction; shape it into a dict like the
            # standalone tool does.
            value = _hgetall_result(reply or [])
        elif op_name == "kv_hscan":
            # HSCAN came back as [cursor, [field, value, ...]]
            # inside the transaction; shape it like the standalone
            # tool does, into one page with its resume cursor.
            value = hscan_result(
                reply, op.get("batch_size", DEFAULT_SCAN_BATCH_SIZE)
            )
        elif op_name == "kv_zscan":
            # ZSCAN came back as [cursor, [member, ...]] (or with
            # WITHSCORES, [member, score, ...]) inside the
            # transaction; shape it like the standalone tool does,
            # into one page with its resume cursor.
            value = zscan_result(
                reply, op.get("batch_size", DEFAULT_SCAN_BATCH_SIZE),
                op.get("withscores", False),
            )
        elif op_name == "kv_sscan":
            # SSCAN came back as [cursor, [member, ...]] inside the
            # transaction; shape it like the standalone tool does,
            # into one page with its resume cursor.
            value = sscan_result(
                reply, op.get("batch_size", DEFAULT_SCAN_BATCH_SIZE)
            )
        elif op_name in ("kv_sort", "kv_sort_ro"):
            # SORT / SORT_RO came back as a flat list inside the
            # transaction (or the stored slice length, with
            # store); a slice
            # wider than the cap is recorded as this op's error,
            # in place, like an EXEC-time failure — the rest
            # still run.
            if isinstance(reply, list) and len(reply) > MAX_SORT_ELEMENTS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "%s returns at most %d values; "
                              "narrow the count"
                              % (op_name, MAX_SORT_ELEMENTS)})
                continue
            value = list(reply) if isinstance(reply, list) else reply
        elif op_name in ("kv_hkeys", "kv_hvals"):
            # HKEYS/HVALS came back as a flat list inside the
            # transaction; a hash wider than the cap is recorded as
            # this op's error, in place, like an EXEC-time failure
            # — the rest still run.
            fields = list(reply or [])
            if len(fields) > MAX_HASH_FIELDS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "%s returns at most %d fields; "
                              "the hash is larger"
                              % (op_name, MAX_HASH_FIELDS)})
                continue
            value = fields
        elif op_name == "kv_hincrbyfloat":
            # HINCRBYFLOAT came back as a bulk string inside the
            # transaction; parse it like the standalone tool does.
            value = float(reply)
        elif op_name in ("kv_zrange", "kv_zrevrange"):
            # ZRANGE / ZREVRANGE came back as a flat list inside the
            # transaction; shape it like the standalone tool does,
            # including the withscores member/score objects.
            value = _zrange_result(reply or [], _zrange_args(op, op_name)[3])
        elif op_name == "kv_lrange":
            # LRANGE came back as a flat list inside the transaction;
            # a range wider than the cap is recorded as this op's
            # error, in place, like an EXEC-time failure — the rest
            # still run.
            members = list(reply or [])
            if len(members) > MAX_LRANGE_ELEMENTS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_lrange returns at most %d elements; "
                              "narrow the range" % MAX_LRANGE_ELEMENTS})
                continue
            value = members
        elif op_name == "kv_lpos":
            # LPOS with COUNT came back as a raw index list inside
            # the transaction; a wider answer than the cap is
            # recorded as this op's error, in place, like an
            # EXEC-time failure — the rest still run. Without
            # COUNT the reply is one index or null.
            if isinstance(reply, list):
                if len(reply) > MAX_LPOS_INDEXES:
                    results.append(
                        {"op": op_name, "ok": False,
                         "error": "kv_lpos returns at most %d "
                                  "indexes; narrow the count or "
                                  "maxlen" % MAX_LPOS_INDEXES})
                    continue
                value = list(reply)
            else:
                value = reply
        elif op_name == "kv_smembers":
            # SMEMBERS came back as a flat list inside the
            # transaction; a set wider than the cap is recorded as
            # this op's error, in place, like an EXEC-time failure —
            # the rest still run.
            members = list(reply or [])
            if len(members) > MAX_SMEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_smembers returns at most %d members; "
                              "the set is larger" % MAX_SMEMBERS})
                continue
            value = members
        elif op_name in ("kv_zrangebyscore", "kv_zrevrangebyscore"):
            # ZRANGEBYSCORE / ZREVRANGEBYSCORE came back as a flat
            # list inside the transaction; shape it like the
            # standalone tool does, including the withscores
            # member/score objects. A range wider than the cap is
            # recorded as this op's error, in place, like an
            # EXEC-time failure — the rest still run.
            members = _zrange_result(
                reply or [], _zrangebyscore_args(op, op_name)[3])
            if len(members) > MAX_ZRANGE_MEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "%s returns at most %d "
                              "members; narrow the range or pass a limit"
                              % (op_name, MAX_ZRANGE_MEMBERS)})
                continue
            value = members
        elif op_name in ("kv_zrangebylex", "kv_zrevrangebylex"):
            # ZRANGEBYLEX / ZREVRANGEBYLEX came back as a flat list
            # inside the transaction; shape it like the standalone
            # tool does.
            # A range wider than the cap is recorded as this op's
            # error, in place, like an EXEC-time failure — the rest
            # still run.
            members = _zrange_result(reply or [], False)
            if len(members) > MAX_ZRANGE_MEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "%s returns at most %d "
                              "members; narrow the range or pass a limit"
                              % (op_name, MAX_ZRANGE_MEMBERS)})
                continue
            value = members
        elif op_name == "kv_xrange":
            # XRANGE came back as [[id, [field, value, ...]], ...]
            # inside the transaction; shape it like the standalone
            # tool does, into id/fields objects. A range wider
            # than the cap is recorded as this op's error, in
            # place, like an EXEC-time failure — the rest still
            # run.
            entries = _xrange_result(reply or [])
            if len(entries) > MAX_XRANGE_ENTRIES:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_xrange returns at most %d entries; "
                              "narrow the range or pass a count"
                              % MAX_XRANGE_ENTRIES})
                continue
            value = entries
        elif op_name == "kv_xrevrange":
            # XREVRANGE came back as [[id, [field, value, ...]],
            # ...] inside the transaction, highest first; shape it
            # like the standalone tool does, into id/fields
            # objects. A range wider than the cap is recorded as
            # this op's error, in place, like an EXEC-time failure
            # — the rest still run.
            entries = _xrange_result(reply or [])
            if len(entries) > MAX_XRANGE_ENTRIES:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_xrevrange returns at most %d entries; "
                              "narrow the range or pass a count"
                              % MAX_XRANGE_ENTRIES})
                continue
            value = entries
        elif op_name == "kv_xread":
            # XREAD came back as [[key, [[id, [field, value,
            # ...]], ...]], ...] inside the transaction; shape it
            # like the standalone tool does, into per-stream
            # key/entries objects. A BLOCK never reaches EXEC:
            # cinder refuses to queue it, so the whole call fails
            # up front instead. A stream wider than the cap is
            # recorded as this op's error, in place, like an
            # EXEC-time failure — the rest still run.
            streams = _xread_result(reply)
            if any(len(s["entries"]) > MAX_XRANGE_ENTRIES
                   for s in streams):
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_xread returns at most %d entries "
                              "per stream; narrow the read or pass a "
                              "count" % MAX_XRANGE_ENTRIES})
                continue
            value = streams
        elif op_name == "kv_xreadgroup":
            # XREADGROUP came back shaped like XREAD inside the
            # transaction; shape it like the standalone tool does,
            # into per-stream key/entries objects. A BLOCK never
            # reaches EXEC: cinder refuses to queue it, so the
            # whole call fails up front instead. A stream wider
            # than the cap is recorded as this op's error, in
            # place, like an EXEC-time failure — the rest still
            # run.
            streams = _xread_result(reply)
            if any(len(s["entries"]) > MAX_XRANGE_ENTRIES
                   for s in streams):
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_xreadgroup returns at most %d entries "
                              "per stream; narrow the read or pass a "
                              "count" % MAX_XRANGE_ENTRIES})
                continue
            value = streams
        elif op_name == "kv_xpending":
            # XPENDING came back as the summary [total, min-id,
            # max-id, [[consumer, count], ...]] or the extended
            # [[id, consumer, idle-ms, deliveries], ...] inside the
            # transaction; shape it like the standalone tool does.
            value = _xpending_result(
                reply, _xpending_args(op)[2] is not None)
        elif op_name == "kv_xinfo_stream":
            # XINFO STREAM came back as the flat 14-element
            # [key, value, ...] array inside the transaction;
            # shape it like the standalone tool does, into the
            # stream-info object.
            value = _xinfo_stream_result(reply)
        elif op_name == "kv_xinfo_groups":
            # XINFO GROUPS came back as one flat 10-element array
            # per group inside the transaction; shape it like the
            # standalone tool does, into group objects.
            value = _xinfo_groups_result(reply)
        elif op_name == "kv_xinfo_consumers":
            # XINFO CONSUMERS came back as one flat 8-element
            # array per consumer inside the transaction; shape it
            # like the standalone tool does, into consumer objects.
            value = _xinfo_consumers_result(reply)
        elif op_name == "kv_xclaim":
            # XCLAIM came back as [[id, [field, value, ...]], ...]
            # — or only the IDs with JUSTID — inside the
            # transaction; shape it like the standalone tool does,
            # into id/fields objects in the order the IDs were
            # given. An EXEC-time NOGROUP or WRONGTYPE is recorded
            # in place, like any other EXEC-time failure.
            value = _xclaim_result(reply, _xclaim_args(op)[9])
        elif op_name == "kv_xautoclaim":
            # XAUTOCLAIM came back as [next-start, claimed,
            # deleted] inside the transaction — claimed as [[id,
            # [field, value, ...]], ...], or only the IDs with
            # JUSTID; shape it like the standalone tool does,
            # into a next_start / claimed / deleted object. An
            # EXEC-time NOGROUP or WRONGTYPE is recorded in place,
            # like any other EXEC-time failure.
            value = _xautoclaim_result(reply, _xautoclaim_args(op)[6])
        elif op_name in ("kv_zpopmin", "kv_zpopmax"):
            # ZPOPMIN/ZPOPMAX came back as a flat list inside the
            # transaction; shape it like the standalone tool does,
            # into member/score objects.
            value = _zpop_result(reply or [])
        elif op_name in ("kv_zmpop", "kv_bzmpop"):
            # ZMPOP/BZMPOP came back as [key, [[member, score], ...]]
            # (or nil) inside the transaction; shape it like the
            # standalone tool does, into a key/members object.
            value = _zmpop_result(reply)
        elif op_name in ("kv_bzpopmin", "kv_bzpopmax"):
            # BZPOPMIN/BZPOPMAX came back as [key, member, score]
            # (or nil) inside the transaction; shape it like the
            # standalone tool does, into a key/member/score object.
            value = _bzpop_result(reply)
        elif op_name in ("kv_blpop", "kv_brpop"):
            # BLPOP/BRPOP came back as [key, element] (or nil)
            # inside the transaction; shape it like the standalone
            # tool does, into a key/element object.
            value = _bpop_result(reply)
        elif op_name in ("kv_lmpop", "kv_blmpop"):
            # LMPOP/BLMPOP came back as [key, [element, ...]] (or nil)
            # inside the transaction; shape it like the
            # standalone tool does, into a key/elements object.
            value = _lmpop_result(reply)
        elif op_name == "kv_zrandmember":
            # ZRANDMEMBER came back as one bulk string (or nil) for
            # a bare call, or a flat list for a count call; shape
            # the count form like the standalone tool does,
            # including the withscores member/score objects.
            _key, count, withscores = _zrandmember_args(op)
            value = _zrandmember_result(reply, count, withscores)
        elif op_name == "kv_hrandfield":
            # HRANDFIELD came back as one bulk string (or nil) for
            # a bare call, or a flat list for a count call; shape
            # the count form like the standalone tool does,
            # including the withvalues field/value objects.
            _key, count, withvalues = _hrandfield_args(op)
            value = _hrandfield_result(reply, count, withvalues)
        elif op_name == "kv_spop":
            # SPOP came back as one bulk string (or nil) for a bare
            # call, or a flat list for a count call; shape the
            # count form like the standalone tool does.
            _key, count = _spop_args(op)
            value = reply if count is None else list(reply or [])
        elif op_name == "kv_zscore":
            # ZSCORE came back as a bulk score string (or nil) inside
            # the transaction; parse it like the standalone tool does.
            value = None if reply is None else float(reply)
        elif op_name == "kv_geodist":
            # GEODIST came back as a bulk distance string (or nil)
            # inside the transaction; parse it like the standalone
            # tool does.
            value = None if reply is None else float(reply)
        elif op_name == "kv_geopos":
            # GEOPOS came back as a list of [longitude, latitude]
            # pairs (or nulls) inside the transaction; shape it
            # like the standalone tool does.
            value = _geopos_result(reply)
        elif op_name in ("kv_geosearch", "kv_geosearchstore",
                         "kv_georadius", "kv_georadiusbymember",
                         "kv_georadius_ro", "kv_georadiusbymember_ro"):
            # A geo search came back as a member list — plain names
            # or nested arrays with the WITH* fields — or as a
            # stored count for a GEORADIUS with STORE / STOREDIST
            # or a GEOSEARCHSTORE, which always stores; shape it
            # like the standalone tool does. A search wider than
            # the cap is recorded as this op's error, in place,
            # like an EXEC-time failure — the rest still run.
            if op_name == "kv_geosearchstore":
                # GEOSEARCHSTORE always stores: cinder answers the
                # stored count as an integer.
                value = reply
            elif op_name == "kv_geosearch":
                options = _geosearch_args(op)[3]
                store = None
                try:
                    value = _geosearch_result(reply, options, op_name)
                except ValueError as exc:
                    results.append(
                        {"op": op_name, "ok": False, "error": str(exc)})
                    continue
            else:
                _k, _c, _r, _u, options, store = _georadius_args(
                    op, op_name,
                    op_name in ("kv_georadiusbymember",
                                "kv_georadiusbymember_ro"),
                    read_only=op_name.endswith("_ro"))
                if store is not None:
                    value = reply
                else:
                    try:
                        value = _geosearch_result(reply, options, op_name)
                    except ValueError as exc:
                        results.append(
                            {"op": op_name, "ok": False,
                             "error": str(exc)})
                        continue
        elif op_name == "kv_zmscore":
            # ZMSCORE came back as a list of bulk score strings (or
            # nils) inside the transaction; shape it like the
            # standalone tool does.
            value = _zmscore_result(reply)
        elif op_name == "kv_zunion":
            # ZUNION came back as a flat list inside the
            # transaction; shape it like the standalone tool does,
            # including the withscores member/score objects. A union
            # wider than the cap is recorded as this op's error, in
            # place, like an EXEC-time failure — the rest still run.
            members = _zrange_result(reply or [],
                                     _zunion_args(op)[1])
            if len(members) > MAX_ZRANGE_MEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_zunion returns at most %d members; "
                              "the union is larger"
                              % MAX_ZRANGE_MEMBERS})
                continue
            value = members
        elif op_name == "kv_zinter":
            # ZINTER came back as a flat list inside the
            # transaction; shape it like the standalone tool does,
            # including the withscores member/score objects. An
            # intersection wider than the cap is recorded as this
            # op's error, in place, like an EXEC-time failure —
            # the rest still run.
            members = _zrange_result(reply or [],
                                     _zinter_args(op)[3])
            if len(members) > MAX_ZRANGE_MEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_zinter returns at most %d members; "
                              "the intersection is larger"
                              % MAX_ZRANGE_MEMBERS})
                continue
            value = members
        elif op_name == "kv_zdiff":
            # ZDIFF came back as a flat list inside the
            # transaction; shape it like the standalone tool does,
            # including the withscores member/score objects. A
            # difference wider than the cap is recorded as this
            # op's error, in place, like an EXEC-time failure —
            # the rest still run.
            members = _zrange_result(reply or [],
                                     _zdiff_args(op)[1])
            if len(members) > MAX_ZRANGE_MEMBERS:
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "kv_zdiff returns at most %d members; "
                              "the difference is larger"
                              % MAX_ZRANGE_MEMBERS})
                continue
            value = members
        elif op_name in ("kv_sdiff", "kv_sinter", "kv_sunion"):
            # SDIFF / SINTER / SUNION came back as a flat list inside the
            # transaction; a result wider than the cap is
            # recorded as this op's error, in place, like an
            # EXEC-time failure — the rest still run.
            members = list(reply or [])
            if len(members) > MAX_SDIFF_MEMBERS:
                noun = {"kv_sdiff": "difference",
                        "kv_sinter": "intersection",
                        "kv_sunion": "union"}[op_name]
                results.append(
                    {"op": op_name, "ok": False,
                     "error": "%s returns at most %d members; "
                              "the %s is larger"
                              % (op_name, MAX_SDIFF_MEMBERS, noun)})
                continue
            value = members
        elif op_name == "kv_zincrby":
            # ZINCRBY came back as a bulk score string inside the
            # transaction; parse it like the standalone tool does.
            value = float(reply)
        elif op_name == "kv_zadd" and op.get("incr", False):
            # ZADD with INCR came back as a bulk score string (or
            # nil when the conditions rejected the update) instead
            # of an added count; parse it like the standalone tool.
            value = None if reply is None else float(reply)
        else:
            value = reply
        results.append({"op": op_name, "ok": True, "result": value})
        ok_count += 1
    return {
        "results": results,
        "ok": ok_count,
        "failed": len(results) - ok_count,
        "atomic": True,
    }


# The default cap on keys kv_keys returns; larger keyspaces are sampled.
DEFAULT_KEY_LIMIT = 100

# The largest limit a caller may ask for; above this, ask for the full
# list explicitly with full=true instead of pretending a sample is one.
MAX_KEY_LIMIT = 10000


def sample_keys(keys, limit, seed=""):
    """A deterministic sample of `keys`: order them by the SHA-256 of
    "seed:key" and take the first `limit`, then sort the sample
    alphabetically so it reads in key order. The same keyspace and seed
    always yield the same sample; a different seed yields a different
    one. Nothing is random here — no RNG, no wall clock — so the sample
    is stable across calls, restarts, and machines."""
    ranked = sorted(
        keys,
        key=lambda k: hashlib.sha256(("%s:%s" % (seed, k)).encode()).hexdigest(),
    )
    return sorted(ranked[:limit])


def _keys_result(keys, args):
    """The kv_keys return shape for a fetched key list: {"keys": [...],
    "total": n, "returned": m, "sampled": bool}. Small keyspaces come
    back whole (sampled false); a keyspace larger than `limit`
    (default 100) comes back as a deterministic seeded sample;
    full=true returns the whole list whatever its size. Bad limit/full/
    seed values fail the call instead of silently ignoring the caller."""
    full = args.get("full", False)
    if not isinstance(full, bool):
        raise ValueError("kv_keys full must be true or false")
    limit = args.get("limit", DEFAULT_KEY_LIMIT)
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("kv_keys limit must be an integer")
    if limit < 1 or limit > MAX_KEY_LIMIT:
        raise ValueError(
            "kv_keys limit must be between 1 and %d" % MAX_KEY_LIMIT
        )
    seed = args.get("seed", "")
    if not isinstance(seed, str):
        raise ValueError("kv_keys seed must be a string")
    total = len(keys)
    if full or total <= limit:
        return {
            "keys": sorted(keys),
            "total": total,
            "returned": total,
            "sampled": False,
        }
    sampled = sample_keys(keys, limit, seed)
    return {
        "keys": sampled,
        "total": total,
        "returned": len(sampled),
        "sampled": True,
    }


def _call_keys(client, args):
    """kv_keys: KEYS, then bound the listing (see _keys_result)."""
    keys = client.command("KEYS", args.get("pattern", "*")) or []
    return _keys_result(keys, args)


def _hscan_args(args, tool="kv_hscan"):
    """The validated (key, pattern, batch_size, cursor) for a
    kv_hscan call. Bad values fail up front instead of sending a
    half-formed HSCAN, in the standalone tool and in a batch.
    kv_zscan and kv_sscan share the same shape, so they pass
    tool="kv_zscan" / "kv_sscan" and get their own name in the
    errors."""
    key = _require(args, "key")
    pattern = args.get("pattern", "*")
    if not isinstance(pattern, str):
        raise ValueError("%s pattern must be a string" % tool)
    batch_size = validate_batch_size(
        args.get("batch_size", DEFAULT_SCAN_BATCH_SIZE)
    )
    cursor = args.get("cursor", "")
    if not isinstance(cursor, str):
        raise ValueError("%s cursor must be a string" % tool)
    if cursor and not cursor.isdigit():
        raise ValueError(
            "%s cursor must be a decimal %s cursor string"
            % (tool, {"kv_hscan": "HSCAN", "kv_zscan": "ZSCAN",
                      "kv_sscan": "SSCAN"}[tool])
        )
    return key, pattern, batch_size, cursor


def _call_keys_scan(client, args):
    """kv_keys_scan: one bounded page of the keyspace from one real
    SCAN call. Returns {"keys": [...], "cursor": str, "done": bool,
    "batch_size": n}. Bad batch_size/cursor values fail the call
    instead of silently ignoring the caller."""
    return scan_batch(
        client,
        args.get("pattern", "*"),
        args.get("cursor", ""),
        args.get("batch_size", DEFAULT_SCAN_BATCH_SIZE),
    )


def _call_hscan(client, args):
    """kv_hscan: one bounded page of a hash from one real HSCAN
    call. Returns {"fields": {...}, "cursor": str, "done": bool,
    "batch_size": n}. Bad key/batch_size/cursor values fail the call
    instead of silently ignoring the caller."""
    key, pattern, batch_size, cursor = _hscan_args(args)
    return hscan_batch(client, key, pattern, cursor, batch_size)


def _zscan_args(args):
    """The validated (key, pattern, batch_size, cursor, withscores)
    for a kv_zscan call. Bad values fail up front instead of
    sending a half-formed ZSCAN, in the standalone tool and in a
    batch."""
    key, pattern, batch_size, cursor = _hscan_args(args, "kv_zscan")
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("kv_zscan withscores must be true or false")
    return key, pattern, batch_size, cursor, withscores


def _call_zscan(client, args):
    """kv_zscan: one bounded page of a sorted set from one real
    ZSCAN call. Returns {"members": [...], "cursor": str, "done":
    bool, "batch_size": n}, with member/score objects when
    withscores is true. Bad key/batch_size/cursor values fail the
    call instead of silently ignoring the caller."""
    key, pattern, batch_size, cursor, withscores = _zscan_args(args)
    return zscan_batch(client, key, pattern, cursor, batch_size,
                       withscores)


def _call_sscan(client, args):
    """kv_sscan: one bounded page of a set from one real SSCAN
    call. Returns {"members": [...], "cursor": str, "done": bool,
    "batch_size": n}. Bad key/batch_size/cursor values fail the
    call instead of silently ignoring the caller."""
    key, pattern, batch_size, cursor = _hscan_args(args, "kv_sscan")
    return sscan_batch(client, key, pattern, cursor, batch_size)


def _op_argv(name, args):
    """One batchable op as a RESP argv list, for queuing inside a
    transaction. Raises ValueError on a missing required argument,
    and on kv_keys_scan, whose cursor walk cannot run inside MULTI.
    kv_keys validates its limit/full/seed here too, so a bad sampling
    argument fails an atomic batch up front instead of after EXEC."""
    if name == "kv_get":
        return ["GET", _require(args, "key")]
    if name == "kv_set":
        cmd = (["SET", _require(args, "key"), _require(args, "value")]
               + _set_options(args))
        if args.get("ex") is not None:
            cmd += ["EX", args["ex"]]
        if args.get("px") is not None:
            cmd += ["PX", args["px"]]
        return cmd
    if name == "kv_del":
        return ["DEL"] + _del_exists_keys_args(args, "kv_del")
    if name == "kv_keys":
        # Validate the sampling arguments now; the list itself is
        # sampled from the EXEC reply by _keys_result.
        _keys_result([], args)
        return ["KEYS", args.get("pattern", "*")]
    if name == "kv_dbsize":
        # DBSIZE takes no arguments; cinder replies with the key
        # count as an integer.
        return ["DBSIZE"]
    if name == "kv_lastsave":
        # LASTSAVE takes no arguments; cinder replies with the
        # Unix time of the last successful SAVE or BGSAVE as an
        # integer, 0 when no save has happened yet.
        return ["LASTSAVE"]
    if name == "kv_info":
        # INFO [section ...] — one native command. Since
        # cinder 0.146.0 the sections filter server-side
        # (several at once, duplicates collapsed, answered
        # in canonical order); older cinder ignores the
        # arguments and answers every section it has, and
        # _info_result extracts the wanted ones either way,
        # so the tool answers the same on both. The shape
        # is validated here so a bad one fails as invalid
        # params and sends nothing.
        sections = _info_sections_arg(args)
        if sections is None:
            return ["INFO"]
        return ["INFO"] + sections
    if name == "kv_bgsave":
        # BGSAVE takes no arguments; cinder starts a background
        # save and replies at once with the simple string
        # "Background saving started".
        return ["BGSAVE"]
    if name in ("kv_flushdb", "kv_flushall"):
        # FLUSHDB / FLUSHALL [ASYNC|SYNC] — cinder has one
        # database, so the twins do the same thing; the mode
        # token is validated here so a bogus one fails as
        # invalid params instead of as a server syntax error,
        # and flushes nothing either way.
        cmd = [name[3:].upper()]
        mode = _flush_mode(args, name)
        if mode is not None:
            cmd.append(mode)
        return cmd
    if name == "kv_randomkey":
        # RANDOMKEY takes no arguments; cinder replies with the
        # name of one live key chosen uniformly at random, or
        # nil when the database is empty.
        return ["RANDOMKEY"]
    if name == "kv_select":
        # SELECT index — cinder has one database, so 0 answers
        # OK and any other integer is cinder's own out-of-range
        # error, sent as given; only the type is validated here,
        # so a string, float, or boolean fails as invalid params
        # instead of being stringified into a server parse error.
        index = _require(args, "index")
        if isinstance(index, bool) or not isinstance(index, int):
            raise ValueError("kv_select index must be an integer")
        return ["SELECT", index]
    if name == "kv_reset":
        # RESET takes no arguments; cinder clears the
        # connection's WATCH set and any open MULTI and replies
        # with the simple string "RESET". Only reachable
        # standalone or in a plain batch — an atomic batch
        # rejects kv_reset up front, since RESET inside MULTI
        # would discard the transaction.
        return ["RESET"]
    if name == "kv_auth":
        # AUTH [username] password — one native command (cinder
        # 0.132.0). The arguments are validated by _auth_args so
        # a non-string fails as invalid params instead of being
        # stringified; cinder judges the credentials itself
        # (WRONGPASS, or the no-password-configured error for
        # the one-argument form on a nopass server).
        username, password = _auth_args(args)
        if username is None:
            return ["AUTH", password]
        return ["AUTH", username, password]
    if name == "kv_hello":
        # HELLO protover [AUTH username password] [SETNAME name]
        # — one native command (cinder 0.132.0). The protover is
        # always sent (2 by default): cinder's grammar only
        # accepts the AUTH / SETNAME options after it. Options
        # are validated by _hello_args; cinder judges the rest
        # (NOPROTO, NOAUTH, WRONGPASS).
        protover, username, password, setname = _hello_args(args)
        cmd = ["HELLO", protover]
        if username is not None:
            cmd += ["AUTH", username, password]
        if setname is not None:
            cmd += ["SETNAME", setname]
        return cmd
    if name in ("kv_client_id", "kv_client_info",
                "kv_client_getname", "kv_client_unpause",
                "kv_client_trackinginfo",
                "kv_client_getredir", "kv_client_help"):
        # CLIENT ID / INFO / GETNAME / TRACKINGINFO /
        # GETREDIR / HELP — one native command each (cinder
        # 0.133.0; TRACKINGINFO / GETREDIR 0.136.0), no
        # arguments; cinder
        # judges the rest (the NOAUTH gate on a --requirepass
        # server covers CLIENT like everything but AUTH /
        # HELLO / QUIT / RESET).
        return ["CLIENT", name[len("kv_client_"):].upper()]
    if name == "kv_client_list":
        # CLIENT LIST [TYPE type] [ID id ...] — one native
        # command (cinder 0.133.0). The filters are validated
        # by _client_list_args so a bad type or id fails as
        # invalid params instead of as a server syntax error.
        client_type, ids = _client_list_args(args)
        cmd = ["CLIENT", "LIST"]
        if client_type is not None:
            cmd += ["TYPE", client_type]
        if ids:
            cmd += ["ID"] + ids
        return cmd
    if name == "kv_client_setname":
        # CLIENT SETNAME name — one native command (cinder
        # 0.133.0); an empty name clears the label, and cinder
        # judges a name with spaces or newlines itself.
        return ["CLIENT", "SETNAME", _client_setname_args(args)]
    if name == "kv_client_setinfo":
        # CLIENT SETINFO attribute value — one native command
        # (cinder 0.133.0); the attribute is validated by
        # _client_setinfo_args, cinder judges the value.
        attribute, value = _client_setinfo_args(args)
        return ["CLIENT", "SETINFO", attribute, value]
    if name == "kv_client_kill":
        # CLIENT KILL [address | ID id] [TYPE type]
        # [USER user] [ADDR addr] [LADDR laddr]
        # [SKIPME yes|no] [MAXAGE seconds] — one native
        # command (cinder 0.134.0). The selector is validated
        # by _client_kill_args so a bad one fails as invalid
        # params and kills nothing; cinder judges the match
        # itself (an unknown id or address kills 0). SKIPME
        # is sent only when given: cinder's filter-form
        # default is yes, sparing the caller.
        (address, client_id, client_type, user, addr, laddr,
         skip_me, max_age) = _client_kill_args(args)
        cmd = ["CLIENT", "KILL"]
        if address is not None:
            cmd.append(address)
            return cmd
        if client_id is not None:
            cmd += ["ID", client_id]
        if client_type is not None:
            cmd += ["TYPE", client_type]
        if user is not None:
            cmd += ["USER", user]
        if addr is not None:
            cmd += ["ADDR", addr]
        if laddr is not None:
            cmd += ["LADDR", laddr]
        if skip_me is not None:
            cmd += ["SKIPME", "yes" if skip_me else "no"]
        if max_age is not None:
            cmd += ["MAXAGE", max_age]
        return cmd
    if name == "kv_client_pause":
        # CLIENT PAUSE timeout-ms [WRITE|ALL] — one native
        # command (cinder 0.135.0). Validated by
        # _client_pause_args so a bad timeout or mode fails
        # as invalid params and pauses nothing; the mode is
        # sent only when given: cinder's default is ALL.
        timeout_ms, mode = _client_pause_args(args)
        cmd = ["CLIENT", "PAUSE", timeout_ms]
        if mode is not None:
            cmd.append(mode)
        return cmd
    if name == "kv_client_tracking":
        # CLIENT TRACKING ON|OFF [REDIRECT id] [BCAST]
        # [PREFIX prefix ...] [OPTIN] [OPTOUT] [NOLOOP] — one
        # native command (cinder 0.136.0). The options are
        # validated by _client_tracking_args so a bad
        # combination fails as invalid params and changes
        # nothing; cinder judges the redirect target itself
        # (a connection that does not exist is its error).
        (enabled, redirect_id, bcast, prefixes, optin,
         optout, noloop) = _client_tracking_args(args)
        cmd = ["CLIENT", "TRACKING", "ON" if enabled else "OFF"]
        if redirect_id is not None:
            cmd += ["REDIRECT", redirect_id]
        if bcast:
            cmd.append("BCAST")
            for prefix in prefixes:
                cmd += ["PREFIX", prefix]
        if optin:
            cmd.append("OPTIN")
        if optout:
            cmd.append("OPTOUT")
        if noloop:
            cmd.append("NOLOOP")
        return cmd
    if name == "kv_client_caching":
        # CLIENT CACHING YES|NO — one native command (cinder
        # 0.136.0); cinder judges the mode (outside OPTIN /
        # OPTOUT tracking it refuses).
        return ["CLIENT", "CACHING",
                "YES" if _client_enabled_args(args, name)
                else "NO"]
    if name in ("kv_client_no_evict", "kv_client_no_touch"):
        # CLIENT NO-EVICT / NO-TOUCH ON|OFF — one native
        # command each (cinder 0.136.0).
        sub = ("NO-EVICT" if name == "kv_client_no_evict"
               else "NO-TOUCH")
        return ["CLIENT", sub,
                "ON" if _client_enabled_args(args, name)
                else "OFF"]
    if name == "kv_client_reply":
        # CLIENT REPLY ON|OFF|SKIP — one native command
        # (cinder 0.137.0). This argv is what an atomic batch
        # queues (a queued REPLY answers OK as an EXEC array
        # element); standalone and plain-batch calls go
        # through _call_client_reply, which pipelines a
        # completion marker behind OFF/SKIP because those
        # answer nothing themselves.
        return ["CLIENT", "REPLY", _client_reply_args(args)]
    if name == "kv_client_unblock":
        # CLIENT UNBLOCK id [TIMEOUT|ERROR] — one native
        # command (cinder 0.137.0). Validated by
        # _client_unblock_args so a bad id or reason fails
        # as invalid params and unblocks nothing; the reason
        # is sent only when given: cinder's default is
        # TIMEOUT. An id naming no blocked client is
        # cinder's own 0, sent as given.
        client_id, reason = _client_unblock_args(args)
        cmd = ["CLIENT", "UNBLOCK", client_id]
        if reason is not None:
            cmd.append(reason)
        return cmd
    if name == "kv_memory_usage":
        # MEMORY USAGE key [SAMPLES count] — one native
        # command (cinder 0.138.0). Validated by
        # _memory_usage_args so a bad key or count fails as
        # invalid params and sends nothing; SAMPLES is sent
        # only when given (cinder's walk is exact, so the
        # count changes nothing either way).
        key, samples = _memory_usage_args(args)
        cmd = ["MEMORY", "USAGE", key]
        if samples is not None:
            cmd += ["SAMPLES", samples]
        return cmd
    if name == "kv_memory_help":
        # MEMORY HELP — one native command (cinder 0.138.0),
        # no arguments; the NOAUTH gate on a --requirepass
        # server covers MEMORY like everything but AUTH /
        # HELLO / QUIT / RESET.
        return ["MEMORY", "HELP"]
    if name == "kv_config_get":
        # CONFIG GET pattern ... — one native command
        # (cinder 0.139.0). Validated by _config_get_args so
        # a malformed patterns list fails as invalid params
        # and sends nothing; the patterns themselves (glob,
        # case-insensitive, each parameter once) are
        # cinder's to match.
        return ["CONFIG", "GET"] + _config_get_args(args)
    if name == "kv_config_set":
        # CONFIG SET parameter value ... — one native
        # command (cinder 0.139.0). _config_set_args checks
        # only the shape; parameter names and values are
        # cinder's to judge (runtime-settable vs fixed at
        # startup vs unknown), and it validates every pair
        # before applying any, so a bad pair changes
        # nothing.
        cmd = ["CONFIG", "SET"]
        for param, value in _config_set_args(args):
            cmd += [param, value]
        return cmd
    if name == "kv_config_resetstat":
        # CONFIG RESETSTAT — one native command (cinder
        # 0.143.0), no arguments; zeroes the statistics
        # cinder keeps (commands processed, latency
        # histograms, thread-pool and AOF counters, since
        # 0.144.0 the keyspace hit/miss and
        # expired/evicted counters, and since 0.145.0 the
        # connection/network counters), not
        # the slow log or latency samples.
        return ["CONFIG", "RESETSTAT"]
    if name == "kv_config_help":
        # CONFIG HELP — one native command (cinder 0.139.0),
        # no arguments; REWRITE stays unexposed: cinder
        # answers it with the honest not-supported error.
        return ["CONFIG", "HELP"]
    if name == "kv_slowlog_get":
        # SLOWLOG GET [count] — one native command
        # (cinder 0.140.0). Validated by _slowlog_get_args
        # so a bad count fails as invalid params and sends
        # nothing; the count is sent only when given
        # (cinder's default is the newest 10, a negative
        # count every entry).
        count = _slowlog_get_args(args)
        cmd = ["SLOWLOG", "GET"]
        if count is not None:
            cmd.append(count)
        return cmd
    if name == "kv_slowlog_len":
        # SLOWLOG LEN — one native command (cinder
        # 0.140.0), no arguments.
        return ["SLOWLOG", "LEN"]
    if name == "kv_slowlog_reset":
        # SLOWLOG RESET — one native command (cinder
        # 0.140.0), no arguments; drops the entries, not
        # the id counter.
        return ["SLOWLOG", "RESET"]
    if name == "kv_slowlog_help":
        # SLOWLOG HELP — one native command (cinder
        # 0.140.0), no arguments; the family is complete.
        return ["SLOWLOG", "HELP"]
    if name == "kv_latency_latest":
        # LATENCY LATEST — one native command (cinder
        # 0.141.0), no arguments.
        return ["LATENCY", "LATEST"]
    if name == "kv_latency_history":
        # LATENCY HISTORY event — one native command
        # (cinder 0.141.0). Validated by
        # _latency_event_args so a bad event fails as
        # invalid params and sends nothing; whether the
        # event exists is cinder's to answer (an unknown
        # event is an empty array).
        return ["LATENCY", "HISTORY",
                _latency_event_args(args, name)]
    if name == "kv_latency_graph":
        # LATENCY GRAPH event — one native command (cinder
        # 0.141.0), validated like HISTORY; no samples is
        # cinder's error, not an empty graph.
        return ["LATENCY", "GRAPH",
                _latency_event_args(args, name)]
    if name == "kv_latency_doctor":
        # LATENCY DOCTOR — one native command (cinder
        # 0.141.0), no arguments.
        return ["LATENCY", "DOCTOR"]
    if name == "kv_latency_reset":
        # LATENCY RESET [event ...] — one native command
        # (cinder 0.141.0). Validated by
        # _latency_reset_args; no events resets every
        # event, unknown names count for nothing and a
        # repeated name counts each time, as cinder
        # answers.
        return ["LATENCY", "RESET"] + \
            _latency_reset_args(args)
    if name == "kv_latency_histogram":
        # LATENCY HISTOGRAM [command ...] — one native
        # command (cinder 0.142.0). Validated by
        # _latency_histogram_args; no commands asks for
        # every command with recorded calls, unknown
        # names are left out of cinder's answer.
        return ["LATENCY", "HISTOGRAM"] + \
            _latency_histogram_args(args)
    if name == "kv_latency_help":
        # LATENCY HELP — one native command (cinder
        # 0.141.0), no arguments; the family is
        # complete since HISTOGRAM landed in 0.142.0.
        return ["LATENCY", "HELP"]
    if name in ("kv_sort", "kv_sort_ro"):
        # SORT key [BY pattern] [LIMIT offset count]
        # [GET pattern ...] [ASC|DESC] [ALPHA]
        # [STORE destination] — one native command; SORT_RO is
        # the read-only variant (cinder 0.129.0), the same sort
        # with STORE refused, so _sort_args rejects a store
        # argument for it. The options are validated by
        # _sort_args so a bad one fails as invalid params
        # instead of as a server syntax error.
        key, desc, alpha, offset, count, by, get, store = \
            _sort_args(args, name)
        cmd = ["SORT_RO" if name == "kv_sort_ro" else "SORT", key]
        if by is not None:
            cmd += ["BY", by]
        if offset is not None or count is not None:
            cmd += ["LIMIT", 0 if offset is None else offset,
                    -1 if count is None else count]
        for pattern in get:
            cmd += ["GET", pattern]
        cmd.append("DESC" if desc else "ASC")
        if alpha:
            cmd.append("ALPHA")
        if store is not None:
            cmd += ["STORE", store]
        return cmd
    if name == "kv_dump":
        # DUMP key — one native command (cinder 0.130.0); the
        # key is validated here so a non-string fails as
        # invalid params instead of being stringified.
        return ["DUMP", _dump_args(args)]
    if name == "kv_restore":
        # RESTORE key ttl payload [REPLACE] [ABSTTL]
        # [IDLETIME seconds] — one native command (cinder
        # 0.130.0). The options are validated by _restore_args
        # so a bad one (a negative ttl, a non-boolean replace,
        # a freq cinder refuses) fails as invalid params
        # instead of as a server error; the payload itself is
        # cinder's to judge, so a bad one comes back as its
        # checksum / Bad data format error.
        key, payload, ttl_ms, replace, absttl, idle = \
            _restore_args(args)
        cmd = ["RESTORE", key, ttl_ms, payload]
        if replace:
            cmd.append("REPLACE")
        if absttl:
            cmd.append("ABSTTL")
        if idle is not None:
            cmd += ["IDLETIME", idle]
        return cmd
    if name == "kv_migrate":
        # MIGRATE host port key|"" db timeout [COPY] [REPLACE]
        # [AUTH password | AUTH2 user password] [KEYS key ...]
        # — one native command (cinder 0.131.0). The options are
        # validated by _migrate_args so a bad one (a port out of
        # range, both key and keys, a timeout past the socket
        # cap) fails as invalid params instead of as a server
        # error; the destination's own answers (BUSYKEY, an
        # out-of-range db, IOERR) come back as cinder wraps
        # them. The keys form sends an empty key argument plus
        # KEYS, exactly as Redis spells it.
        (host, port, keys, use_keys_form, destination_db,
         timeout_ms, copy, replace, auth, auth_user,
         auth_password) = _migrate_args(args)
        cmd = ["MIGRATE", host, port,
               "" if use_keys_form else keys[0],
               destination_db, timeout_ms]
        if copy:
            cmd.append("COPY")
        if replace:
            cmd.append("REPLACE")
        if auth is not None:
            cmd += ["AUTH", auth]
        elif auth_user is not None:
            cmd += ["AUTH2", auth_user, auth_password]
        if use_keys_form:
            cmd += ["KEYS"] + list(keys)
        return cmd
    if name == "kv_type":
        # TYPE key — one native command (cinder 0.98.0); the
        # key is validated here so a non-string fails as
        # invalid params instead of being stringified.
        return ["TYPE", _type_args(args)]
    if name == "kv_incr":
        by = args.get("by", 1)
        if by == 1:
            return ["INCR", _require(args, "key")]
        return ["INCRBY", _require(args, "key"), by]
    if name == "kv_ttl":
        return ["TTL", _require(args, "key")]
    if name == "kv_pttl":
        return ["PTTL", _require(args, "key")]
    if name == "kv_exists":
        return ["EXISTS"] + _del_exists_keys_args(args, "kv_exists")
    if name == "kv_expire":
        # EXPIRE key seconds [NX|XX|GT|LT] — the seconds are
        # sent as given, so a negative one is rejected by cinder
        # itself, as before; only the condition is validated
        # here.
        cmd = ["EXPIRE", _require(args, "key"),
               _require(args, "seconds")]
        condition = _expire_condition(args, name)
        if condition is not None:
            cmd.append(condition)
        return cmd
    if name == "kv_pexpire":
        milliseconds = _require(args, "milliseconds")
        if isinstance(milliseconds, bool) or not isinstance(milliseconds, int):
            raise ValueError("kv_pexpire milliseconds must be an integer")
        if milliseconds < 0:
            raise ValueError(
                "kv_pexpire milliseconds must be 0 or more, got %d"
                % milliseconds
            )
        cmd = ["PEXPIRE", _require(args, "key"), milliseconds]
        condition = _expire_condition(args, name)
        if condition is not None:
            cmd.append(condition)
        return cmd
    if name in ("kv_expireat", "kv_pexpireat"):
        # EXPIREAT key seconds [NX|XX|GT|LT] — PEXPIREAT the
        # same in milliseconds. The time is absolute and may be
        # in the past (that deletes the key at once), but must
        # fit in a signed 64-bit integer.
        is_ms = name == "kv_pexpireat"
        time_field = "milliseconds" if is_ms else "seconds"
        key, time_value = _expireat_time_args(
            args, name, time_field, is_ms)
        cmd = [name[3:].upper(), key, time_value]
        condition = _expire_condition(args, name)
        if condition is not None:
            cmd.append(condition)
        return cmd
    if name == "kv_persist":
        # PERSIST key — 1 when a timeout was removed, 0 when
        # the key is missing or has no expiry, whatever type
        # it holds; there is no WRONGTYPE here.
        return ["PERSIST", _require(args, "key")]
    if name == "kv_mget":
        return ["MGET"] + _mget_keys_args(args)
    if name == "kv_mset":
        return ["MSET"] + _mset_values_args(args)
    if name == "kv_getdel":
        return ["GETDEL", _require(args, "key")]
    if name == "kv_setnx":
        return ["SETNX", _require(args, "key"), _require(args, "value")]
    if name == "kv_setex":
        key, seconds, value = _setex_args(args)
        return ["SETEX", key, seconds, value]
    if name == "kv_getset":
        return ["GETSET", _require(args, "key"), _require(args, "value")]
    if name == "kv_append":
        return ["APPEND", _require(args, "key"), _require(args, "value")]
    if name == "kv_strlen":
        return ["STRLEN", _require(args, "key")]
    if name == "kv_decr":
        # Like kv_incr: DECR for the default step of 1, DECRBY
        # otherwise, so a plain kv_decr sends the plain command.
        by = args.get("by", 1)
        if by == 1:
            return ["DECR", _require(args, "key")]
        return ["DECRBY", _require(args, "key"), by]
    if name == "kv_decrby":
        key, by = _decrby_args(args)
        return ["DECRBY", key, by]
    if name == "kv_getex":
        key, ex, px, persist = _getex_args(args)
        if ex is not None:
            return ["GETEX", key, "EX", ex]
        if px is not None:
            return ["GETEX", key, "PX", px]
        if persist:
            return ["GETEX", key, "PERSIST"]
        return ["GETEX", key]
    if name == "kv_getrange":
        key, start, stop = _getrange_args(args)
        return ["GETRANGE", key, start, stop]
    if name == "kv_setrange":
        key, offset, value = _setrange_args(args)
        return ["SETRANGE", key, offset, value]
    if name == "kv_setbit":
        key, offset, bit = _setbit_args(args)
        return ["SETBIT", key, offset, bit]
    if name == "kv_getbit":
        key, offset = _bit_offset_args(args, "kv_getbit")
        return ["GETBIT", key, offset]
    if name == "kv_bitcount":
        key, start, end = _bitcount_args(args)
        if start is None:
            return ["BITCOUNT", key]
        return ["BITCOUNT", key, start, end]
    if name == "kv_bitop":
        operation, destination, sources = _bitop_args(args)
        return ["BITOP", operation, destination] + list(sources)
    if name == "kv_bitfield":
        return _bitfield_argv(args)
    if name == "kv_hset":
        return ["HSET", _require(args, "key")] + _hset_field_args(args)
    if name == "kv_hmset":
        return ["HMSET", _require(args, "key")] + _hset_field_args(
            args, "kv_hmset")
    if name == "kv_hget":
        return ["HGET", _require(args, "key"), _require(args, "field")]
    if name == "kv_hgetall":
        return ["HGETALL", _require(args, "key")]
    if name == "kv_hdel":
        return ["HDEL", _require(args, "key")] + _hash_fields_args(args, name)
    if name == "kv_hexists":
        return ["HEXISTS", _require(args, "key"), _require(args, "field")]
    if name == "kv_hlen":
        return ["HLEN", _require(args, "key")]
    if name == "kv_hstrlen":
        return ["HSTRLEN", _require(args, "key"), _require(args, "field")]
    if name == "kv_hrandfield":
        key, count, withvalues = _hrandfield_args(args)
        cmd = ["HRANDFIELD", key]
        if count is not None:
            cmd.append(count)
            if withvalues:
                cmd.append("WITHVALUES")
        return cmd
    if name == "kv_hmget":
        return ["HMGET", _require(args, "key")] + _hash_fields_args(args, name)
    if name == "kv_hsetnx":
        return ["HSETNX", _require(args, "key"), _require(args, "field"),
                _require(args, "value")]
    if name == "kv_hincrby":
        key, field, increment = _hincrby_args(args)
        return ["HINCRBY", key, field, increment]
    if name == "kv_hscan":
        key, pattern, batch_size, cursor = _hscan_args(args)
        return ["HSCAN", key, cursor or "0", "MATCH", pattern,
                "COUNT", batch_size]
    if name == "kv_hkeys":
        return ["HKEYS", _require(args, "key")]
    if name == "kv_hvals":
        return ["HVALS", _require(args, "key")]
    if name == "kv_hincrbyfloat":
        key, field, increment = _hincrbyfloat_args(args)
        return ["HINCRBYFLOAT", key, field, increment]
    if name in ("kv_hexpire", "kv_hpexpire", "kv_hexpireat",
                "kv_hpexpireat"):
        # HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field
        # ... — HPEXPIRE the same in milliseconds, HEXPIREAT /
        # HPEXPIREAT with an absolute Unix time instead.
        command, time_field = {
            "kv_hexpire": ("HEXPIRE", "seconds"),
            "kv_hpexpire": ("HPEXPIRE", "milliseconds"),
            "kv_hexpireat": ("HEXPIREAT", "seconds"),
            "kv_hpexpireat": ("HPEXPIREAT", "milliseconds"),
        }[name]
        key, time_value, condition, fields = _hexpire_time_args(
            args, name, time_field,
            absolute=name.endswith("at"),
            is_ms=name in ("kv_hpexpire", "kv_hpexpireat"),
        )
        cmd = [command, key, time_value]
        if condition is not None:
            cmd.append(condition)
        return cmd + ["FIELDS", len(fields)] + fields
    if name in ("kv_httl", "kv_hpttl", "kv_hpersist"):
        # HTTL / HPTTL / HPERSIST key FIELDS numfields field ...
        command = {"kv_httl": "HTTL", "kv_hpttl": "HPTTL",
                   "kv_hpersist": "HPERSIST"}[name]
        fields = _hexpire_fields_args(args, name)
        return [command, _require(args, "key"),
                "FIELDS", len(fields)] + fields
    if name == "kv_xadd":
        # XADD key [MAXLEN [~] threshold [KEEPREF | DELREF |
        # ACKED]] id field value ... — the MAXLEN option comes
        # before the ID, as in cinder, and the ref mode after the
        # threshold, as in kv_xtrim.
        key, id_value, field_argv, maxlen, approximate, ref = (
            _xadd_args(args))
        cmd = ["XADD", key]
        if maxlen is not None:
            if approximate:
                cmd += ["MAXLEN", "~", maxlen]
            else:
                cmd += ["MAXLEN", maxlen]
            if ref is not None:
                cmd.append(ref.upper())
        return cmd + [id_value] + field_argv
    if name == "kv_xrange":
        # XRANGE key start end [COUNT count] — COUNT is always
        # sent, so the reply stays bounded even when the caller
        # did not ask for a count: one past the cap, and the
        # extra entry proves the range is too wide.
        key, start, end, count = _xrange_args(args)
        return ["XRANGE", key, start, end, "COUNT",
                count if count is not None else MAX_XRANGE_ENTRIES + 1]
    if name == "kv_xrevrange":
        # XREVRANGE key end start [COUNT count] — the bounds are
        # given end-first, as in Redis, and COUNT is always sent,
        # so the reply stays bounded even when the caller did not
        # ask for a count: one past the cap, and the extra entry
        # proves the range is too wide.
        key, end, start, count = _xrevrange_args(args)
        return ["XREVRANGE", key, end, start, "COUNT",
                count if count is not None else MAX_XRANGE_ENTRIES + 1]
    if name == "kv_xlen":
        return ["XLEN", _require(args, "key")]
    if name == "kv_xread":
        # XREAD [COUNT count] [BLOCK milliseconds] STREAMS key ...
        # id ... — COUNT is always sent, so the reply stays bounded
        # even when the caller did not ask for a count: one past
        # the cap, and the extra entry proves the stream is too
        # wide. BLOCK is sent as given: cinder refuses it inside
        # MULTI at queue time, so an atomic batch carrying one
        # fails the whole call before anything runs.
        keys, ids, count, block = _xread_args(args)
        cmd = ["XREAD", "COUNT",
               count if count is not None else MAX_XRANGE_ENTRIES + 1]
        if block is not None:
            cmd += ["BLOCK", block]
        return cmd + ["STREAMS"] + keys + ids
    if name == "kv_xreadgroup":
        # XREADGROUP GROUP group consumer [COUNT count] [BLOCK ms]
        # STREAMS key ... id ... — COUNT is always sent, so the
        # reply stays bounded even when the caller did not ask for
        # a count: one past the cap, and the extra entry proves the
        # stream is too wide. BLOCK is sent as given: cinder
        # refuses it inside MULTI at queue time, so an atomic
        # batch carrying one fails the whole call before anything
        # runs.
        group, consumer, keys, ids, count, block = _xreadgroup_args(args)
        cmd = ["XREADGROUP", "GROUP", group, consumer, "COUNT",
               count if count is not None else MAX_XRANGE_ENTRIES + 1]
        if block is not None:
            cmd += ["BLOCK", block]
        return cmd + ["STREAMS"] + keys + ids
    if name == "kv_xpending":
        # XPENDING key group, or XPENDING key group start end count
        # [consumer] for the extended form.
        key, group, start, end, count, consumer = _xpending_args(args)
        if start is None:
            return ["XPENDING", key, group]
        cmd = ["XPENDING", key, group, start, end, count]
        if consumer is not None:
            cmd.append(consumer)
        return cmd
    if name == "kv_xgroup_create":
        # XGROUP CREATE key group id [MKSTREAM] — the id is "$" by
        # default (only entries added after the group is created),
        # "0" from the beginning, or an explicit ID; MKSTREAM
        # creates the stream empty when it does not exist.
        key, group, id_value, mkstream = _xgroup_create_args(args)
        cmd = ["XGROUP", "CREATE", key, group, id_value]
        if mkstream:
            cmd.append("MKSTREAM")
        return cmd
    if name == "kv_xack":
        # XACK key group id [id ...] — the count of entries
        # dropped from the group's pending list.
        key, group, ids = _xack_args(args)
        return ["XACK", key, group] + ids
    if name == "kv_xclaim":
        # XCLAIM key group consumer min-idle-time id [id ...]
        # [IDLE ms] [TIME ms] [RETRYCOUNT n] [FORCE] [JUSTID] —
        # the options are sent in that order, as in cinder's
        # parser, and IDLE and TIME never combine.
        (key, group, consumer, min_idle_ms, ids, idle_ms, time_ms,
         retrycount, force, justid) = _xclaim_args(args)
        cmd = ["XCLAIM", key, group, consumer, min_idle_ms] + ids
        if idle_ms is not None:
            cmd += ["IDLE", idle_ms]
        if time_ms is not None:
            cmd += ["TIME", time_ms]
        if retrycount is not None:
            cmd += ["RETRYCOUNT", retrycount]
        if force:
            cmd.append("FORCE")
        if justid:
            cmd.append("JUSTID")
        return cmd
    if name == "kv_xdel":
        # XDEL key id [id ...] — the count of entries deleted.
        key, ids = _xdel_args(args)
        return ["XDEL", key] + ids
    if name == "kv_xautoclaim":
        # XAUTOCLAIM key group consumer min-idle-time start [COUNT
        # count] [JUSTID] — COUNT is left out when the caller did
        # not give one, so cinder's default of 100 applies; JUSTID
        # answers only the claimed IDs and leaves their delivery
        # counts alone.
        (key, group, consumer, min_idle_ms, start, count,
         justid) = _xautoclaim_args(args)
        cmd = ["XAUTOCLAIM", key, group, consumer, min_idle_ms, start]
        if count is not None:
            cmd += ["COUNT", count]
        if justid:
            cmd.append("JUSTID")
        return cmd
    if name == "kv_xgroup_setid":
        # XGROUP SETID key group id [ENTRIESREAD n] — the id is
        # "$" by default (the top ID at call time), "0" from the
        # beginning, or an explicit ID; ENTRIESREAD sets the
        # group's entries-read counter, cinder 0.78.0, and is
        # left out when the caller did not give one.
        key, group, id_value, entries_read = _xgroup_setid_args(args)
        cmd = ["XGROUP", "SETID", key, group, id_value]
        if entries_read is not None:
            cmd += ["ENTRIESREAD", entries_read]
        return cmd
    if name == "kv_xgroup_destroy":
        # XGROUP DESTROY key group — drops the whole group:
        # cursor, consumers and pending list. The stream and its
        # entries survive.
        key, group = _xgroup_destroy_args(args)
        return ["XGROUP", "DESTROY", key, group]
    if name == "kv_xgroup_delconsumer":
        # XGROUP DELCONSUMER key group consumer — drops one
        # consumer and, with it, the pending entries it held.
        # The group, its cursor, the other consumers and their
        # pending entries survive, and the stream is untouched.
        key, group, consumer = _xgroup_delconsumer_args(args)
        return ["XGROUP", "DELCONSUMER", key, group, consumer]
    if name == "kv_xgroup_createconsumer":
        # XGROUP CREATECONSUMER key group consumer — creates
        # a consumer on a group before it ever reads, so it
        # shows in the group's consumer list with no pending
        # entries until a ">" read delivers some to it. The
        # group's cursor, the other consumers and their pending
        # entries are untouched, and the stream is untouched.
        key, group, consumer = _xgroup_createconsumer_args(args)
        return ["XGROUP", "CREATECONSUMER", key, group, consumer]
    if name == "kv_xinfo_stream":
        # XINFO STREAM key — the stream at a glance: its length,
        # top ID, highest ID trimmed away, how many entries were
        # ever added, how many groups it has, and its first and
        # last entries (nil when it is empty).
        return ["XINFO", "STREAM", _xinfo_stream_args(args)]
    if name == "kv_xinfo_groups":
        # XINFO GROUPS key — one entry per consumer group, in
        # creation order.
        return ["XINFO", "GROUPS", _xinfo_groups_args(args)]
    if name == "kv_xinfo_consumers":
        # XINFO CONSUMERS key group — one entry per consumer, in
        # the order the consumers first read (or were created).
        key, group = _xinfo_consumers_args(args)
        return ["XINFO", "CONSUMERS", key, group]
    if name == "kv_xtrim":
        # XTRIM key MAXLEN [~] maxlen [KEEPREF | DELREF | ACKED]
        # or XTRIM key MINID [~] minid [KEEPREF | DELREF | ACKED]
        # — the "~" is accepted by cinder and trims exactly the
        # same way, as in XADD.
        key, maxlen, minid, approximate, ref = _xtrim_args(args)
        if minid is not None:
            cmd = ["XTRIM", key, "MINID"]
            threshold = minid
        else:
            cmd = ["XTRIM", key, "MAXLEN"]
            threshold = maxlen
        if approximate:
            cmd.append("~")
        cmd.append(threshold)
        if ref is not None:
            cmd.append(ref.upper())
        return cmd
    if name == "kv_zadd":
        return (["ZADD", _require(args, "key")] + _zadd_options(args)
                + _zadd_member_args(args))
    if name == "kv_zcard":
        return ["ZCARD", _require(args, "key")]
    if name == "kv_zscore":
        return ["ZSCORE", _require(args, "key"), _require(args, "member")]
    if name == "kv_zmscore":
        return ["ZMSCORE", _require(args, "key")] + _zmscore_members_args(args)
    if name == "kv_zrank":
        return ["ZRANK", _require(args, "key"), _require(args, "member")]
    if name == "kv_zrevrank":
        return ["ZREVRANK", _require(args, "key"), _require(args, "member")]
    if name == "kv_zrem":
        return ["ZREM", _require(args, "key")] + _zrem_member_args(args)
    if name == "kv_zremrangebyscore":
        key, min_b, max_b = _zremrangebyscore_args(args)
        return ["ZREMRANGEBYSCORE", key, min_b, max_b]
    if name == "kv_zremrangebyrank":
        key, start, stop = _zremrangebyrank_args(args)
        return ["ZREMRANGEBYRANK", key, start, stop]
    if name == "kv_zremrangebylex":
        key, min_b, max_b = _zremrangebylex_args(args)
        return ["ZREMRANGEBYLEX", key, min_b, max_b]
    if name == "kv_zincrby":
        key, increment, member = _zincrby_args(args)
        return ["ZINCRBY", key, increment, member]
    if name == "kv_zpopmin":
        key, count = _zpop_args(args, name)
        return ["ZPOPMIN", key] if count == 1 else ["ZPOPMIN", key, count]
    if name == "kv_zpopmax":
        key, count = _zpop_args(args, name)
        return ["ZPOPMAX", key] if count == 1 else ["ZPOPMAX", key, count]
    if name == "kv_zmpop":
        keys, where, count = _zmpop_args(args)
        cmd = ["ZMPOP", len(keys)] + list(keys) + [where]
        if count != 1:
            cmd += ["COUNT", count]
        return cmd
    if name == "kv_bzmpop":
        timeout, keys, where, count = _bzmpop_args(args)
        cmd = ["BZMPOP", timeout, len(keys)] + list(keys) + [where]
        if count != 1:
            cmd += ["COUNT", count]
        return cmd
    if name in ("kv_bzpopmin", "kv_bzpopmax"):
        timeout, keys = _bpop_args(args, name)
        return [name[3:].upper()] + list(keys) + [timeout]
    if name == "kv_zrandmember":
        key, count, withscores = _zrandmember_args(args)
        cmd = ["ZRANDMEMBER", key]
        if count is not None:
            cmd.append(count)
            if withscores:
                cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zscan":
        key, pattern, batch_size, cursor, withscores = _zscan_args(args)
        cmd = ["ZSCAN", key, cursor or "0", "MATCH", pattern,
               "COUNT", batch_size]
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zunion":
        keys, withscores = _zunion_args(args)
        cmd = ["ZUNION", len(keys)] + list(keys)
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zinter":
        keys, weights, aggregate, withscores = _zinter_args(args)
        cmd = ["ZINTER", len(keys)] + list(keys)
        if weights is not None:
            cmd.append("WEIGHTS")
            cmd += [repr(weight) for weight in weights]
        if aggregate is not None:
            cmd += ["AGGREGATE", aggregate.upper()]
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zintercard":
        keys, limit = _zintercard_args(args)
        cmd = ["ZINTERCARD", len(keys)] + list(keys)
        if limit is not None:
            cmd += ["LIMIT", limit]
        return cmd
    if name == "kv_zdiff":
        keys, withscores = _zdiff_args(args)
        cmd = ["ZDIFF", len(keys)] + list(keys)
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zunionstore":
        destination, keys, weights, aggregate = _zstore_args(
            args, name, True)
        cmd = ["ZUNIONSTORE", destination, len(keys)] + list(keys)
        if weights is not None:
            cmd.append("WEIGHTS")
            cmd += [repr(weight) for weight in weights]
        if aggregate is not None:
            cmd += ["AGGREGATE", aggregate.upper()]
        return cmd
    if name == "kv_zinterstore":
        destination, keys, weights, aggregate = _zstore_args(
            args, name, True)
        cmd = ["ZINTERSTORE", destination, len(keys)] + list(keys)
        if weights is not None:
            cmd.append("WEIGHTS")
            cmd += [repr(weight) for weight in weights]
        if aggregate is not None:
            cmd += ["AGGREGATE", aggregate.upper()]
        return cmd
    if name == "kv_zdiffstore":
        destination, keys, _weights, _aggregate = _zstore_args(
            args, name, False)
        return ["ZDIFFSTORE", destination, len(keys)] + list(keys)
    if name == "kv_pfadd":
        key, elements = _pfadd_args(args)
        return ["PFADD", key] + list(elements)
    if name == "kv_pfcount":
        return ["PFCOUNT"] + _pfcount_keys_args(args)
    if name == "kv_pfmerge":
        destination, sources = _pfmerge_args(args)
        return ["PFMERGE", destination] + list(sources)
    if name == "kv_geoadd":
        key, triples = _geoadd_args(args)
        argv = ["GEOADD", key] + _geoadd_options(args)
        for member, longitude, latitude in triples:
            argv += [repr(longitude), repr(latitude), member]
        return argv
    if name == "kv_geodist":
        key, member1, member2, unit = _geodist_args(args)
        if unit == "m":
            return ["GEODIST", key, member1, member2]
        return ["GEODIST", key, member1, member2, unit]
    if name == "kv_geopos":
        return ["GEOPOS", _require(args, "key")] + _geo_members_args(args, name)
    if name == "kv_geohash":
        return ["GEOHASH", _require(args, "key")] + _geo_members_args(args, name)
    if name == "kv_geosearch":
        key, centre, shape, options = _geosearch_args(args)
        sort_desc, count, count_any, withdist, withhash, withcoord = options
        cmd = ["GEOSEARCH", key]
        if centre[0] == "member":
            cmd += ["FROMMEMBER", centre[1]]
        else:
            cmd += ["FROMLONLAT", repr(centre[1]), repr(centre[2])]
        if shape[0] == "radius":
            cmd += ["BYRADIUS", repr(shape[1]), shape[2]]
        else:
            cmd += ["BYBOX", repr(shape[1]), repr(shape[2]), shape[3]]
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       withdist, withhash, withcoord)
        return cmd
    if name == "kv_geosearchstore":
        destination, key, centre, shape, options, storedist = \
            _geosearchstore_args(args)
        sort_desc, count, count_any, _wd, _wh, _wc = options
        cmd = ["GEOSEARCHSTORE", destination, key]
        if centre[0] == "member":
            cmd += ["FROMMEMBER", centre[1]]
        else:
            cmd += ["FROMLONLAT", repr(centre[1]), repr(centre[2])]
        if shape[0] == "radius":
            cmd += ["BYRADIUS", repr(shape[1]), shape[2]]
        else:
            cmd += ["BYBOX", repr(shape[1]), repr(shape[2]), shape[3]]
        # The WITH* options are rejected by _geosearchstore_args,
        # so they are always false here; GEOSEARCHSTORE stores
        # its hits instead of returning them.
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       False, False, False)
        if storedist:
            cmd.append("STOREDIST")
        return cmd
    if name == "kv_georadius":
        key, centre, radius, unit, options, store = _georadius_args(
            args, name, False)
        sort_desc, count, count_any, withdist, withhash, withcoord = options
        _kind, lon, lat = centre
        cmd = ["GEORADIUS", key, repr(lon), repr(lat), repr(radius), unit]
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       withdist, withhash, withcoord)
        if store is not None:
            cmd += [store[0].upper(), store[1]]
        return cmd
    if name == "kv_georadiusbymember":
        key, centre, radius, unit, options, store = _georadius_args(
            args, name, True)
        sort_desc, count, count_any, withdist, withhash, withcoord = options
        cmd = ["GEORADIUSBYMEMBER", key, centre[1], repr(radius), unit]
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       withdist, withhash, withcoord)
        if store is not None:
            cmd += [store[0].upper(), store[1]]
        return cmd
    if name == "kv_georadius_ro":
        # The read-only variant: same search, no STORE / STOREDIST
        # — _georadius_args rejects them before anything is sent.
        key, centre, radius, unit, options, _store = _georadius_args(
            args, name, False, read_only=True)
        sort_desc, count, count_any, withdist, withhash, withcoord = options
        _kind, lon, lat = centre
        cmd = ["GEORADIUS_RO", key, repr(lon), repr(lat), repr(radius), unit]
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       withdist, withhash, withcoord)
        return cmd
    if name == "kv_georadiusbymember_ro":
        key, centre, radius, unit, options, _store = _georadius_args(
            args, name, True, read_only=True)
        sort_desc, count, count_any, withdist, withhash, withcoord = options
        cmd = ["GEORADIUSBYMEMBER_RO", key, centre[1], repr(radius), unit]
        cmd += _geo_search_option_argv(sort_desc, count, count_any,
                                       withdist, withhash, withcoord)
        return cmd
    if name == "kv_sscan":
        key, pattern, batch_size, cursor = _hscan_args(args, "kv_sscan")
        return ["SSCAN", key, cursor or "0", "MATCH", pattern,
                "COUNT", batch_size]
    if name == "kv_lpush":
        return ["LPUSH", _require(args, "key")] + _list_elements_args(args, name)
    if name == "kv_rpush":
        return ["RPUSH", _require(args, "key")] + _list_elements_args(args, name)
    if name == "kv_lrange":
        key, start, stop = _lrange_args(args)
        # A range both ends of which are non-negative has a known
        # width; check the bound here. A negative bound needs the
        # list's length, which the caller checks with
        # _check_lrange_window.
        if start >= 0 and stop >= 0 and stop - start + 1 > MAX_LRANGE_ELEMENTS:
            raise ValueError(
                "kv_lrange returns at most %d elements; narrow the range"
                % MAX_LRANGE_ELEMENTS
            )
        return ["LRANGE", key, start, stop]
    if name == "kv_llen":
        return ["LLEN", _require(args, "key")]
    if name in ("kv_lpop", "kv_rpop"):
        key, count = _lpop_args(args, name)
        cmd = [name[3:].upper(), key]
        if count is not None:
            cmd.append(count)
        return cmd
    if name == "kv_lmpop":
        keys, where, count = _lmpop_args(args)
        cmd = ["LMPOP", len(keys)] + list(keys) + [where]
        if count != 1:
            cmd += ["COUNT", count]
        return cmd
    if name == "kv_blmpop":
        timeout, keys, where, count = _blmpop_args(args)
        cmd = ["BLMPOP", timeout, len(keys)] + list(keys) + [where]
        if count != 1:
            cmd += ["COUNT", count]
        return cmd
    if name in ("kv_blpop", "kv_brpop"):
        timeout, keys = _bpop_args(args, name)
        return [name[3:].upper()] + list(keys) + [timeout]
    if name == "kv_lindex":
        key, index = _list_index_args(args, name)
        return ["LINDEX", key, index]
    if name == "kv_lset":
        key, index, value = _lset_args(args)
        return ["LSET", key, index, value]
    if name == "kv_linsert":
        key, where, pivot, element = _linsert_args(args)
        return ["LINSERT", key, where, pivot, element]
    if name == "kv_lpushx":
        return ["LPUSHX", _require(args, "key")] + _list_elements_args(args, name)
    if name == "kv_rpushx":
        return ["RPUSHX", _require(args, "key")] + _list_elements_args(args, name)
    if name == "kv_ltrim":
        key, start, stop = _ltrim_args(args)
        return ["LTRIM", key, start, stop]
    if name == "kv_lpos":
        key, element, rank, count, maxlen = _lpos_args(args)
        cmd = ["LPOS", key, element]
        if rank is not None:
            cmd += ["RANK", rank]
        if count is not None:
            cmd += ["COUNT", count]
        if maxlen is not None:
            cmd += ["MAXLEN", maxlen]
        return cmd
    if name == "kv_lrem":
        key, count, element = _lrem_args(args)
        return ["LREM", key, count, element]
    if name == "kv_lmove":
        source, destination, from_side, to_side = _lmove_args(args)
        return ["LMOVE", source, destination, from_side, to_side]
    if name == "kv_blmove":
        timeout, source, destination, from_side, to_side = \
            _blmove_args(args)
        return ["BLMOVE", source, destination, from_side,
                to_side, timeout]
    if name == "kv_rpoplpush":
        source, destination = _rename_args(args, name)
        return ["RPOPLPUSH", source, destination]
    if name == "kv_brpoplpush":
        timeout, source, destination = _brpoplpush_args(args)
        return ["BRPOPLPUSH", source, destination, timeout]
    if name == "kv_rename":
        source, destination = _rename_args(args, name)
        return ["RENAME", source, destination]
    if name == "kv_renamenx":
        source, destination = _rename_args(args, name)
        return ["RENAMENX", source, destination]
    if name == "kv_copy":
        source, destination, replace = _copy_args(args)
        cmd = ["COPY", source, destination]
        if replace:
            cmd.append("REPLACE")
        return cmd
    if name == "kv_unlink":
        return ["UNLINK"] + _del_exists_keys_args(args, "kv_unlink")
    if name == "kv_sadd":
        return ["SADD", _require(args, "key")] + _set_members_args(args, name)
    if name == "kv_smembers":
        return ["SMEMBERS", _require(args, "key")]
    if name == "kv_scard":
        return ["SCARD", _require(args, "key")]
    if name == "kv_srem":
        return ["SREM", _require(args, "key")] + _set_members_args(args, name)
    if name == "kv_sismember":
        return ["SISMEMBER", _require(args, "key"), _require(args, "member")]
    if name == "kv_object":
        subcommand, key = _object_args(args)
        return ["OBJECT", subcommand.upper(), key]
    if name == "kv_smismember":
        return ["SMISMEMBER", _require(args, "key")] + \
            _smismember_args(args)
    if name == "kv_srandmember":
        key, count = _srandmember_args(args)
        cmd = ["SRANDMEMBER", key]
        if count is not None:
            cmd.append(count)
        return cmd
    if name == "kv_spop":
        key, count = _spop_args(args)
        cmd = ["SPOP", key]
        if count is not None:
            cmd.append(count)
        return cmd
    if name == "kv_sdiff":
        return ["SDIFF"] + _sdiff_args(args)
    if name == "kv_sdiffstore":
        destination, keys = _sdiffstore_args(args)
        return ["SDIFFSTORE", destination] + list(keys)
    if name == "kv_sinter":
        return ["SINTER"] + _sinter_args(args)
    if name == "kv_sinterstore":
        destination, keys = _sinterstore_args(args)
        return ["SINTERSTORE", destination] + list(keys)
    if name == "kv_sintercard":
        keys, limit = _sintercard_args(args)
        cmd = ["SINTERCARD", len(keys)] + list(keys)
        if limit is not None:
            cmd += ["LIMIT", limit]
        return cmd
    if name == "kv_sunion":
        return ["SUNION"] + _sunion_args(args)
    if name == "kv_sunionstore":
        destination, keys = _sunionstore_args(args)
        return ["SUNIONSTORE", destination] + list(keys)
    if name == "kv_smove":
        source, destination, member = _smove_args(args)
        return ["SMOVE", source, destination, member]
    if name == "kv_zrange":
        key, start, stop, withscores, rev = _zrange_args(args)
        # A range both ends of which are non-negative has a known
        # width; check the bound here. A negative bound needs the
        # set's size, which the caller checks with _check_zrange_window.
        if start >= 0 and stop >= 0 and stop - start + 1 > MAX_ZRANGE_MEMBERS:
            raise ValueError(
                "kv_zrange returns at most %d members; narrow the range"
                % MAX_ZRANGE_MEMBERS
            )
        cmd = ["ZREVRANGE" if rev else "ZRANGE", key, start, stop]
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zrevrange":
        key, start, stop, withscores = _zrevrange_args(args)
        # A range both ends of which are non-negative has a known
        # width; check the bound here. A negative bound needs the
        # set's size, which the caller checks with _check_zrange_window.
        if start >= 0 and stop >= 0 and stop - start + 1 > MAX_ZRANGE_MEMBERS:
            raise ValueError(
                "kv_zrevrange returns at most %d members; narrow the range"
                % MAX_ZRANGE_MEMBERS
            )
        cmd = ["ZREVRANGE", key, start, stop]
        if withscores:
            cmd.append("WITHSCORES")
        return cmd
    if name == "kv_zrangebyscore":
        key, min_b, max_b, withscores, rev, offset, count = \
            _zrangebyscore_args(args)
        # The reply is capped at MAX_ZRANGE_MEMBERS members: an
        # explicit count is sent as given (already checked against
        # the cap); without one, ask for one extra member so the
        # caller can tell the range was too wide instead of getting
        # a silently truncated list.
        probe = count if count >= 0 else MAX_ZRANGE_MEMBERS + 1
        cmd = ["ZREVRANGEBYSCORE" if rev else "ZRANGEBYSCORE", key]
        cmd += [max_b, min_b] if rev else [min_b, max_b]
        if withscores:
            cmd.append("WITHSCORES")
        cmd += ["LIMIT", offset, probe]
        return cmd
    if name == "kv_zrevrangebyscore":
        key, min_b, max_b, withscores, offset, count = \
            _zrevrangebyscore_args(args)
        # ZREVRANGEBYSCORE takes its bounds max-first, as in
        # cinder; the reply is capped at MAX_ZRANGE_MEMBERS members
        # the same way as kv_zrangebyscore (see above).
        probe = count if count >= 0 else MAX_ZRANGE_MEMBERS + 1
        cmd = ["ZREVRANGEBYSCORE", key, max_b, min_b]
        if withscores:
            cmd.append("WITHSCORES")
        cmd += ["LIMIT", offset, probe]
        return cmd
    if name == "kv_zrangebylex":
        key, min_b, max_b, rev, offset, count = _zrangebylex_args(args)
        # The reply is capped at MAX_ZRANGE_MEMBERS members: an
        # explicit count is sent as given (already checked against
        # the cap); without one, ask for one extra member so the
        # caller can tell the range was too wide instead of getting
        # a silently truncated list. With REV the bounds go
        # max-first, as cinder reads them; without it, min first.
        probe = count if count >= 0 else MAX_ZRANGE_MEMBERS + 1
        cmd = ["ZRANGEBYLEX", key]
        cmd += [max_b, min_b] if rev else [min_b, max_b]
        cmd += ["LIMIT", offset, probe]
        if rev:
            cmd.append("REV")
        return cmd
    if name == "kv_zrevrangebylex":
        key, min_b, max_b, offset, count = _zrevrangebylex_args(args)
        # ZREVRANGEBYLEX takes its bounds max-first, as in cinder,
        # and no REV token; the reply is capped at
        # MAX_ZRANGE_MEMBERS members the same way as
        # kv_zrangebylex (see above).
        probe = count if count >= 0 else MAX_ZRANGE_MEMBERS + 1
        return ["ZREVRANGEBYLEX", key, max_b, min_b,
                "LIMIT", offset, probe]
    if name == "kv_zlexcount":
        key, min_b, max_b = _zlexcount_args(args)
        return ["ZLEXCOUNT", key, min_b, max_b]
    if name == "kv_zcount":
        key, min_b, max_b = _zcount_args(args)
        return ["ZCOUNT", key, min_b, max_b]
    raise ValueError("unknown or unbatchable op: %s" % name)


def _op_argvs(name, args):
    """One batchable op as a list of argv lists, for queuing inside a
    transaction. Every op is one command."""
    return [_op_argv(name, args)]


# The most keys one kv_mget call reads; a wider call fails instead of
# dumping a huge slice of the keyspace into one tool result.
MAX_MGET_KEYS = 1000


# The most keys one kv_del / kv_exists call takes; a wider call
# fails instead of sending a huge DEL or EXISTS to cinder.
MAX_DEL_KEYS = 1000


def _del_exists_keys_args(args, tool):
    """The key names for a kv_del / kv_exists call, as an argv list.
    Exactly one of `key` (one string) and `keys` (a non-empty list
    of strings, at most MAX_DEL_KEYS) must be given; anything else
    fails the call instead of sending a half-formed DEL or EXISTS.
    Cinder's DEL and EXISTS both take several keys, as in Redis, so
    one call deletes or counts several keys at once."""
    key = args.get("key")
    keys = args.get("keys")
    if (key is None) == (keys is None):
        raise ValueError(
            "%s takes exactly one of key and keys" % tool)
    if key is not None:
        if not isinstance(key, str):
            raise ValueError("%s key must be a string" % tool)
        return [key]
    if not isinstance(keys, list) or not keys:
        raise ValueError("%s keys must be a non-empty list" % tool)
    if len(keys) > MAX_DEL_KEYS:
        raise ValueError(
            "%s takes at most %d keys; narrow the list"
            % (tool, MAX_DEL_KEYS)
        )
    for k in keys:
        if not isinstance(k, str):
            raise ValueError("%s keys must be strings" % tool)
    return list(keys)


def _mget_keys_args(args):
    """The key names for an MGET, as an argv list. `keys` must be a
    non-empty list of strings, at most MAX_MGET_KEYS; anything else
    fails the call instead of sending a half-formed MGET."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_mget keys must be a non-empty list")
    if len(keys) > MAX_MGET_KEYS:
        raise ValueError(
            "kv_mget reads at most %d keys; narrow the list"
            % MAX_MGET_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_mget keys must be strings")
    return list(keys)


# The most members one kv_zmscore call reads; a wider call fails
# instead of dumping a huge slice of the sorted set into one tool
# result.
MAX_ZMSCORE_MEMBERS = 1000


def _zmscore_members_args(args):
    """The member names for a ZMSCORE, as an argv list. `members`
    must be a non-empty list of strings, at most
    MAX_ZMSCORE_MEMBERS; anything else fails the call instead of
    sending a half-formed ZMSCORE."""
    members = args.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError("kv_zmscore members must be a non-empty list")
    if len(members) > MAX_ZMSCORE_MEMBERS:
        raise ValueError(
            "kv_zmscore reads at most %d members; narrow the list"
            % MAX_ZMSCORE_MEMBERS
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError("kv_zmscore members must be strings")
    return list(members)


def _mset_values_args(args):
    """The key/value pairs for an MSET, as a flat argv list.
    `values` must be a non-empty object of string key names to
    string values; anything else fails the call instead of sending
    a half-formed MSET. Pairs are sent in sorted key order so the
    argv is deterministic."""
    values = args.get("values")
    if not isinstance(values, dict) or not values:
        raise ValueError("kv_mset values must be a non-empty object")
    argv = []
    for key in sorted(values):
        value = values[key]
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError(
                "kv_mset values must map string key names to string values"
            )
        argv += [key, value]
    return argv


def _setex_args(args):
    """Validate a kv_setex call: (key, seconds, value). The seconds
    must be an integer greater than 0 — cinder rejects 0 or a
    negative time as a server error, so fail here as invalid params
    instead."""
    key = _require(args, "key")
    seconds = _require(args, "seconds")
    value = _require(args, "value")
    if isinstance(seconds, bool) or not isinstance(seconds, int):
        raise ValueError("kv_setex seconds must be an integer")
    if seconds <= 0:
        raise ValueError(
            "kv_setex seconds must be more than 0, got %d" % seconds
        )
    return key, seconds, value


def _decrby_args(args):
    """Validate a kv_decrby call: (key, by). The step must be an
    integer — cinder rejects anything else as a server error, so
    fail here as invalid params instead. Any integer goes through,
    including a negative one (DECRBY with a negative step counts
    up, as in Redis)."""
    key = _require(args, "key")
    by = _require(args, "by")
    if isinstance(by, bool) or not isinstance(by, int):
        raise ValueError("kv_decrby by must be an integer")
    return key, by


def _getex_args(args):
    """Validate a kv_getex call: (key, ex, px, persist). At most
    one of ex / px / persist may be given — cinder rejects a
    second option as a syntax error, so fail here as invalid
    params instead. ex and px are seconds and milliseconds and
    must be integers greater than 0, like kv_setex's seconds;
    persist must be a boolean. No option leaves the TTL alone."""
    key = _require(args, "key")
    ex = args.get("ex")
    px = args.get("px")
    persist = args.get("persist", False)
    if not isinstance(persist, bool):
        raise ValueError("kv_getex persist must be true or false")
    given = [name for name, value in (("ex", ex), ("px", px))
             if value is not None]
    if persist:
        given.append("persist")
    if len(given) > 1:
        raise ValueError(
            "kv_getex takes at most one of ex, px, persist"
        )
    if ex is not None:
        if isinstance(ex, bool) or not isinstance(ex, int):
            raise ValueError("kv_getex ex must be an integer")
        if ex <= 0:
            raise ValueError(
                "kv_getex ex must be more than 0, got %d" % ex
            )
    if px is not None:
        if isinstance(px, bool) or not isinstance(px, int):
            raise ValueError("kv_getex px must be an integer")
        if px <= 0:
            raise ValueError(
                "kv_getex px must be more than 0, got %d" % px
            )
    return key, ex, px, persist


def _getrange_args(args):
    """Validate a kv_getrange call: (key, start, stop). start
    defaults to 0 and stop to -1, as in Redis; negative indices
    count from the end and out-of-range ends are clamped by
    cinder. Bad types fail the call instead of sending a
    half-formed GETRANGE."""
    key = _require(args, "key")
    start = args.get("start", 0)
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError("kv_getrange start must be an integer")
    stop = args.get("stop", -1)
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError("kv_getrange stop must be an integer")
    return key, start, stop


def _setrange_args(args):
    """Validate a kv_setrange call: (key, offset, value). The
    offset must be an integer 0 or more — cinder rejects a
    negative offset as a server error, so fail here as invalid
    params instead — and the value must be a string. An empty
    value is allowed through: cinder answers with the current
    length (or 0 for a missing key) and changes nothing."""
    key = _require(args, "key")
    offset = _require(args, "offset")
    value = _require(args, "value")
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError("kv_setrange offset must be an integer")
    if offset < 0:
        raise ValueError(
            "kv_setrange offset must be 0 or more, got %d" % offset
        )
    if not isinstance(value, str):
        raise ValueError("kv_setrange value must be a string")
    return key, offset, value


# The largest bit offset cinder accepts: 2^32 - 1, as in Redis.
MAX_BIT_OFFSET = 4294967295


def _bit_offset_args(args, name):
    """Validate a kv_setbit / kv_getbit call: (key, offset). The
    offset must be an integer from 0 to MAX_BIT_OFFSET — cinder
    rejects anything else as a server error, so fail here as
    invalid params instead."""
    key = _require(args, "key")
    offset = _require(args, "offset")
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError("%s offset must be an integer" % name)
    if offset < 0 or offset > MAX_BIT_OFFSET:
        raise ValueError(
            "%s offset must be between 0 and %d, got %d"
            % (name, MAX_BIT_OFFSET, offset)
        )
    return key, offset


def _setbit_args(args):
    """Validate a kv_setbit call: (key, offset, bit). The bit must
    be 0 or 1 — cinder rejects anything else as a server error,
    so fail here as invalid params instead."""
    key, offset = _bit_offset_args(args, "kv_setbit")
    bit = _require(args, "bit")
    if isinstance(bit, bool) or not isinstance(bit, int):
        raise ValueError("kv_setbit bit must be an integer")
    if bit not in (0, 1):
        raise ValueError("kv_setbit bit must be 0 or 1, got %d" % bit)
    return key, offset, bit


def _bitcount_args(args):
    """Validate a kv_bitcount call: (key, start, end). start and
    end are byte indexes, both or neither — cinder rejects a call
    with only one bound as a wrong number of arguments, so fail
    here as invalid params instead. Negative indexes count from
    the end and out-of-range ends are clamped by cinder. There is
    no BYTE|BIT mode in cinder: BITCOUNT key 0 -1 BIT is a wrong
    number of arguments there, so the tool does not offer it."""
    key = _require(args, "key")
    start = args.get("start")
    end = args.get("end")
    if (start is None) != (end is None):
        raise ValueError(
            "kv_bitcount takes start and end together, or neither"
        )
    if start is not None:
        if isinstance(start, bool) or not isinstance(start, int):
            raise ValueError("kv_bitcount start must be an integer")
        if isinstance(end, bool) or not isinstance(end, int):
            raise ValueError("kv_bitcount end must be an integer")
    return key, start, end


def _bitop_args(args):
    """Validate a kv_bitop call: (operation, destination, sources).
    `operation` is "and", "or", "xor" or "not" in any case, sent
    uppercase; `sources` is a non-empty list of key names. NOT
    takes exactly one source and the rest take at least two —
    cinder rejects the wrong count as a server error, so fail
    here as invalid params instead. An unknown operation is a
    syntax error in cinder, so fail here too. The argument is
    called `operation`, not `op`: inside kv_batch each op already
    carries an "op" naming the tool, so a bitop "op" would
    collide with it."""
    operation = _require(args, "operation")
    if not isinstance(operation, str) \
            or operation.lower() not in ("and", "or", "xor", "not"):
        raise ValueError(
            "kv_bitop operation must be \"and\", \"or\", \"xor\" or "
            "\"not\""
        )
    operation = operation.upper()
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("kv_bitop destination must be a string")
    sources = args.get("sources")
    if not isinstance(sources, list) or not sources:
        raise ValueError("kv_bitop sources must be a non-empty list")
    for source in sources:
        if not isinstance(source, str):
            raise ValueError("kv_bitop sources must be strings")
    if operation == "NOT":
        if len(sources) != 1:
            raise ValueError(
                "kv_bitop NOT takes exactly one source key"
            )
    elif len(sources) < 2:
        raise ValueError(
            "kv_bitop %s takes at least two source keys" % operation
        )
    return operation, destination, sources


# BITFIELD field widths: signed i1..i64, unsigned u1..u63 — cinder
# rejects u64 because a u64 field cannot come back as a signed
# 64-bit RESP integer. A field must end inside a 512 MB string:
# offset + bits <= 2^32, as in Redis.
MAX_BITFIELD_END = 4294967296

INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1


def _parse_bitfield_type(type_name):
    """Validate a BITFIELD encoding: i1..i64 or u1..u63, any case.
    Returns (is_signed, bits, canonical_type). cinder rejects
    anything else as a server error, so fail here as invalid
    params instead."""
    if not isinstance(type_name, str):
        raise ValueError(
            "kv_bitfield type must be a string like 'i8' or 'u8', "
            "got %r" % (type_name,)
        )
    text = type_name.lower()
    if len(text) < 2 or text[0] not in ("i", "u") \
            or not text[1:].isdigit():
        raise ValueError(
            "kv_bitfield type must be like 'i8' or 'u8', got %r"
            % (type_name,)
        )
    bits = int(text[1:])
    if bits < 1 or bits > 64:
        raise ValueError(
            "kv_bitfield type must be i1..i64 or u1..u63, got %r"
            % (type_name,)
        )
    if text[0] == "u" and bits == 64:
        raise ValueError(
            "kv_bitfield type 'u64' is not supported: a u64 field "
            "cannot come back as a signed 64-bit integer"
        )
    return text[0] == "i", bits, text


def _parse_bitfield_offset(offset, bits):
    """Validate a BITFIELD offset for a field of `bits` width: a
    plain integer is a bit offset; '#n' is the n-th field of that
    width, so its bit offset is n * bits. Returns (bit_offset,
    argv_text). The field must end inside 2^32 bits — cinder
    rejects anything else as a server error, so fail here as
    invalid params instead."""
    max_off = MAX_BITFIELD_END - bits
    if isinstance(offset, bool):
        raise ValueError(
            "kv_bitfield offset must be an integer or '#n', got %r"
            % (offset,)
        )
    if isinstance(offset, int):
        if offset < 0 or offset > max_off:
            raise ValueError(
                "kv_bitfield offset must be between 0 and %d for a "
                "%d-bit field, got %d" % (max_off, bits, offset)
            )
        return offset, str(offset)
    if isinstance(offset, str) and offset.startswith("#") \
            and offset[1:].isdigit():
        n = int(offset[1:])
        if n > max_off // bits:
            raise ValueError(
                "kv_bitfield offset '#%d' runs past 2^32 bits for a "
                "%d-bit field" % (n, bits)
            )
        return n * bits, "#%d" % n
    raise ValueError(
        "kv_bitfield offset must be an integer or '#n', got %r"
        % (offset,)
    )


def _bitfield_argv(args):
    """Validate a kv_bitfield call and build its BITFIELD argv: the
    key plus one argv chunk per op, in order. Each op is an object
    with "op" naming "get", "set", "incrby" or "overflow": get
    takes a type and an offset, set and incrby take a type, an
    offset and a value, overflow takes a "policy" ("wrap", "sat"
    or "fail") that applies to the SET / INCRBY ops that follow
    it. The value must fit a signed 64-bit integer, as cinder's
    integer parse rejects anything wider. At least one op is
    required: an empty call would only ever return []."""
    key = _require(args, "key")
    ops = args.get("ops")
    if not isinstance(ops, list) or not ops:
        raise ValueError("kv_bitfield requires a non-empty ops list")
    argv = ["BITFIELD", key]
    for op in ops:
        if not isinstance(op, dict):
            raise ValueError(
                "kv_bitfield ops must be objects, got %r" % (op,)
            )
        kind = op.get("op")
        if not isinstance(kind, str):
            raise ValueError(
                "kv_bitfield op needs an 'op': %r" % (op,)
            )
        kind = kind.lower()
        if kind == "overflow":
            policy = op.get("policy")
            if not isinstance(policy, str) \
                    or policy.lower() not in ("wrap", "sat", "fail"):
                raise ValueError(
                    "kv_bitfield overflow policy must be 'wrap', "
                    "'sat' or 'fail', got %r" % (policy,)
                )
            argv += ["OVERFLOW", policy.upper()]
            continue
        if kind not in ("get", "set", "incrby"):
            raise ValueError(
                "kv_bitfield op must be 'get', 'set', 'incrby' or "
                "'overflow', got %r" % (kind,)
            )
        _is_signed, bits, type_name = _parse_bitfield_type(op.get("type"))
        _offset, offset_text = _parse_bitfield_offset(
            op.get("offset"), bits)
        if kind == "get":
            argv += ["GET", type_name, offset_text]
            continue
        value = _require(op, "value")
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                "kv_bitfield %s value must be an integer, got %r"
                % (kind, value)
            )
        if value < INT64_MIN or value > INT64_MAX:
            raise ValueError(
                "kv_bitfield %s value is not an integer or out of "
                "range: %d" % (kind, value)
            )
        argv += [kind.upper(), type_name, offset_text, value]
    return argv


def _hincrby_args(args):
    """Validate a kv_hincrby call: (key, field, increment). The
    increment must be an integer — cinder rejects anything else as
    a server error, so fail here as invalid params instead. Any
    integer goes through, including a negative one (HINCRBY with a
    negative increment counts down, as in Redis)."""
    key = _require(args, "key")
    field = _require(args, "field")
    increment = _require(args, "increment")
    if isinstance(increment, bool) or not isinstance(increment, int):
        raise ValueError("kv_hincrby increment must be an integer")
    return key, field, increment


def _hincrbyfloat_args(args):
    """Validate a kv_hincrbyfloat call: (key, field, increment).
    The increment must be a finite number — an int or a float, as
    in Redis. cinder rejects a non-float argument as a server
    error and an increment that would overflow as one too, so both
    fail here as invalid params instead: NaN and infinities never
    reach the server. repr round-trips a float exactly, and prints
    an int plainly, so either form parses back in cinder."""
    key = _require(args, "key")
    field = _require(args, "field")
    increment = _require(args, "increment")
    if isinstance(increment, bool) or not isinstance(increment, (int, float)):
        raise ValueError("kv_hincrbyfloat increment must be a number")
    if isinstance(increment, float) and (
        increment != increment
        or increment in (float("inf"), float("-inf"))
    ):
        raise ValueError(
            "kv_hincrbyfloat increment must be a finite number"
        )
    return key, field, repr(increment)


def _hset_field_args(args, name="kv_hset"):
    """The field/value pairs for an HSET/HMSET, as a flat argv
    list. `fields` must be a non-empty object of string field
    names to string values; anything else fails the call instead
    of sending a half-formed command (cinder answers a dangling
    field with a syntax error and writes nothing). Pairs are sent
    in sorted field order so the argv is deterministic."""
    fields = args.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise ValueError(
            "%s fields must be a non-empty object" % name)
    argv = []
    for field in sorted(fields):
        value = fields[field]
        if not isinstance(field, str) or not isinstance(value, str):
            raise ValueError(
                "%s fields must map string field names to string "
                "values" % name
            )
        argv += [field, value]
    return argv


def _hgetall_result(flat):
    """Shape a flat HGETALL reply [field, value, ...] into a dict.
    A missing key replies as an empty list, which becomes {}."""
    return {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)}


def _hash_fields_args(args, name):
    """The field names for an HDEL, as an argv list. `fields` must
    be a non-empty list of strings; anything else fails the call
    instead of sending a half-formed HDEL."""
    fields = args.get("fields")
    if not isinstance(fields, list) or not fields:
        raise ValueError("%s fields must be a non-empty list" % name)
    for field in fields:
        if not isinstance(field, str):
            raise ValueError("%s fields must be strings" % name)
    return list(fields)


# The most fields one hash-field TTL call covers; a wider call
# fails instead of returning a silently truncated list.
MAX_HASH_TTL_FIELDS = 1000

# The one condition a HEXPIRE-family call may carry, between the
# time and FIELDS.
HEXPIRE_CONDITIONS = ("nx", "xx", "gt", "lt")


def _hexpire_fields_args(args, name):
    """The field names for a hash-field TTL call, as an argv list.
    `fields` must be a non-empty list of strings, at most
    MAX_HASH_TTL_FIELDS; anything else fails the call instead of
    sending a half-formed command."""
    fields = _hash_fields_args(args, name)
    if len(fields) > MAX_HASH_TTL_FIELDS:
        raise ValueError(
            "%s fields must have at most %d entries, got %d"
            % (name, MAX_HASH_TTL_FIELDS, len(fields))
        )
    return fields


def _expire_condition(args, name):
    """The optional NX/XX/GT/LT condition for an EXPIRE-family
    call — the key-level EXPIRE / PEXPIRE / EXPIREAT /
    PEXPIREAT as well as the HEXPIRE family — upper-cased for
    the argv, or None when no condition was given. Anything else
    fails as invalid params instead of as a server syntax
    error."""
    condition = args.get("condition")
    if condition is None:
        return None
    if not isinstance(condition, str) \
            or condition.lower() not in HEXPIRE_CONDITIONS:
        raise ValueError(
            "%s condition must be one of nx, xx, gt, lt: %r"
            % (name, condition)
        )
    return condition.upper()


def _flush_mode(args, name):
    """The optional ASYNC/SYNC mode for FLUSHDB / FLUSHALL,
    upper-cased for the argv, or None when no mode was given.
    Cinder validates the token as Redis does — anything else is
    a syntax error there and flushes nothing — so anything else
    fails here as invalid params instead. The flush itself is
    always synchronous in cinder either way."""
    mode = args.get("mode")
    if mode is None:
        return None
    if not isinstance(mode, str) or mode.lower() not in ("async", "sync"):
        raise ValueError(
            "%s mode must be one of async, sync: %r" % (name, mode)
        )
    return mode.upper()


# The most values one kv_sort / kv_sort_ro call returns; a
# wider slice fails
# instead of dumping a huge container into one tool result. With
# `get` patterns each element in the slice answers one value per
# pattern, so the cap is on values, not elements. A storing
# kv_sort answers only how many values were stored, so the cap
# does not apply to it.
MAX_SORT_ELEMENTS = 1000

# The most GET patterns one kv_sort / kv_sort_ro call may
# carry.
MAX_SORT_GET_PATTERNS = 1000


def _sort_args(args, name="kv_sort"):
    """Validate a kv_sort / kv_sort_ro call: (key, desc, alpha,
    offset, count, by, get, store). `sort` is "asc" (the default) or "desc",
    `alpha` a boolean, `offset` / `count` integers or None when
    not given (a negative offset is clamped to 0 by cinder and a
    negative count means all the rest, as in Redis, so both are
    sent as given), `by` a pattern string or None, `get` a list
    of pattern strings (empty when not given), and `store` the
    destination key name or None. A returning call may ask for
    at most MAX_SORT_ELEMENTS values explicitly — count times
    the number of get patterns (one value per element without
    them); an unbounded one is checked against the reply
    instead. Anything else fails as invalid params and sends
    nothing."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("%s key must be a string" % name)
    sort = args.get("sort", "asc")
    if not isinstance(sort, str) or sort.lower() not in ("asc", "desc"):
        raise ValueError(
            '%s sort must be "asc" or "desc", got %r' % (name, sort))
    alpha = args.get("alpha", False)
    if not isinstance(alpha, bool):
        raise ValueError("%s alpha must be true or false" % name)
    offset = args.get("offset")
    if offset is not None and (isinstance(offset, bool)
                               or not isinstance(offset, int)):
        raise ValueError("%s offset must be an integer" % name)
    count = args.get("count")
    if count is not None and (isinstance(count, bool)
                              or not isinstance(count, int)):
        raise ValueError("%s count must be an integer" % name)
    by = args.get("by")
    if by is not None and not isinstance(by, str):
        raise ValueError("%s by must be a string" % name)
    get = args.get("get")
    if get is not None and (not isinstance(get, list) or not get
            or any(not isinstance(pattern, str)
                   for pattern in get)):
        raise ValueError(
            "%s get must be a non-empty list of pattern "
            "strings" % name)
    if get is None:
        get = []
    if len(get) > MAX_SORT_GET_PATTERNS:
        raise ValueError(
            "%s get takes at most %d patterns"
            % (name, MAX_SORT_GET_PATTERNS))
    store = args.get("store")
    if name == "kv_sort_ro" and store is not None:
        raise ValueError(
            "kv_sort_ro does not take store: STORE is not "
            "compatible with the read-only variant")
    if store is not None and not isinstance(store, str):
        raise ValueError("%s store must be a string" % name)
    if store is None and count is not None and count > 0 \
            and count * max(1, len(get)) > MAX_SORT_ELEMENTS:
        raise ValueError(
            "%s returns at most %d values; narrow the count"
            % (name, MAX_SORT_ELEMENTS))
    return (key, sort.lower() == "desc", alpha, offset, count,
            by, list(get), store)


def _call_sort(client, args, name="kv_sort"):
    """kv_sort / kv_sort_ro: the ordered slice as a list of
    values (one per element, or one per get pattern per element), or — with
    `store` — the number of values stored at the destination. A
    returning slice wider than the cap fails instead of
    answering, like kv_smembers; the check runs on the reply, so
    an atomic batch checks its reply length instead (see
    _call_batch_atomic)."""
    reply = client.command(*_op_argv(name, args))
    if isinstance(reply, list):
        if len(reply) > MAX_SORT_ELEMENTS:
            raise ValueError(
                "%s returns at most %d values; narrow the "
                "count" % (name, MAX_SORT_ELEMENTS))
        return list(reply)
    return reply


def _hexpire_time_args(args, name, time_field, absolute, is_ms):
    """Validate a HEXPIRE-family call: (key, time, condition,
    fields). The time must be an integer: a relative one must be 0
    or more — 0 deletes the fields at once, as in Redis — while an
    absolute one may be in the past (it deletes the fields too)
    but must fit in a signed 64-bit integer, and for seconds must
    survive cinder's conversion to milliseconds, as cinder's
    parser requires."""
    key = _require(args, "key")
    time_value = _require(args, time_field)
    if isinstance(time_value, bool) or not isinstance(time_value, int):
        raise ValueError("%s %s must be an integer" % (name, time_field))
    if absolute:
        if is_ms:
            lo, hi = -(2 ** 63), 2 ** 63 - 1
        else:
            lo = -((2 ** 63 - 1) // 1000)
            hi = (2 ** 63 - 1) // 1000
        if time_value < lo or time_value > hi:
            raise ValueError(
                "%s %s is out of range: %r" % (name, time_field, time_value)
            )
    elif time_value < 0:
        raise ValueError(
            "%s %s must be 0 or more, got %d"
            % (name, time_field, time_value)
        )
    condition = _expire_condition(args, name)
    fields = _hexpire_fields_args(args, name)
    return key, time_value, condition, fields


def _expireat_time_args(args, name, time_field, is_ms):
    """Validate a key-level EXPIREAT / PEXPIREAT call: (key,
    time). The time is an absolute Unix time and may be in the
    past — that deletes the key at once, as in Redis — but must
    fit in a signed 64-bit integer, and for seconds must survive
    cinder's conversion to milliseconds, as cinder's parser
    requires; the same bounds the HEXPIRE family uses."""
    key = _require(args, "key")
    time_value = _require(args, time_field)
    if isinstance(time_value, bool) or not isinstance(time_value, int):
        raise ValueError("%s %s must be an integer" % (name, time_field))
    if is_ms:
        lo, hi = -(2 ** 63), 2 ** 63 - 1
    else:
        lo = -((2 ** 63 - 1) // 1000)
        hi = (2 ** 63 - 1) // 1000
    if time_value < lo or time_value > hi:
        raise ValueError(
            "%s %s is out of range: %r" % (name, time_field, time_value)
        )
    return key, time_value


# The most entries one kv_xrange call returns; a wider range fails
# instead of dumping a huge slice of a stream into one tool result.
MAX_XRANGE_ENTRIES = 1000

# Stream IDs are two unsigned 64-bit parts; cinder's parser rejects
# anything wider, as well as any non-digit.
_STREAM_U64_MAX = 2 ** 64 - 1


def _stream_u64(text, tool, what):
    """One millisecond or sequence part of a stream ID or bound, as
    an integer. The text must be non-empty decimal digits that fit
    in an unsigned 64-bit integer — cinder's parser rejects
    anything else as an invalid stream ID, so fail here as invalid
    params instead."""
    if (not isinstance(text, str) or not text
            or any(ch < "0" or ch > "9" for ch in text)):
        raise ValueError(
            "%s %s must be decimal digits, got %r" % (tool, what, text)
        )
    value = int(text)
    if value > _STREAM_U64_MAX:
        raise ValueError(
            "%s %s is out of range: %r" % (tool, what, text)
        )
    return value


def _stream_xadd_id(value, tool="kv_xadd"):
    """The ID for an XADD: "*" (auto), "ms-seq" (explicit), or
    "ms-*" / "ms-" (partial, the sequence is automatic). A bare
    millisecond is not an ID — cinder rejects it — and an explicit
    "0-0" fails, since an ID must be greater than 0-0; a partial
    "0-*" is allowed, and on an empty stream it resolves to 0-0.
    The ID is returned verbatim for the argv."""
    if not isinstance(value, str):
        raise ValueError("%s id must be a string" % tool)
    if value == "*":
        return value
    if "-" not in value:
        raise ValueError(
            "%s id must be \"*\", \"ms-seq\", \"ms-*\" or \"ms-\", got %r"
            % (tool, value)
        )
    ms_text, seq_text = value.split("-", 1)
    ms = _stream_u64(ms_text, tool, "id ms part")
    if seq_text in ("*", ""):
        # Partial ID: the sequence is automatic for this ms.
        return value
    seq = _stream_u64(seq_text, tool, "id sequence part")
    if ms == 0 and seq == 0:
        raise ValueError(
            "%s id must be greater than 0-0" % tool
        )
    return value


def _stream_bound(value, tool="kv_xrange"):
    """One XRANGE bound: "-" (the first entry), "+" (the last), a
    bare millisecond (the whole millisecond), or "ms-seq". A bound
    like "7-" — a dash with no sequence — is not valid, and neither
    is "*" or a non-numeric bound. The bound is returned verbatim
    for the argv."""
    if not isinstance(value, str):
        raise ValueError("%s bound must be a string" % tool)
    if value in ("-", "+"):
        return value
    if "-" not in value:
        _stream_u64(value, tool, "bound")
        return value
    ms_text, seq_text = value.split("-", 1)
    _stream_u64(ms_text, tool, "bound ms part")
    _stream_u64(seq_text, tool, "bound sequence part")
    return value


def _xadd_args(args):
    """Validate a kv_xadd call: (key, id, field argv, maxlen,
    approximate, ref). `fields` must be a non-empty object of string
    field names to string values, sent in sorted field order so
    the argv is deterministic, like kv_hset's. `maxlen` must be an
    integer 0 or more when given; `approximate` must be a boolean
    when given. `ref`, when given, must be "keepref", "delref" or
    "acked" (any case) and only makes sense with `maxlen` — it says
    what happens to entries still pending in a consumer group when
    the MAXLEN trim removes them, the same three modes kv_xtrim
    takes, so a ref without a maxlen fails here as invalid params
    instead of as a server error."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xadd key must be a string")
    id_value = _stream_xadd_id(args.get("id", "*"))
    fields = args.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise ValueError("kv_xadd fields must be a non-empty object")
    field_argv = []
    for field in sorted(fields):
        value = fields[field]
        if not isinstance(field, str) or not isinstance(value, str):
            raise ValueError(
                "kv_xadd fields must map string field names to string values"
            )
        field_argv += [field, value]
    maxlen = args.get("maxlen")
    approximate = args.get("approximate", False)
    if not isinstance(approximate, bool):
        raise ValueError("kv_xadd approximate must be true or false")
    if maxlen is not None:
        if isinstance(maxlen, bool) or not isinstance(maxlen, int):
            raise ValueError("kv_xadd maxlen must be an integer")
        if maxlen < 0:
            raise ValueError(
                "kv_xadd maxlen must be 0 or more, got %d" % maxlen
            )
    ref = args.get("ref")
    if ref is not None:
        if not isinstance(ref, str):
            raise ValueError("kv_xadd ref must be a string")
        if ref.lower() not in XTRIM_REF_MODES:
            raise ValueError(
                "kv_xadd ref must be keepref, delref or acked")
        if maxlen is None:
            raise ValueError(
                "kv_xadd ref needs a maxlen")
        ref = ref.lower()
    return key, id_value, field_argv, maxlen, approximate, ref


def _xrange_args(args):
    """Validate a kv_xrange call: (key, start, end, count). The
    bounds default to "-" and "+". `count` must be an integer
    between 0 and MAX_XRANGE_ENTRIES when given — 0 answers an
    empty list, as in cinder."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xrange key must be a string")
    start = _stream_bound(args.get("start", "-"))
    end = _stream_bound(args.get("end", "+"))
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_xrange count must be an integer")
        if count < 0 or count > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xrange count must be between 0 and %d, got %d"
                % (MAX_XRANGE_ENTRIES, count)
            )
    return key, start, end, count


def _xrange_result(reply):
    """Shape a flat XRANGE reply [[id, [field, value, ...]], ...]
    into [{"id": ..., "fields": {...}}, ...], in ID order. A
    missing key replies as an empty list, which becomes []. A
    field named twice in one entry keeps only its last value in
    the object — cinder stores both, but the object has one slot
    per field name, as in HGETALL's dict shaping."""
    entries = []
    for entry_id, flat in reply or []:
        entries.append({
            "id": entry_id,
            "fields": {flat[i]: flat[i + 1]
                       for i in range(0, len(flat), 2)},
        })
    return entries


def _xrevrange_args(args):
    """Validate a kv_xrevrange call: (key, end, start, count). The
    bounds default to "+" and "-" — given end-first, as in Redis,
    so the defaults read the whole stream newest-first. `count`
    must be an integer between 0 and MAX_XRANGE_ENTRIES when given
    — 0 answers an empty list, as in cinder. The bounds validate
    with the same rules as kv_xrange's, so a malformed bound fails
    here as invalid params instead of as a server error."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xrevrange key must be a string")
    end = _stream_bound(args.get("end", "+"), "kv_xrevrange")
    start = _stream_bound(args.get("start", "-"), "kv_xrevrange")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_xrevrange count must be an integer")
        if count < 0 or count > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xrevrange count must be between 0 and %d, got %d"
                % (MAX_XRANGE_ENTRIES, count)
            )
    return key, end, start, count


def _call_xrevrange(client, args):
    """kv_xrevrange: the entries in [start, end], newest first,
    shaped into id/fields objects. At most MAX_XRANGE_ENTRIES
    entries per call; a wider range fails instead of returning a
    truncated list."""
    reply = client.command(*_op_argv("kv_xrevrange", args))
    entries = _xrange_result(reply or [])
    if len(entries) > MAX_XRANGE_ENTRIES:
        raise ValueError(
            "kv_xrevrange returns at most %d entries; narrow the range "
            "or pass a count" % MAX_XRANGE_ENTRIES
        )
    return entries


def _call_xrange(client, args):
    """kv_xrange: the entries in [start, end], shaped into
    id/fields objects. At most MAX_XRANGE_ENTRIES entries per call;
    a wider range fails instead of returning a truncated list."""
    reply = client.command(*_op_argv("kv_xrange", args))
    entries = _xrange_result(reply or [])
    if len(entries) > MAX_XRANGE_ENTRIES:
        raise ValueError(
            "kv_xrange returns at most %d entries; narrow the range "
            "or pass a count" % MAX_XRANGE_ENTRIES
        )
    return entries


# The most streams one kv_xread call reads; each stream can return
# up to MAX_XRANGE_ENTRIES entries, so the bound keeps one call
# from asking for an unbounded slice of the keyspace.
MAX_XREAD_STREAMS = 100

# The longest a kv_xread BLOCK may wait, in milliseconds. BLOCK 0
# waits forever, which has no place in a one-shot tool call, and
# the socket to cinder times out after 5 seconds — a longer block
# would die as a connection error instead of a clean timeout.
MAX_XREAD_BLOCK_MS = 4000


def _stream_xread_id(value, tool="kv_xread"):
    """One XREAD stream ID: "$" (the stream's top ID at read time,
    resolved once, so only entries added after the read qualify),
    "-" (after 0-0: every entry), "+" (after the last ID:
    nothing), a bare millisecond (the whole millisecond: entries
    after ms-0), or "ms-seq". ">" needs kv_xreadgroup, so it fails here as invalid params instead of
    as a server error. The ID is returned verbatim for the argv."""
    if not isinstance(value, str):
        raise ValueError("%s id must be a string" % tool)
    if value == "$":
        return value
    if value == ">":
        raise ValueError(
            "%s id \">\" needs kv_xreadgroup, not kv_xread"
            % tool
        )
    return _stream_bound(value, tool)


def _xread_args(args):
    """Validate a kv_xread call: (keys, ids, count, block).
    `streams` must be a non-empty object mapping stream keys to
    IDs, at most MAX_XREAD_STREAMS, sent in sorted key order so
    the argv is deterministic. `count` is the entries per stream,
    1..MAX_XRANGE_ENTRIES when given — 0 is not sent, since
    cinder needs a positive COUNT for XREAD (unlike XRANGE).
    `block` is the milliseconds to wait for new entries,
    1..MAX_XREAD_BLOCK_MS when given — 0 would wait forever."""
    streams = args.get("streams")
    if not isinstance(streams, dict) or not streams:
        raise ValueError("kv_xread streams must be a non-empty object")
    if len(streams) > MAX_XREAD_STREAMS:
        raise ValueError(
            "kv_xread reads at most %d streams; narrow the list"
            % MAX_XREAD_STREAMS
        )
    keys = []
    for key in streams:
        if not isinstance(key, str):
            raise ValueError(
                "kv_xread streams must map string stream names to IDs"
            )
        keys.append(key)
    keys.sort()
    ids = [_stream_xread_id(streams[key]) for key in keys]
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_xread count must be an integer")
        if count < 1 or count > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xread count must be between 1 and %d, got %d"
                % (MAX_XRANGE_ENTRIES, count)
            )
    block = args.get("block")
    if block is not None:
        if isinstance(block, bool) or not isinstance(block, int):
            raise ValueError("kv_xread block must be an integer")
        if block < 1 or block > MAX_XREAD_BLOCK_MS:
            raise ValueError(
                "kv_xread block must be between 1 and %d "
                "milliseconds, got %d" % (MAX_XREAD_BLOCK_MS, block)
            )
    return keys, ids, count, block


def _xread_result(reply):
    """Shape a flat XREAD reply [[key, [[id, [field, value,
    ...]], ...]], ...] into [{"key": ..., "entries": [{"id": ...,
    "fields": {...}}, ...]}, ...], in cinder's order — streams
    with nothing new are left out. A nil reply (a BLOCK that
    timed out) becomes [], as does an empty array."""
    streams = []
    for key, entries in reply or []:
        streams.append({
            "key": key,
            "entries": _xrange_result(entries),
        })
    return streams


def _call_xread(client, args):
    """kv_xread: the entries after each stream's ID, shaped into
    per-stream key/entries objects. At most MAX_XRANGE_ENTRIES
    entries per stream; a wider stream fails instead of returning
    a truncated list."""
    reply = client.command(*_op_argv("kv_xread", args))
    streams = _xread_result(reply)
    for stream in streams:
        if len(stream["entries"]) > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xread returns at most %d entries per stream; "
                "narrow the read or pass a count"
                % MAX_XRANGE_ENTRIES
            )
    return streams


def _xreadgroup_id(value, tool="kv_xreadgroup"):
    """One XREADGROUP stream ID: ">" (the entries after the group's
    cursor — the new entries, delivered to this consumer and
    recorded in the pending list) or an explicit ID ("-" for every
    pending entry of this consumer, a bare millisecond for the
    entries after that whole millisecond, or "ms-seq"). "$" is not
    valid here: cinder rejects it, so it fails as invalid params
    instead of as a server error. The ID is returned verbatim for
    the argv."""
    if not isinstance(value, str):
        raise ValueError("%s id must be a string" % tool)
    if value == ">":
        return value
    if value == "$":
        raise ValueError(
            "%s id \"$\" is not valid: use \">\" for new entries or an "
            "explicit ID to re-read pending entries" % tool
        )
    return _stream_bound(value, tool)


def _xreadgroup_args(args):
    """Validate a kv_xreadgroup call: (group, consumer, keys, ids,
    count, block). `group` and `consumer` must be strings.
    `streams` must be a non-empty object mapping stream keys to
    IDs, at most MAX_XREAD_STREAMS, sent in sorted key order so
    the argv is deterministic. `count` is the entries per stream,
    1..MAX_XRANGE_ENTRIES when given — 0 is not sent, since cinder
    needs a positive COUNT for XREADGROUP (unlike XRANGE).
    `block` is the milliseconds to wait for new entries,
    1..MAX_XREAD_BLOCK_MS when given — 0 would wait forever, and
    the socket to cinder times out after 5 seconds, so a longer
    block would die as a connection error instead of a clean
    timeout. A blocked read with an explicit ID never wakes on
    new entries: only entries already pending for this consumer
    answer it, so it waits out the whole block when nothing is
    pending."""
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xreadgroup group must be a string")
    consumer = _require(args, "consumer")
    if not isinstance(consumer, str):
        raise ValueError("kv_xreadgroup consumer must be a string")
    streams = args.get("streams")
    if not isinstance(streams, dict) or not streams:
        raise ValueError("kv_xreadgroup streams must be a non-empty object")
    if len(streams) > MAX_XREAD_STREAMS:
        raise ValueError(
            "kv_xreadgroup reads at most %d streams; narrow the list"
            % MAX_XREAD_STREAMS
        )
    keys = []
    for key in streams:
        if not isinstance(key, str):
            raise ValueError(
                "kv_xreadgroup streams must map string stream names to IDs"
            )
        keys.append(key)
    keys.sort()
    ids = [_xreadgroup_id(streams[key]) for key in keys]
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_xreadgroup count must be an integer")
        if count < 1 or count > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xreadgroup count must be between 1 and %d, got %d"
                % (MAX_XRANGE_ENTRIES, count)
            )
    block = args.get("block")
    if block is not None:
        if isinstance(block, bool) or not isinstance(block, int):
            raise ValueError("kv_xreadgroup block must be an integer")
        if block < 1 or block > MAX_XREAD_BLOCK_MS:
            raise ValueError(
                "kv_xreadgroup block must be between 1 and %d "
                "milliseconds, got %d" % (MAX_XREAD_BLOCK_MS, block)
            )
    return group, consumer, keys, ids, count, block


def _call_xreadgroup(client, args):
    """kv_xreadgroup: the entries delivered to one consumer of a
    group, shaped into per-stream key/entries objects like
    kv_xread. At most MAX_XRANGE_ENTRIES entries per stream; a
    wider stream fails instead of returning a truncated list."""
    reply = client.command(*_op_argv("kv_xreadgroup", args))
    streams = _xread_result(reply)
    for stream in streams:
        if len(stream["entries"]) > MAX_XRANGE_ENTRIES:
            raise ValueError(
                "kv_xreadgroup returns at most %d entries per stream; "
                "narrow the read or pass a count"
                % MAX_XRANGE_ENTRIES
            )
    return streams


# The most pending entries one kv_xpending extended call lists;
# the same bounded-reply cap as the stream range tools.
MAX_XPENDING_ENTRIES = 1000


def _xpending_args(args):
    """Validate a kv_xpending call: (key, group, start, end, count,
    consumer). With no range arguments the call is the summary form
    and start/end/count/consumer are all None. The extended form
    needs start, end and count together — cinder takes no partial
    form — and consumer only with it. `count` is the entries
    listed, 1..MAX_XPENDING_ENTRIES. The bounds validate with the
    same rules as kv_xrange's, so a malformed bound fails here as
    invalid params instead of as a server error."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xpending key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xpending group must be a string")
    start = args.get("start")
    end = args.get("end")
    count = args.get("count")
    consumer = args.get("consumer")
    if start is None and end is None and count is None and consumer is None:
        return key, group, None, None, None, None
    if start is None or end is None or count is None:
        raise ValueError(
            "kv_xpending extended form needs start, end and count together"
        )
    start = _stream_bound(start, "kv_xpending")
    end = _stream_bound(end, "kv_xpending")
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("kv_xpending count must be an integer")
    if count < 1 or count > MAX_XPENDING_ENTRIES:
        raise ValueError(
            "kv_xpending count must be between 1 and %d, got %d"
            % (MAX_XPENDING_ENTRIES, count)
        )
    if consumer is not None and not isinstance(consumer, str):
        raise ValueError("kv_xpending consumer must be a string")
    return key, group, start, end, count, consumer


def _xpending_result(reply, extended):
    """Shape an XPENDING reply. The summary [total, min-id-or-nil,
    max-id-or-nil, [[consumer, count], ...]] becomes an object with
    total, min_id, max_id and a consumers list of consumer/count
    objects. The extended form [[id, consumer, idle-ms,
    deliveries], ...] becomes a list of id/consumer/idle_ms/
    deliveries objects, in ID order."""
    if not extended:
        total, min_id, max_id, counts = reply
        return {
            "total": total,
            "min_id": min_id,
            "max_id": max_id,
            "consumers": [
                {"consumer": consumer, "count": count}
                for consumer, count in counts
            ],
        }
    return [
        {"id": entry_id, "consumer": consumer,
         "idle_ms": idle_ms, "deliveries": deliveries}
        for entry_id, consumer, idle_ms, deliveries in reply or []
    ]


def _call_xpending(client, args):
    """kv_xpending: the summary object for a group's pending list,
    or the extended per-entry list for a range of it."""
    key, group, start, end, count, consumer = _xpending_args(args)
    reply = client.command(*_op_argv("kv_xpending", args))
    return _xpending_result(reply, start is not None)


# The most entry IDs one kv_xack call acknowledges; a wider call
# fails instead of sending a huge ack.
MAX_XACK_IDS = 1000


def _xgroup_create_args(args):
    """Validate a kv_xgroup_create call: (key, group, id,
    mkstream). `key` and `group` must be strings. `id` is the ID
    the group starts at — "$" (only entries added after the group
    is created) by default, "0" from the beginning, or an explicit
    ID validated like kv_xrange's bounds. `mkstream` must be a
    boolean when given."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xgroup_create key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xgroup_create group must be a string")
    id_value = args.get("id", "$")
    if not isinstance(id_value, str):
        raise ValueError("kv_xgroup_create id must be a string")
    if id_value != "$":
        id_value = _stream_bound(id_value, "kv_xgroup_create")
    mkstream = args.get("mkstream", False)
    if not isinstance(mkstream, bool):
        raise ValueError("kv_xgroup_create mkstream must be true or false")
    return key, group, id_value, mkstream


def _call_xgroup_create(client, args):
    """kv_xgroup_create: make a consumer group on a stream,
    answering "OK"."""
    reply = client.command(*_op_argv("kv_xgroup_create", args))
    return reply


def _xack_args(args):
    """Validate a kv_xack call: (key, group, ids). `key` and
    `group` must be strings. `ids` must be a non-empty list of
    entry IDs, at most MAX_XACK_IDS, each validated like
    kv_xpending's bounds — "ms-seq", or a bare millisecond, which
    cinder reads as the first sequence of that millisecond."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xack key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xack group must be a string")
    ids = args.get("ids")
    if not isinstance(ids, list) or not ids:
        raise ValueError("kv_xack ids must be a non-empty list")
    if len(ids) > MAX_XACK_IDS:
        raise ValueError(
            "kv_xack acks at most %d entries; narrow the list"
            % MAX_XACK_IDS
        )
    checked = []
    for id_value in ids:
        checked.append(_stream_bound(id_value, "kv_xack"))
    return key, group, checked


def _call_xack(client, args):
    """kv_xack: drop entries from a group's pending list,
    answering how many were dropped."""
    reply = client.command(*_op_argv("kv_xack", args))
    return reply


# The most entry IDs one kv_xclaim call claims; a wider call
# fails instead of sending a huge claim.
MAX_XCLAIM_IDS = 1000


def _xclaim_args(args):
    """Validate a kv_xclaim call: (key, group, consumer,
    min_idle_ms, ids, idle_ms, time_ms, retrycount, force,
    justid). `key`, `group` and `consumer` must be strings.
    `min_idle_ms` is the milliseconds an entry must have been
    idle since its last delivery, 0 or more. `ids` must be a
    non-empty list of entry IDs, at most MAX_XCLAIM_IDS, each
    validated like kv_xack's — "ms-seq", or a bare millisecond,
    which cinder reads as the first sequence of that millisecond.
    `idle_ms` sets the claimed entries' delivery time that many
    milliseconds ago and `time_ms` an absolute Unix time in
    milliseconds — both 0 or more, and never together, since
    cinder errors when they combine. `retrycount` sets the
    delivery count instead of bumping it, 0 or more. `force` and
    `justid` must be booleans when given."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xclaim key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xclaim group must be a string")
    consumer = _require(args, "consumer")
    if not isinstance(consumer, str):
        raise ValueError("kv_xclaim consumer must be a string")
    min_idle_ms = _require(args, "min_idle_ms")
    if isinstance(min_idle_ms, bool) or not isinstance(min_idle_ms, int):
        raise ValueError("kv_xclaim min_idle_ms must be an integer")
    if min_idle_ms < 0:
        raise ValueError(
            "kv_xclaim min_idle_ms must be 0 or more, got %d" % min_idle_ms
        )
    ids = args.get("ids")
    if not isinstance(ids, list) or not ids:
        raise ValueError("kv_xclaim ids must be a non-empty list")
    if len(ids) > MAX_XCLAIM_IDS:
        raise ValueError(
            "kv_xclaim claims at most %d entries; narrow the list"
            % MAX_XCLAIM_IDS
        )
    checked = []
    for id_value in ids:
        checked.append(_stream_bound(id_value, "kv_xclaim"))
    idle_ms = args.get("idle_ms")
    if idle_ms is not None:
        if isinstance(idle_ms, bool) or not isinstance(idle_ms, int):
            raise ValueError("kv_xclaim idle_ms must be an integer")
        if idle_ms < 0:
            raise ValueError(
                "kv_xclaim idle_ms must be 0 or more, got %d" % idle_ms
            )
    time_ms = args.get("time_ms")
    if time_ms is not None:
        if isinstance(time_ms, bool) or not isinstance(time_ms, int):
            raise ValueError("kv_xclaim time_ms must be an integer")
        if time_ms < 0:
            raise ValueError(
                "kv_xclaim time_ms must be 0 or more, got %d" % time_ms
            )
    if idle_ms is not None and time_ms is not None:
        raise ValueError(
            "kv_xclaim idle_ms and time_ms cannot be used at the same time"
        )
    retrycount = args.get("retrycount")
    if retrycount is not None:
        if isinstance(retrycount, bool) or not isinstance(retrycount, int):
            raise ValueError("kv_xclaim retrycount must be an integer")
        if retrycount < 0:
            raise ValueError(
                "kv_xclaim retrycount must be 0 or more, got %d"
                % retrycount
            )
    force = args.get("force", False)
    if not isinstance(force, bool):
        raise ValueError("kv_xclaim force must be true or false")
    justid = args.get("justid", False)
    if not isinstance(justid, bool):
        raise ValueError("kv_xclaim justid must be true or false")
    return (key, group, consumer, min_idle_ms, checked, idle_ms,
            time_ms, retrycount, force, justid)


def _xclaim_result(reply, justid):
    """Shape an XCLAIM reply. The full form [[id, [field, value,
    ...]], ...] becomes [{"id": ..., "fields": {...}}, ...] in the
    order the IDs were given, like kv_xrange's; JUSTID answers
    only the IDs, as a list of strings. An empty claim is []."""
    if justid:
        return reply or []
    return _xrange_result(reply or [])


def _call_xclaim(client, args):
    """kv_xclaim: claim pending entries of a consumer group for
    another consumer, answering the claimed entries — or only
    their IDs with justid."""
    (key, group, consumer, min_idle_ms, ids, idle_ms, time_ms,
     retrycount, force, justid) = _xclaim_args(args)
    reply = client.command(*_op_argv("kv_xclaim", args))
    return _xclaim_result(reply, justid)


# The most entry IDs one kv_xdel call deletes; a wider call
# fails instead of sending a huge delete.
MAX_XDEL_IDS = 1000


def _xdel_args(args):
    """Validate a kv_xdel call: (key, ids). `key` must be a
    string. `ids` must be a non-empty list of entry IDs, at most
    MAX_XDEL_IDS, each validated like kv_xack's — "ms-seq", a
    bare millisecond (the first sequence of that millisecond),
    "-" (the first ID) or "+" (the last ID). ">" is not a stream
    ID, so it fails here as invalid params instead of as a server
    error, as in Redis."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xdel key must be a string")
    ids = args.get("ids")
    if not isinstance(ids, list) or not ids:
        raise ValueError("kv_xdel ids must be a non-empty list")
    if len(ids) > MAX_XDEL_IDS:
        raise ValueError(
            "kv_xdel deletes at most %d entries; narrow the list"
            % MAX_XDEL_IDS
        )
    checked = []
    for id_value in ids:
        checked.append(_stream_bound(id_value, "kv_xdel"))
    return key, checked


def _call_xdel(client, args):
    """kv_xdel: delete entries from a stream by ID, answering how
    many were deleted. A repeated ID counts once, an ID that is
    not in the stream counts 0, and a missing key deletes nothing
    and answers 0."""
    reply = client.command(*_op_argv("kv_xdel", args))
    return reply


# The most entries one kv_xautoclaim call claims; a wider sweep
# fails instead of asking cinder to build a huge reply.
MAX_XAUTOCLAIM_COUNT = 1000


def _xautoclaim_args(args):
    """Validate a kv_xautoclaim call: (key, group, consumer,
    min_idle_ms, start, count, justid). `key`, `group` and
    `consumer` must be strings. `min_idle_ms` is the
    milliseconds an entry must have been idle since its last
    delivery, 0 or more — an entry is claimed only when it has
    been idle strictly longer than that long. `start` is the
    stream ID the sweep starts at, "0-0" by default, validated
    like kv_xrange's bounds — "ms-seq", a bare millisecond for
    the first sequence of that millisecond, "-" or "+"; ">" is
    not a stream ID, so it fails here as invalid params instead
    of as a server error. `count` is the entries claimed, 1 to
    MAX_XAUTOCLAIM_COUNT when given — omitted, cinder's default
    of 100 applies. `justid` must be a boolean when given."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xautoclaim key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xautoclaim group must be a string")
    consumer = _require(args, "consumer")
    if not isinstance(consumer, str):
        raise ValueError("kv_xautoclaim consumer must be a string")
    min_idle_ms = _require(args, "min_idle_ms")
    if isinstance(min_idle_ms, bool) or not isinstance(min_idle_ms, int):
        raise ValueError("kv_xautoclaim min_idle_ms must be an integer")
    if min_idle_ms < 0:
        raise ValueError(
            "kv_xautoclaim min_idle_ms must be 0 or more, got %d"
            % min_idle_ms
        )
    start = _stream_bound(args.get("start", "0-0"), "kv_xautoclaim")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_xautoclaim count must be an integer")
        if count < 1 or count > MAX_XAUTOCLAIM_COUNT:
            raise ValueError(
                "kv_xautoclaim count must be between 1 and %d, got %d"
                % (MAX_XAUTOCLAIM_COUNT, count)
            )
    justid = args.get("justid", False)
    if not isinstance(justid, bool):
        raise ValueError("kv_xautoclaim justid must be true or false")
    return key, group, consumer, min_idle_ms, start, count, justid


def _xautoclaim_result(reply, justid):
    """Shape an XAUTOCLAIM reply [next-start, claimed, deleted]
    into {"next_start": ..., "claimed": ..., "deleted": [...]}.
    The claimed entries become id/fields objects in ID order,
    like kv_xrange's — or only the IDs with JUSTID — and the
    deleted pending IDs stay a list of strings. An empty sweep
    answers next_start "0-0" with both lists empty."""
    next_start, claimed, deleted = reply
    if justid:
        claimed = claimed or []
    else:
        claimed = _xrange_result(claimed or [])
    return {
        "next_start": next_start,
        "claimed": claimed,
        "deleted": deleted or [],
    }


def _call_xautoclaim(client, args):
    """kv_xautoclaim: sweep a consumer group's pending list from
    `start`, claiming the entries idle longer than
    `min_idle_ms` for another consumer, and dropping the pending
    entries whose stream entry is gone — answering the next
    start, the claimed entries (or only their IDs with justid),
    and the deleted IDs."""
    (key, group, consumer, min_idle_ms, start, count,
     justid) = _xautoclaim_args(args)
    reply = client.command(*_op_argv("kv_xautoclaim", args))
    return _xautoclaim_result(reply, justid)


def _xgroup_setid_args(args):
    """Validate a kv_xgroup_setid call: (key, group, id,
    entries_read). `key` and `group` must be strings. `id` is
    the ID the group moves to — "$" (the top ID at call time)
    by default, "0" from the beginning, or an explicit ID
    validated like kv_xrange's bounds: a bare millisecond is
    the first sequence of that millisecond, "-" the first ID,
    "+" the last. `entries_read` is the group's entries-read
    counter after the move, 0 or more — cinder 0.78.0's
    ENTRIESREAD option, so the next ">" read counts from there
    instead of from the group's old total; omitted, the counter
    is left alone."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xgroup_setid key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xgroup_setid group must be a string")
    id_value = args.get("id", "$")
    if not isinstance(id_value, str):
        raise ValueError("kv_xgroup_setid id must be a string")
    if id_value != "$":
        id_value = _stream_bound(id_value, "kv_xgroup_setid")
    entries_read = args.get("entries_read")
    if entries_read is not None:
        if isinstance(entries_read, bool) or not isinstance(entries_read, int):
            raise ValueError("kv_xgroup_setid entries_read must be an integer")
        if entries_read < 0:
            raise ValueError(
                "kv_xgroup_setid entries_read must be 0 or more, got %d"
                % entries_read
            )
    return key, group, id_value, entries_read


def _call_xgroup_setid(client, args):
    """kv_xgroup_setid: move a consumer group's last-delivered
    ID, answering "OK"."""
    reply = client.command(*_op_argv("kv_xgroup_setid", args))
    return reply


def _xgroup_destroy_args(args):
    """Validate a kv_xgroup_destroy call: (key, group). Both
    must be strings. There is no id: the whole group goes,
    whatever its cursor is."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xgroup_destroy key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xgroup_destroy group must be a string")
    return key, group


def _call_xgroup_destroy(client, args):
    """kv_xgroup_destroy: drop a consumer group from a stream,
    answering 1 when a group was destroyed, 0 when there was no
    such group on the stream."""
    reply = client.command(*_op_argv("kv_xgroup_destroy", args))
    return reply


def _xgroup_delconsumer_args(args):
    """Validate a kv_xgroup_delconsumer call: (key, group,
    consumer). All three must be strings. There is no id: the
    consumer goes, whatever pending entries it holds."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xgroup_delconsumer key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xgroup_delconsumer group must be a string")
    consumer = _require(args, "consumer")
    if not isinstance(consumer, str):
        raise ValueError("kv_xgroup_delconsumer consumer must be a string")
    return key, group, consumer


def _call_xgroup_delconsumer(client, args):
    """kv_xgroup_delconsumer: drop one consumer from a consumer
    group, answering how many pending entries the consumer had
    — 0 when there was no such consumer, or when it held none."""
    reply = client.command(*_op_argv("kv_xgroup_delconsumer", args))
    return reply


def _xgroup_createconsumer_args(args):
    """Validate a kv_xgroup_createconsumer call: (key, group,
    consumer). All three must be strings. There is no id: the
    consumer starts with no pending entries, whatever entries
    the stream holds."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xgroup_createconsumer key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xgroup_createconsumer group must be a string")
    consumer = _require(args, "consumer")
    if not isinstance(consumer, str):
        raise ValueError(
            "kv_xgroup_createconsumer consumer must be a string")
    return key, group, consumer


def _call_xgroup_createconsumer(client, args):
    """kv_xgroup_createconsumer: create a consumer on a consumer
    group before it ever reads, answering 1 when it was created,
    0 when it already existed."""
    reply = client.command(*_op_argv("kv_xgroup_createconsumer", args))
    return reply


def _xinfo_stream_args(args):
    """Validate a kv_xinfo_stream call: (key). The key must be a
    string. There is nothing else to validate: a missing key fails
    at the server, as in real cinder."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xinfo_stream key must be a string")
    return key


def _xinfo_groups_args(args):
    """Validate a kv_xinfo_groups call: (key). The key must be a
    string. A missing key answers an empty list at the server, as
    in real cinder."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xinfo_groups key must be a string")
    return key


def _xinfo_consumers_args(args):
    """Validate a kv_xinfo_consumers call: (key, group). Both must
    be strings. A missing key or group fails with NOGROUP at the
    server, as in real cinder."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xinfo_consumers key must be a string")
    group = _require(args, "group")
    if not isinstance(group, str):
        raise ValueError("kv_xinfo_consumers group must be a string")
    return key, group


XTRIM_REF_MODES = ("keepref", "delref", "acked")


def _xtrim_args(args):
    """Validate a kv_xtrim call: (key, maxlen, minid, approximate,
    ref). `key` must be a string; exactly one of `maxlen` (an
    integer 0 or more) and `minid` (a stream ID bound: "-", "+",
    a bare millisecond, or "ms-seq") must be given — MAXLEN trims
    to at most that many entries, MINID trims every entry below
    the ID; `approximate` must be a boolean when given and sends
    "~" before the threshold; `ref`, when given, must be
    "keepref", "delref" or "acked" (any case) and says what
    happens to entries still pending in a consumer group —
    keepref (the default) leaves them pending, delref drops them
    from every pending list as they go, acked trims only entries
    no group still holds pending, stopping at the first pending
    one. A bad threshold or ref fails here as invalid params
    instead of as a server error."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_xtrim key must be a string")
    maxlen = args.get("maxlen")
    minid = args.get("minid")
    if (maxlen is None) == (minid is None):
        raise ValueError(
            "kv_xtrim takes exactly one of maxlen and minid")
    if maxlen is not None:
        if isinstance(maxlen, bool) or not isinstance(maxlen, int):
            raise ValueError("kv_xtrim maxlen must be an integer")
        if maxlen < 0:
            raise ValueError(
                "kv_xtrim maxlen must be 0 or more, got %d" % maxlen
            )
    else:
        minid = _stream_bound(minid, "kv_xtrim")
    approximate = args.get("approximate", False)
    if not isinstance(approximate, bool):
        raise ValueError("kv_xtrim approximate must be true or false")
    ref = args.get("ref")
    if ref is not None:
        if not isinstance(ref, str):
            raise ValueError("kv_xtrim ref must be a string")
        if ref.lower() not in XTRIM_REF_MODES:
            raise ValueError(
                "kv_xtrim ref must be keepref, delref or acked")
        ref = ref.lower()
    return key, maxlen, minid, approximate, ref


def _xinfo_entry(entry):
    """Shape one XINFO STREAM first/last entry [id, [field, value,
    ...]] into {"id": ..., "fields": {...}}, or None for a nil
    entry — an empty stream reports both ends as nil, as in real
    cinder. A field named twice keeps only its last value in the
    object, as in _xrange_result."""
    if entry is None:
        return None
    entry_id, flat = entry
    return {
        "id": entry_id,
        "fields": {flat[i]: flat[i + 1] for i in range(0, len(flat), 2)},
    }


def _xinfo_stream_result(reply):
    """Shape a flat XINFO STREAM reply [length, n,
    last-generated-id, id, max-deleted-entry-id, id,
    entries-added, n, groups, n, first-entry, entry-or-nil,
    last-entry, entry-or-nil] into the stream-info object. The
    keys come back as bulk strings, so the flat list is zipped
    into a dict first."""
    flat = dict(zip(reply[0::2], reply[1::2]))
    return {
        "length": flat["length"],
        "last_generated_id": flat["last-generated-id"],
        "max_deleted_entry_id": flat["max-deleted-entry-id"],
        "entries_added": flat["entries-added"],
        "groups": flat["groups"],
        "first_entry": _xinfo_entry(flat["first-entry"]),
        "last_entry": _xinfo_entry(flat["last-entry"]),
    }


def _xinfo_groups_result(reply):
    """Shape an XINFO GROUPS reply [[name, ..., consumers, n,
    pending, n, last-delivered-id, id, entries-read, n-or-nil],
    ...] into a list of group objects, in creation order.
    entries-read stays None for a group that has never read, as
    in real cinder."""
    groups = []
    for flat_list in reply or []:
        flat = dict(zip(flat_list[0::2], flat_list[1::2]))
        groups.append({
            "name": flat["name"],
            "consumers": flat["consumers"],
            "pending": flat["pending"],
            "last_delivered_id": flat["last-delivered-id"],
            "entries_read": flat["entries-read"],
        })
    return groups


def _xinfo_consumers_result(reply):
    """Shape an XINFO CONSUMERS reply [[name, ..., pending, n,
    idle, ms, inactive, ms], ...] into a list of consumer
    objects, in the order the consumers first read (or were
    created). idle is the ms since the consumer last attempted
    to interact, inactive the ms since it last successfully
    read."""
    consumers = []
    for flat_list in reply or []:
        flat = dict(zip(flat_list[0::2], flat_list[1::2]))
        consumers.append({
            "name": flat["name"],
            "pending": flat["pending"],
            "idle_ms": flat["idle"],
            "inactive_ms": flat["inactive"],
        })
    return consumers


def _call_xinfo_stream(client, args):
    """kv_xinfo_stream: the stream at a glance — length, top ID,
    highest trimmed ID, entries ever added, group count, and its
    first and last entries (null when it is empty)."""
    reply = client.command(*_op_argv("kv_xinfo_stream", args))
    return _xinfo_stream_result(reply)


def _call_xinfo_groups(client, args):
    """kv_xinfo_groups: one object per consumer group on the
    stream, in creation order — an empty list for a missing
    key."""
    reply = client.command(*_op_argv("kv_xinfo_groups", args))
    return _xinfo_groups_result(reply)


def _call_xinfo_consumers(client, args):
    """kv_xinfo_consumers: one object per consumer of the group,
    in first-read order, with pending counts and idle/inactive
    times in milliseconds."""
    reply = client.command(*_op_argv("kv_xinfo_consumers", args))
    return _xinfo_consumers_result(reply)


# The most members one kv_zrange call returns; a wider range fails
# instead of dumping a huge sorted set into one tool result.
MAX_ZRANGE_MEMBERS = 1000


def _format_score(score):
    """One ZADD score as a RESP argument. Ints and floats both go
    through; repr round-trips a float exactly, and prints "inf" /
    "-inf" for infinities, which cinder's score parser accepts.
    NaN is rejected — cinder rejects it too — as is anything that
    is not a number."""
    if isinstance(score, bool) or not isinstance(score, (int, float)):
        raise ValueError("kv_zadd scores must be numbers")
    if isinstance(score, float) and score != score:
        raise ValueError("kv_zadd scores must not be NaN")
    return repr(score)


def _set_options(args):
    """The SET option flags for a kv_set call, as argv tokens in
    cinder's order (NX | XX, before EX | PX). Each flag must be a
    boolean when present. NX and XX cannot be combined: cinder
    answers a combined call with nil instead of an error, which
    would silently do nothing, so the combination fails here as
    invalid params instead, as kv_zadd does for its flags."""
    opts = []
    for name in ("nx", "xx"):
        value = args.get(name, False)
        if not isinstance(value, bool):
            raise ValueError("kv_set %s must be true or false" % name)
        if value:
            opts.append(name.upper())
    if args.get("nx", False) and args.get("xx", False):
        raise ValueError("kv_set nx and xx cannot be used together")
    return opts


def _zadd_options(args):
    """The ZADD option flags for a kv_zadd call, as argv tokens in
    cinder's order (NX | XX | GT | LT | CH | INCR, after the key and
    before the first score). Each flag must be a boolean when
    present. The combinations cinder rejects — NX with XX, GT or LT
    with NX, GT with LT — fail here as invalid params instead of as
    a server error, and INCR needs exactly one member, as in Redis.
    CH is ignored when INCR is set: cinder's INCR reply is the new
    score either way."""
    flags = {}
    opts = []
    for name in ("nx", "xx", "gt", "lt", "ch", "incr"):
        value = args.get(name, False)
        if not isinstance(value, bool):
            raise ValueError("kv_zadd %s must be true or false" % name)
        flags[name] = value
        if value:
            opts.append(name.upper())
    if flags["nx"] and flags["xx"]:
        raise ValueError("kv_zadd nx and xx cannot be used together")
    if flags["gt"] and flags["lt"]:
        raise ValueError("kv_zadd gt and lt cannot be used together")
    if flags["nx"] and (flags["gt"] or flags["lt"]):
        raise ValueError("kv_zadd nx cannot be used with gt or lt")
    if flags["incr"]:
        members = args.get("members")
        if isinstance(members, dict) and len(members) != 1:
            raise ValueError("kv_zadd incr takes exactly one member")
    return opts


def _zadd_member_args(args):
    """The score/member pairs for a ZADD, as a flat argv list.
    `members` must be a non-empty object of string member names to
    numeric scores; anything else fails the call instead of sending
    a half-formed ZADD. Pairs are sent in sorted member order so the
    argv is deterministic."""
    members = args.get("members")
    if not isinstance(members, dict) or not members:
        raise ValueError("kv_zadd members must be a non-empty object")
    argv = []
    for member in sorted(members):
        if not isinstance(member, str):
            raise ValueError(
                "kv_zadd members must map string member names to scores"
            )
        argv += [_format_score(members[member]), member]
    return argv


def _zrem_member_args(args):
    """The member names for a ZREM, as an argv list. `members` must
    be a non-empty list of strings; anything else fails the call
    instead of sending a half-formed ZREM."""
    members = args.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError("kv_zrem members must be a non-empty list")
    for member in members:
        if not isinstance(member, str):
            raise ValueError("kv_zrem members must be strings")
    return list(members)


def _zincrby_args(args):
    """Validate a kv_zincrby call: (key, increment, member). The
    increment must be a number (NaN is rejected — cinder rejects
    it too); it is formatted with repr so a float round-trips
    exactly, like a ZADD score."""
    key = _require(args, "key")
    increment = _require(args, "increment")
    member = _require(args, "member")
    if isinstance(increment, bool) or not isinstance(increment, (int, float)):
        raise ValueError("kv_zincrby increment must be a number")
    if isinstance(increment, float) and increment != increment:
        raise ValueError("kv_zincrby increment must not be NaN")
    return key, repr(increment), member


def _zrange_args(args, tool="kv_zrange"):
    """Validate a kv_zrange call: (key, start, stop, withscores, rev).
    start defaults to 0 and stop to -1, as in Redis; withscores and
    rev default to false. Bad types fail the call instead of sending
    a half-formed ZRANGE. `tool` names the tool in the error
    messages, so kv_zrevrange shares this validator."""
    key = _require(args, "key")
    start = args.get("start", 0)
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError("%s start must be an integer" % tool)
    stop = args.get("stop", -1)
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError("%s stop must be an integer" % tool)
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("%s withscores must be true or false" % tool)
    rev = args.get("rev", False)
    if not isinstance(rev, bool):
        raise ValueError("%s rev must be true or false" % tool)
    return key, start, stop, withscores, rev


def _zrevrange_args(args):
    """Validate a kv_zrevrange call: (key, start, stop, withscores).
    The same bounds as kv_zrange, without rev — the tool always
    reads highest score first. A stray rev argument is read and
    checked like any other, then ignored, as with any extra
    argument this server does not use."""
    key, start, stop, withscores, _rev = _zrange_args(
        args, "kv_zrevrange")
    return key, start, stop, withscores


def _zrange_window(start, stop, length):
    """How many members a [start, stop] range covers in a sorted set
    of `length` members, resolving negative indices the way Redis
    does: -1 is the last member. Returns 0 for an empty range."""
    if start < 0:
        start += length
    if stop < 0:
        stop += length
    if start < 0:
        start = 0
    if stop >= length:
        stop = length - 1
    if start > stop or start >= length:
        return 0
    return stop - start + 1


def _check_zrange_window(client, args, tool="kv_zrange"):
    """Fail a kv_zrange call whose range would return more than
    MAX_ZRANGE_MEMBERS members. A range with a negative bound needs
    the set's size first, so it reads ZCARD; a range both ends of
    which are non-negative is checked without a round trip. A missing
    key has size 0, so the check passes and the range returns [].
    `tool` names the tool in the error message, so kv_zrevrange
    shares this check."""
    key, start, stop, _, _ = _zrange_args(args, tool)
    if start >= 0 and stop >= 0:
        window = stop - start + 1
    else:
        window = _zrange_window(start, stop, client.command("ZCARD", key) or 0)
    if window > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the range"
            % (tool, MAX_ZRANGE_MEMBERS)
        )


def _zrange_result(flat, withscores):
    """Shape a flat ZRANGE reply into the tool's return value: a list
    of member names, or with withscores a list of {"member": ...,
    "score": ...} objects, the scores parsed as numbers. A missing
    key replies as an empty list, which becomes []."""
    flat = flat or []
    if not withscores:
        return list(flat)
    return [
        {"member": flat[i], "score": float(flat[i + 1])}
        for i in range(0, len(flat), 2)
    ]


def _call_zadd(client, args):
    """kv_zadd: plain form returns the number of newly added members
    (or added+updated with ch); with incr=true it returns the new
    score of the single member as a number, or null when the
    conditions rejected the update."""
    reply = client.command(*_op_argv("kv_zadd", args))
    if args.get("incr", False):
        return None if reply is None else float(reply)
    return reply


def _call_zscore(client, args):
    """kv_zscore: the member's score as a number, or null when the
    key or the member does not exist (cinder replies nil)."""
    reply = client.command(*_op_argv("kv_zscore", args))
    return None if reply is None else float(reply)


def _geopos_result(reply):
    """Shape a GEOPOS reply into the tool's return value: one
    {"longitude": ..., "latitude": ...} object per member, in
    request order, or null for a member that is not in the set —
    and for a member whose score does not decode as a geohash
    (cinder replies with a null array for those)."""
    positions = []
    for pair in (reply or []):
        if pair is None:
            positions.append(None)
        else:
            positions.append({
                "longitude": float(pair[0]),
                "latitude": float(pair[1]),
            })
    return positions


def _call_geodist(client, args):
    """kv_geodist: the distance as a number in the requested unit,
    or null when the key or either member does not exist (cinder
    replies nil). Cinder answers with four decimals, so the number
    carries that rounding."""
    reply = client.command(*_op_argv("kv_geodist", args))
    return None if reply is None else float(reply)


def _call_geopos(client, args):
    """kv_geopos: the members' positions in request order, with
    null for a member that is not in the set."""
    return _geopos_result(client.command(*_op_argv("kv_geopos", args)))


def _call_geohash(client, args):
    """kv_geohash: the members' geohash strings in request order,
    with null for a member that is not in the set."""
    return list(client.command(*_op_argv("kv_geohash", args)) or [])


def _geosearch_result(reply, options, tool):
    """Shape a GEOSEARCH / GEORADIUS reply into the tool's return
    value: member names in distance order, or one object per hit
    when any WITH* option was given — {"member": ...} plus
    "distance" (a number in the shape's unit), "hash" (the 52-bit
    geohash score as an integer) and "coord" ({"longitude": ...,
    "latitude": ...}) for the options requested, in that order.
    Cinder answers the distance as a "%.4f" bulk string and the
    coordinates as bulk strings, the hash as an integer. A search
    wider than MAX_GEOSEARCH_MEMBERS fails instead of returning a
    truncated list."""
    _sort_desc, _count, _any, withdist, withhash, withcoord = options
    hits = reply or []
    if len(hits) > MAX_GEOSEARCH_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the search or "
            "add a count" % (tool, MAX_GEOSEARCH_MEMBERS))
    if not (withdist or withhash or withcoord):
        return list(hits)
    shaped = []
    for hit in hits:
        # A hit is [member, distance?, hash?, [lon, lat]?] in that
        # order — the distance, then the hash, then the
        # coordinates, as in Redis.
        item = {"member": hit[0]}
        index = 1
        if withdist:
            item["distance"] = float(hit[index])
            index += 1
        if withhash:
            item["hash"] = hit[index]
            index += 1
        if withcoord:
            item["coord"] = {
                "longitude": float(hit[index][0]),
                "latitude": float(hit[index][1]),
            }
        shaped.append(item)
    return shaped


def _call_geosearch(client, args):
    """kv_geosearch: the members inside the shape, nearest-first
    by default, or one object per hit with the WITH* fields."""
    options = _geosearch_args(args)[3]
    return _geosearch_result(
        client.command(*_op_argv("kv_geosearch", args)), options,
        "kv_geosearch")


def _call_geosearchstore(client, args):
    """kv_geosearchstore: the number of hits stored at the
    destination (cinder answers an integer then, not a member
    list)."""
    return client.command(*_op_argv("kv_geosearchstore", args))


def _call_georadius(client, args, name):
    """kv_georadius / kv_georadiusbymember (and the _ro read-only
    variants): the members inside the circle, or the number stored
    when STORE / STOREDIST was given (cinder answers an integer
    then, not a member list). The _ro variants never store —
    _georadius_args rejects store / storedist for them — so they
    always return the shaped member list."""
    read_only = name.endswith("_ro")
    _key, _centre, _radius, _unit, options, store = _georadius_args(
        args, name,
        name in ("kv_georadiusbymember", "kv_georadiusbymember_ro"),
        read_only=read_only)
    reply = client.command(*_op_argv(name, args))
    if store is not None:
        return reply
    return _geosearch_result(reply, options, name)


def _zmscore_result(reply):
    """Shape a ZMSCORE reply into the tool's return value: one score
    per member, in request order, as a number, or null for a member
    that is not in the set (cinder replies nil for those, and for
    every member when the key does not exist)."""
    return [None if score is None else float(score) for score in (reply or [])]


def _call_zmscore(client, args):
    """kv_zmscore: the scores of several members at once, in request
    order, with null for a member that is not in the set."""
    return _zmscore_result(client.command(*_op_argv("kv_zmscore", args)))


# The most keys one kv_zunion call reads; a wider call fails
# instead of sending a half-formed ZUNION with a huge argv.
MAX_ZUNION_KEYS = 1000


def _zunion_args(args):
    """Validate a kv_zunion call: (keys, withscores). `keys` must
    be a non-empty list of string key names, at most
    MAX_ZUNION_KEYS; `withscores` must be a boolean. Anything else
    fails the call instead of sending a half-formed ZUNION."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_zunion keys must be a non-empty list")
    if len(keys) > MAX_ZUNION_KEYS:
        raise ValueError(
            "kv_zunion reads at most %d keys; narrow the list"
            % MAX_ZUNION_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_zunion keys must be strings")
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("kv_zunion withscores must be true or false")
    return list(keys), withscores


def _zunion_result(flat, withscores):
    """Shape a flat ZUNION reply into the tool's return value, a
    list of member names in score order, or with withscores a list
    of {"member": ..., "score": ...} objects, and fail when the
    union holds more than MAX_ZRANGE_MEMBERS members — cinder has
    no LIMIT for ZUNION, so the reply is checked after the fact
    instead of asking for one member too many, as kv_zrangebyscore
    does. The caller must union fewer or smaller sets instead of
    getting a silently truncated list."""
    members = _zrange_result(flat, withscores)
    if len(members) > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "kv_zunion returns at most %d members; the union is larger"
            % MAX_ZRANGE_MEMBERS
        )
    return members


def _call_zunion(client, args):
    """kv_zunion: the union of several sorted sets, a member in
    several sets appearing once with the sum of its scores, lowest
    score first. A missing key counts as an empty set, as in
    cinder. The call is read-only: the sets are untouched, so the
    audit treats it as a read op."""
    return _zunion_result(
        client.command(*_op_argv("kv_zunion", args)) or [],
        _zunion_args(args)[1],
    )


# The most keys one kv_zinter call reads; a wider call fails
# instead of sending a half-formed ZINTER with a huge argv.
MAX_ZINTER_KEYS = 1000

# How a member's scores combine across the sets: the default,
# "sum", adds the weighted scores; "min" and "max" take the
# smallest and largest. Cinder spells them uppercase on the wire.
ZINTER_AGGREGATES = ("sum", "min", "max")


def _zinter_args(args):
    """Validate a kv_zinter call: (keys, weights, aggregate,
    withscores). `keys` must be a non-empty list of string key
    names, at most MAX_ZINTER_KEYS; `weights`, when given, must be
    a list of numbers, one per key (NaN is rejected — cinder
    rejects it too); `aggregate`, when given, must be "sum", "min"
    or "max" (any case); `withscores` must be a boolean. Anything
    else fails the call instead of sending a half-formed ZINTER.
    Weights and aggregate default to None, meaning the tool sends
    neither option and cinder weights every set by 1 and sums."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_zinter keys must be a non-empty list")
    if len(keys) > MAX_ZINTER_KEYS:
        raise ValueError(
            "kv_zinter reads at most %d keys; narrow the list"
            % MAX_ZINTER_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_zinter keys must be strings")
    weights = args.get("weights")
    if weights is not None:
        if not isinstance(weights, list):
            raise ValueError("kv_zinter weights must be a list")
        if len(weights) != len(keys):
            raise ValueError(
                "kv_zinter weights must have one weight per key"
            )
        for weight in weights:
            if isinstance(weight, bool) or not isinstance(
                    weight, (int, float)):
                raise ValueError(
                    "kv_zinter weights must be numbers")
            if isinstance(weight, float) and weight != weight:
                raise ValueError(
                    "kv_zinter weights must not be NaN")
    aggregate = args.get("aggregate")
    if aggregate is not None:
        if not isinstance(aggregate, str):
            raise ValueError("kv_zinter aggregate must be a string")
        if aggregate.lower() not in ZINTER_AGGREGATES:
            raise ValueError(
                "kv_zinter aggregate must be sum, min or max")
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("kv_zinter withscores must be true or false")
    return list(keys), weights, aggregate, withscores


def _zinter_result(flat, withscores):
    """Shape a flat ZINTER reply into the tool's return value, a
    list of member names in score order, or with withscores a list
    of {"member": ..., "score": ...} objects, and fail when the
    intersection holds more than MAX_ZRANGE_MEMBERS members —
    cinder has no LIMIT for ZINTER, so the reply is checked after
    the fact instead of asking for one member too many, as
    kv_zrangebyscore does. The caller must intersect fewer or
    smaller sets instead of getting a silently truncated list."""
    members = _zrange_result(flat, withscores)
    if len(members) > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "kv_zinter returns at most %d members; the intersection "
            "is larger" % MAX_ZRANGE_MEMBERS
        )
    return members


def _call_zinter(client, args):
    """kv_zinter: the intersection of several sorted sets, a
    member appearing once only when it is in every set, with its
    weighted scores combined by the aggregate, lowest score first.
    A missing key counts as an empty set, so an intersection with
    one is empty, as in cinder. The call is read-only: the sets
    are untouched, so the audit treats it as a read op."""
    return _zinter_result(
        client.command(*_op_argv("kv_zinter", args)) or [],
        _zinter_args(args)[3],
    )


# The most keys one kv_zintercard call reads; a wider call
# fails instead of sending a half-formed ZINTERCARD.
MAX_ZINTERCARD_KEYS = 1000


def _zintercard_args(args):
    """Validate a kv_zintercard call: (keys, limit). `keys` must
    be a non-empty list of string key names, at most
    MAX_ZINTERCARD_KEYS; `limit` is optional: without it (or 0)
    the whole intersection is counted, with a positive limit
    counting stops as soon as the cardinality reaches it. A
    negative limit is an error in cinder ("LIMIT can't be
    negative"), so it fails here as invalid params instead of
    as a server error."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_zintercard keys must be a non-empty list")
    if len(keys) > MAX_ZINTERCARD_KEYS:
        raise ValueError(
            "kv_zintercard reads at most %d keys; narrow the list"
            % MAX_ZINTERCARD_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_zintercard keys must be strings")
    limit = args.get("limit")
    if limit is not None:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError("kv_zintercard limit must be an integer")
        if limit < 0:
            raise ValueError("kv_zintercard limit must be 0 or more")
    return list(keys), limit


def _call_zintercard(client, args):
    """kv_zintercard: the cardinality of the intersection of
    several sorted sets, without returning the members; scores
    play no part. A missing key counts as an empty set, so an
    intersection with any missing key counts 0 and a single key
    counts the whole set, as in cinder. With a positive `limit`
    the count stops at the limit, so a result equal to it means
    at least that many. The call is read-only: the sorted sets
    are untouched, so the audit treats it as a read op."""
    return client.command(*_op_argv("kv_zintercard", args))


# The most keys one kv_zdiff call reads; a wider call fails
# instead of sending a half-formed ZDIFF with a huge argv.
MAX_ZDIFF_KEYS = 1000


def _zdiff_args(args):
    """Validate a kv_zdiff call: (keys, withscores). `keys` must
    be a non-empty list of string key names, at most
    MAX_ZDIFF_KEYS; `withscores` must be a boolean. Anything else
    fails the call instead of sending a half-formed ZDIFF."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_zdiff keys must be a non-empty list")
    if len(keys) > MAX_ZDIFF_KEYS:
        raise ValueError(
            "kv_zdiff reads at most %d keys; narrow the list"
            % MAX_ZDIFF_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_zdiff keys must be strings")
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("kv_zdiff withscores must be true or false")
    return list(keys), withscores


def _zdiff_result(flat, withscores):
    """Shape a flat ZDIFF reply into the tool's return value, a
    list of member names in the first set's score order, or with
    withscores a list of {"member": ..., "score": ...} objects,
    and fail when the difference holds more than
    MAX_ZRANGE_MEMBERS members — cinder has no LIMIT for ZDIFF,
    so the reply is checked after the fact instead of asking for
    one member too many, as kv_zrangebyscore does. The caller
    must diff fewer or smaller sets instead of getting a silently
    truncated list."""
    members = _zrange_result(flat, withscores)
    if len(members) > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "kv_zdiff returns at most %d members; the difference "
            "is larger" % MAX_ZRANGE_MEMBERS
        )
    return members


def _call_zdiff(client, args):
    """kv_zdiff: the members of the first sorted set that are in
    none of the other sets, once each, in the first set's score
    order with the first set's scores. A missing key counts as an
    empty set, so a difference against only missing keys is the
    whole first set and a missing first key diffs to nothing, as
    in cinder. The call is read-only: the sets are untouched, so
    the audit treats it as a read op."""
    return _zdiff_result(
        client.command(*_op_argv("kv_zdiff", args)) or [],
        _zdiff_args(args)[1],
    )


# The most keys one kv_zunionstore / kv_zinterstore / kv_zdiffstore
# call reads; a wider call fails instead of sending a half-formed
# STORE command with a huge argv.
MAX_ZSTORE_KEYS = 1000


def _zstore_args(args, name, with_options):
    """Validate a kv_zunionstore / kv_zinterstore / kv_zdiffstore
    call: (destination, keys, weights, aggregate). `destination`
    must be a string and `keys` a non-empty list of string key
    names, at most MAX_ZSTORE_KEYS; `weights`, when given, must be
    a list of numbers, one per key (NaN is rejected — cinder
    rejects it too); `aggregate`, when given, must be "sum", "min"
    or "max" (any case). Anything else fails the call instead of
    sending a half-formed STORE command. Weights and aggregate
    default to None, meaning the tool sends neither option and
    cinder weights every set by 1 and sums. kv_zdiffstore takes
    neither option — cinder's ZDIFFSTORE has none, the scores come
    from the first set — so passing either fails the call instead
    of being silently ignored."""
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("%s destination must be a string" % name)
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("%s keys must be a non-empty list" % name)
    if len(keys) > MAX_ZSTORE_KEYS:
        raise ValueError(
            "%s reads at most %d keys; narrow the list"
            % (name, MAX_ZSTORE_KEYS)
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("%s keys must be strings" % name)
    weights = args.get("weights")
    if weights is not None:
        if not isinstance(weights, list):
            raise ValueError("%s weights must be a list" % name)
        if len(weights) != len(keys):
            raise ValueError(
                "%s weights must have one weight per key" % name
            )
        for weight in weights:
            if isinstance(weight, bool) or not isinstance(
                    weight, (int, float)):
                raise ValueError(
                    "%s weights must be numbers" % name)
            if isinstance(weight, float) and weight != weight:
                raise ValueError(
                    "%s weights must not be NaN" % name)
    aggregate = args.get("aggregate")
    if aggregate is not None:
        if not isinstance(aggregate, str):
            raise ValueError("%s aggregate must be a string" % name)
        if aggregate.lower() not in ZINTER_AGGREGATES:
            raise ValueError(
                "%s aggregate must be sum, min or max" % name)
    if not with_options and (weights is not None
                             or aggregate is not None):
        raise ValueError(
            "%s takes no weights or aggregate: cinder's ZDIFFSTORE "
            "has no options" % name
        )
    return destination, list(keys), weights, aggregate


def _call_zunionstore(client, args):
    """kv_zunionstore: store the union of several sorted sets at
    the destination and return the number of members stored
    (cinder answers an integer, not a member list). The destination
    is overwritten whatever it held and its TTL is cleared, an
    empty result deletes it instead, and it may itself be one of
    the inputs, since the union is computed before it is touched.
    The call writes, so the audit treats it as a write op."""
    return client.command(*_op_argv("kv_zunionstore", args))


def _call_zinterstore(client, args):
    """kv_zinterstore: store the intersection of several sorted
    sets at the destination and return the number of members
    stored (cinder answers an integer, not a member list). The
    destination is overwritten whatever it held and its TTL is
    cleared, an empty result deletes it instead, and it may
    itself be one of the inputs, since the intersection is
    computed before it is touched. The call writes, so the audit
    treats it as a write op."""
    return client.command(*_op_argv("kv_zinterstore", args))


def _call_zdiffstore(client, args):
    """kv_zdiffstore: store the difference of several sorted sets
    at the destination and return the number of members stored
    (cinder answers an integer, not a member list). The
    destination is overwritten whatever it held and its TTL is
    cleared, an empty result deletes it instead, and it may
    itself be one of the inputs, since the difference is computed
    before it is touched. The call writes, so the audit treats it
    as a write op."""
    return client.command(*_op_argv("kv_zdiffstore", args))


# The most keys one kv_pfcount call reads; a wider call fails
# instead of sending a half-formed PFCOUNT with a huge argv.
MAX_PFCOUNT_KEYS = 1000

# The most sources one kv_pfmerge call merges; a wider call fails
# instead of sending a half-formed PFMERGE with a huge argv.
MAX_PFMERGE_SOURCES = 1000


def _pfadd_args(args):
    """Validate a kv_pfadd call: (key, elements). `key` must be a
    string and `elements` a non-empty list of strings; anything
    else fails the call instead of sending a half-formed PFADD.
    There is no cap on the elements, as with kv_sadd: the reply
    is one integer either way, so a long element list costs
    cinder one pass and the caller one number."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_pfadd key must be a string")
    elements = args.get("elements")
    if not isinstance(elements, list) or not elements:
        raise ValueError("kv_pfadd elements must be a non-empty list")
    for element in elements:
        if not isinstance(element, str):
            raise ValueError("kv_pfadd elements must be strings")
    return key, list(elements)


def _pfcount_keys_args(args):
    """Validate a kv_pfcount call: the key names, as an argv list.
    `keys` must be a non-empty list of strings, at most
    MAX_PFCOUNT_KEYS; anything else fails the call instead of
    sending a half-formed PFCOUNT."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_pfcount keys must be a non-empty list")
    if len(keys) > MAX_PFCOUNT_KEYS:
        raise ValueError(
            "kv_pfcount reads at most %d keys; narrow the list"
            % MAX_PFCOUNT_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_pfcount keys must be strings")
    return list(keys)


def _pfmerge_args(args):
    """Validate a kv_pfmerge call: (destination, sources).
    `destination` must be a string and `sources` a non-empty list
    of strings, at most MAX_PFMERGE_SOURCES; anything else fails
    the call instead of sending a half-formed PFMERGE."""
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("kv_pfmerge destination must be a string")
    sources = args.get("sources")
    if not isinstance(sources, list) or not sources:
        raise ValueError("kv_pfmerge sources must be a non-empty list")
    if len(sources) > MAX_PFMERGE_SOURCES:
        raise ValueError(
            "kv_pfmerge merges at most %d sources; narrow the list"
            % MAX_PFMERGE_SOURCES
        )
    for source in sources:
        if not isinstance(source, str):
            raise ValueError("kv_pfmerge sources must be strings")
    return destination, list(sources)


# Longitude and latitude bounds for GEOADD, as in Redis: longitude
# is -180 to 180, latitude -85.05112878 to 85.05112878 — the
# Mercator limit, not -90 to 90.
GEO_LON_MIN = -180.0
GEO_LON_MAX = 180.0
GEO_LAT_MIN = -85.05112878
GEO_LAT_MAX = 85.05112878

# The units kv_geodist accepts, as in Redis.
GEO_UNITS = ("m", "km", "ft", "mi")

# The most members one kv_geopos / kv_geohash call reads; a wider
# call fails instead of sending a half-formed GEOPOS with a huge
# argv.
MAX_GEO_MEMBERS = 1000


def _geo_coordinate(value, name, tool="kv_geoadd"):
    """One GEOADD coordinate as a number: finite, in range, and not
    a boolean (True is an int in Python, but it is not a
    coordinate). Anything else fails the call instead of sending a
    half-formed GEOADD. The same ranges bound the FROMLONLAT /
    GEORADIUS centre coordinates, so the search tools pass their
    own name for the error message."""
    low, high = (GEO_LON_MIN, GEO_LON_MAX) if name == "longitude" \
        else (GEO_LAT_MIN, GEO_LAT_MAX)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("%s %s must be a number" % (tool, name))
    if not math.isfinite(value):
        raise ValueError("%s %s must be finite" % (tool, name))
    if value < low or value > high:
        raise ValueError(
            "%s %s must be between %s and %s, got %r"
            % (tool, name, low, high, value)
        )
    return value


def _geoadd_options(args):
    """The GEOADD option flags for a kv_geoadd call, as argv tokens
    in cinder's order (NX | XX | CH, after the key and before the
    first longitude). Each flag must be a boolean when present. NX
    and XX are mutually exclusive, as in Redis, and fail here as
    invalid params instead of as a server error. CH only changes
    what the reply counts, so it composes with either."""
    opts = []
    nx = args.get("nx", False)
    xx = args.get("xx", False)
    ch = args.get("ch", False)
    for name, value in (("nx", nx), ("xx", xx), ("ch", ch)):
        if not isinstance(value, bool):
            raise ValueError(
                "kv_geoadd %s must be true or false" % name)
    if nx and xx:
        raise ValueError("kv_geoadd nx and xx cannot be used together")
    if nx:
        opts.append("NX")
    if xx:
        opts.append("XX")
    if ch:
        opts.append("CH")
    return opts


def _geoadd_args(args):
    """Validate a kv_geoadd call: (key, [(member, lon, lat), ...]).
    `members` must be a non-empty object mapping member names to
    [longitude, latitude] pairs; anything else fails the call
    instead of sending a half-formed GEOADD. The triples come back
    in the object's order, which is the order cinder adds them —
    and cinder checks every coordinate before applying any of
    them, so a bad one fails the whole call with nothing written."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_geoadd key must be a string")
    members = args.get("members")
    if not isinstance(members, dict) or not members:
        raise ValueError("kv_geoadd members must be a non-empty object")
    triples = []
    for member, pair in members.items():
        if not isinstance(member, str):
            raise ValueError("kv_geoadd members must be strings")
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValueError(
                "kv_geoadd member %r must be a [longitude, latitude] "
                "pair" % (member,)
            )
        longitude = _geo_coordinate(pair[0], "longitude")
        latitude = _geo_coordinate(pair[1], "latitude")
        triples.append((member, longitude, latitude))
    return key, triples


def _geodist_args(args):
    """Validate a kv_geodist call: (key, member1, member2, unit).
    `unit` defaults to "m" and must be one of "m", "km", "ft",
    "mi" in any case; anything else fails the call instead of
    sending a half-formed GEODIST."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_geodist key must be a string")
    member1 = _require(args, "member1")
    if not isinstance(member1, str):
        raise ValueError("kv_geodist member1 must be a string")
    member2 = _require(args, "member2")
    if not isinstance(member2, str):
        raise ValueError("kv_geodist member2 must be a string")
    unit = args.get("unit", "m")
    if not isinstance(unit, str) or unit.lower() not in GEO_UNITS:
        raise ValueError(
            "kv_geodist unit must be one of %s, got %r"
            % (", ".join(GEO_UNITS), unit)
        )
    return key, member1, member2, unit.lower()


def _geo_members_args(args, name):
    """Validate a kv_geopos / kv_geohash call: the member names.
    `members` must be a non-empty list of strings, at most
    MAX_GEO_MEMBERS; anything else fails the call instead of
    sending a half-formed GEOPOS or GEOHASH."""
    members = args.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError("%s members must be a non-empty list" % name)
    if len(members) > MAX_GEO_MEMBERS:
        raise ValueError(
            "%s reads at most %d members; narrow the list"
            % (name, MAX_GEO_MEMBERS)
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError("%s members must be strings" % name)
    return list(members)


# The most members one kv_geosearch / kv_georadius /
# kv_georadiusbymember call returns; a wider search fails instead
# of returning a truncated list, as the other range tools do.
MAX_GEOSEARCH_MEMBERS = 1000


def _geo_search_number(value, name, tool):
    """One GEOSEARCH / GEORADIUS radius, width or height: a finite
    number, 0 or more, and not a boolean. Cinder accepts 0 (an
    empty shape) and rejects a negative one, so the tool does the
    same instead of sending a half-formed search."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("%s %s must be a number" % (tool, name))
    if not math.isfinite(value):
        raise ValueError("%s %s must be finite" % (tool, name))
    if value < 0:
        raise ValueError(
            "%s %s must be 0 or more, got %r" % (tool, name, value))
    return value


def _geo_search_unit(args, tool):
    """The unit of a geo search shape: "m" by default, one of "m",
    "km", "ft", "mi" in any case; anything else fails the call
    instead of sending a half-formed search."""
    unit = args.get("unit", "m")
    if not isinstance(unit, str) or unit.lower() not in GEO_UNITS:
        raise ValueError(
            "%s unit must be one of %s, got %r"
            % (tool, ", ".join(GEO_UNITS), unit)
        )
    return unit.lower()


def _geo_search_options(args, tool):
    """The options shared by the three geo search tools: sort,
    count, any, withdist, withhash, withcoord. Returns (sort_desc,
    count, count_any, withdist, withhash, withcoord). `sort`
    defaults to "asc"; `count` is a non-negative integer at most
    MAX_GEOSEARCH_MEMBERS, and `any` needs a count."""
    sort = args.get("sort", "asc")
    if not isinstance(sort, str) or sort.lower() not in ("asc", "desc"):
        raise ValueError(
            "%s sort must be \"asc\" or \"desc\", got %r" % (tool, sort))
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("%s count must be an integer" % tool)
        if count < 0:
            raise ValueError(
                "%s count must be 0 or more, got %r" % (tool, count))
        if count > MAX_GEOSEARCH_MEMBERS:
            raise ValueError(
                "%s returns at most %d members; narrow the count"
                % (tool, MAX_GEOSEARCH_MEMBERS))
    any_ = args.get("any", False)
    if not isinstance(any_, bool):
        raise ValueError("%s any must be true or false" % tool)
    if any_ and count is None:
        raise ValueError("%s any needs a count" % tool)
    flags = []
    for flag in ("withdist", "withhash", "withcoord"):
        value = args.get(flag, False)
        if not isinstance(value, bool):
            raise ValueError(
                "%s %s must be true or false" % (tool, flag))
        flags.append(value)
    return (sort.lower() == "desc", count, any_,
            flags[0], flags[1], flags[2])


def _geo_search_option_argv(sort_desc, count, count_any,
                            withdist, withhash, withcoord):
    """The trailing options of a geo search command, in the order
    cinder documents them: the sort, then COUNT [ANY], then the
    WITH* flags."""
    cmd = ["DESC" if sort_desc else "ASC"]
    if count is not None:
        cmd += ["COUNT", count]
        if count_any:
            cmd.append("ANY")
    if withdist:
        cmd.append("WITHDIST")
    if withhash:
        cmd.append("WITHHASH")
    if withcoord:
        cmd.append("WITHCOORD")
    return cmd


def _geosearch_args(args, tool="kv_geosearch"):
    """Validate a kv_geosearch / kv_geosearchstore call: (key,
    centre, shape, options). The centre is ("member", name) for
    FROMMEMBER or ("lonlat", lon, lat) for FROMLONLAT; the shape
    is ("radius", radius, unit) for BYRADIUS or ("box", width,
    height, unit) for BYBOX. Exactly one centre and exactly one
    shape; anything else fails the call instead of sending a
    half-formed GEOSEARCH. `tool` names the caller, so the error
    messages name the tool that was actually called."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("%s key must be a string" % tool)
    member = args.get("member")
    has_lonlat = "longitude" in args or "latitude" in args
    if member is not None and has_lonlat:
        raise ValueError(
            "%s takes either member or longitude/latitude, "
            "not both" % tool)
    if member is None and not has_lonlat:
        raise ValueError(
            "%s needs a centre: member or "
            "longitude/latitude" % tool)
    if member is not None:
        if not isinstance(member, str):
            raise ValueError("%s member must be a string" % tool)
        centre = ("member", member)
    else:
        if "longitude" not in args or "latitude" not in args:
            raise ValueError(
                "%s needs both longitude and latitude" % tool)
        centre = ("lonlat",
                  _geo_coordinate(args["longitude"], "longitude", tool),
                  _geo_coordinate(args["latitude"], "latitude", tool))
    radius = args.get("radius")
    has_box = "width" in args or "height" in args
    if radius is not None and has_box:
        raise ValueError(
            "%s takes either radius or width/height, "
            "not both" % tool)
    if radius is None and not has_box:
        raise ValueError(
            "%s needs a shape: radius or width/height" % tool)
    unit = _geo_search_unit(args, tool)
    if radius is not None:
        shape = ("radius",
                 _geo_search_number(radius, "radius", tool), unit)
    else:
        if "width" not in args or "height" not in args:
            raise ValueError(
                "%s needs both width and height" % tool)
        shape = ("box",
                 _geo_search_number(args["width"], "width", tool),
                 _geo_search_number(args["height"], "height", tool),
                 unit)
    return key, centre, shape, _geo_search_options(args, tool)


def _geosearchstore_args(args):
    """Validate a kv_geosearchstore call: (destination, key,
    centre, shape, options, storedist). The centre and the shape
    validate exactly like kv_geosearch's — the same FROMMEMBER /
    FROMLONLAT centre and BYRADIUS / BYBOX shape — and the
    destination is required: GEOSEARCHSTORE always stores its
    hits. `storedist` stores the distances in the shape's unit as
    scores instead of the geohash scores. The WITH* options are
    for returning the hits, so they are rejected here before
    anything is sent — cinder rejects them too."""
    tool = "kv_geosearchstore"
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string" % tool)
    storedist = args.get("storedist", False)
    if not isinstance(storedist, bool):
        raise ValueError(
            "%s storedist must be true or false" % tool)
    key, centre, shape, options = _geosearch_args(args, tool)
    _sort_desc, _count, _any, withdist, withhash, withcoord = options
    if withdist or withhash or withcoord:
        raise ValueError(
            "%s cannot be combined with withdist, withhash or "
            "withcoord: GEOSEARCHSTORE stores its hits instead of "
            "returning them" % tool)
    return destination, key, centre, shape, options, storedist


def _georadius_args(args, tool, by_member, read_only=False):
    """Validate a kv_georadius / kv_georadiusbymember call: (key,
    centre, radius, unit, options, store). The centre is
    ("lonlat", lon, lat) for GEORADIUS and ("member", name) for
    GEORADIUSBYMEMBER; store is ("store", key), ("storedist",
    key) or None. The two store forms are mutually exclusive, and
    neither combines with the WITH* options — cinder rejects that
    combination, so the tool does too, before anything is sent.
    With read_only (the kv_georadius_ro / kv_georadiusbymember_ro
    tools), a store or storedist argument is rejected outright —
    cinder refuses STORE / STOREDIST on GEORADIUS_RO /
    GEORADIUSBYMEMBER_RO — so store is always None then."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("%s key must be a string" % tool)
    if by_member:
        member = _require(args, "member")
        if not isinstance(member, str):
            raise ValueError("%s member must be a string" % tool)
        centre = ("member", member)
    else:
        if "longitude" not in args or "latitude" not in args:
            raise ValueError(
                "%s needs both longitude and latitude" % tool)
        centre = ("lonlat",
                  _geo_coordinate(args["longitude"], "longitude", tool),
                  _geo_coordinate(args["latitude"], "latitude", tool))
    if "radius" not in args:
        raise ValueError("%s needs a radius" % tool)
    radius = _geo_search_number(args["radius"], "radius", tool)
    unit = _geo_search_unit(args, tool)
    options = _geo_search_options(args, tool)
    _sort_desc, _count, _any, withdist, withhash, withcoord = options
    store = args.get("store")
    storedist = args.get("storedist")
    if read_only and (store is not None or storedist is not None):
        raise ValueError(
            "%s does not take store or storedist: STORE and "
            "STOREDIST are not compatible with the read-only "
            "variant" % tool)
    if store is not None and storedist is not None:
        raise ValueError(
            "%s takes either store or storedist, not both" % tool)
    dest = store if store is not None else storedist
    if dest is None:
        return key, centre, radius, unit, options, None
    if not isinstance(dest, str):
        raise ValueError("%s store must be a string" % tool)
    if withdist or withhash or withcoord:
        raise ValueError(
            "%s store cannot be combined with withdist, withhash "
            "or withcoord" % tool)
    return (key, centre, radius, unit, options,
            ("store" if store is not None else "storedist", dest))


def _call_zincrby(client, args):
    """kv_zincrby: the member's new score as a number. Cinder
    replies with the score as a bulk string."""
    return float(client.command(*_op_argv("kv_zincrby", args)))


def _call_zrange(client, args):
    """kv_zrange: bound the range first (see _check_zrange_window),
    then run ZRANGE or ZREVRANGE and shape the reply."""
    _check_zrange_window(client, args)
    return _zrange_result(
        client.command(*_op_argv("kv_zrange", args)) or [],
        _zrange_args(args)[3],
    )


def _call_zrevrange(client, args):
    """kv_zrevrange: the same as kv_zrange with rev, as its own
    tool — bound the range first, then run ZREVRANGE and shape
    the reply."""
    _check_zrange_window(client, args, "kv_zrevrange")
    return _zrange_result(
        client.command(*_op_argv("kv_zrevrange", args)) or [],
        _zrevrange_args(args)[3],
    )


def _format_score_bound(value, tool="kv_zrangebyscore"):
    """One ZRANGEBYSCORE bound as a RESP argument. A number goes
    through repr — infinities print as "inf" / "-inf", which
    cinder's bound parser accepts. A string is passed through after
    checking it is a plain number or infinity with an optional
    leading '(' for an exclusive bound: "5", "(5", "-inf", "+inf".
    NaN is rejected — cinder rejects it too — as is anything that
    is not a number or a numeric string."""
    if isinstance(value, bool):
        raise ValueError("%s bounds must be numbers or strings" % tool)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and value != value:
            raise ValueError("%s bounds must not be NaN" % tool)
        return repr(value)
    if isinstance(value, str):
        text = value[1:] if value.startswith("(") else value
        if not text:
            raise ValueError(
                "%s bound %r is not a valid score" % (tool, value)
            )
        try:
            parsed = float(text)
        except ValueError:
            raise ValueError(
                "%s bound %r is not a valid score" % (tool, value)
            )
        if parsed != parsed:
            raise ValueError("%s bounds must not be NaN" % tool)
        return value
    raise ValueError("%s bounds must be numbers or strings" % tool)


def _zrangebyscore_args(args, tool="kv_zrangebyscore"):
    """Validate a kv_zrangebyscore call: (key, min, max, withscores,
    rev, offset, count). min defaults to -inf and max to +inf, as in
    Redis; offset defaults to 0 and count to -1, meaning all matches
    from the offset. count is at most MAX_ZRANGE_MEMBERS, and an
    offset below 0 or a count below -1 fails the call instead of
    sending a half-formed ZRANGEBYSCORE. `tool` names the tool in
    the error messages, so kv_zrevrangebyscore shares this
    validator."""
    key = _require(args, "key")
    min_b = _format_score_bound(args.get("min", "-inf"), tool)
    max_b = _format_score_bound(args.get("max", "+inf"), tool)
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("%s withscores must be true or false" % tool)
    rev = args.get("rev", False)
    if not isinstance(rev, bool):
        raise ValueError("%s rev must be true or false" % tool)
    offset = args.get("offset", 0)
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError("%s offset must be an integer" % tool)
    if offset < 0:
        raise ValueError("%s offset must be 0 or more" % tool)
    count = args.get("count", -1)
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("%s count must be an integer" % tool)
    if count < -1:
        raise ValueError("%s count must be -1 or more" % tool)
    if count > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the "
            "range or pass a smaller count" % (tool, MAX_ZRANGE_MEMBERS)
        )
    return key, min_b, max_b, withscores, rev, offset, count


def _zrevrangebyscore_args(args):
    """Validate a kv_zrevrangebyscore call: (key, min, max,
    withscores, offset, count). The same bounds as
    kv_zrangebyscore, without rev — the tool always reads highest
    score first, and the bounds are still given min then max. A
    stray rev argument is read and checked like any other, then
    ignored, as with any extra argument this server does not use."""
    key, min_b, max_b, withscores, _rev, offset, count = \
        _zrangebyscore_args(args, "kv_zrevrangebyscore")
    return key, min_b, max_b, withscores, offset, count


def _zrangebyscore_result(flat, withscores, tool="kv_zrangebyscore"):
    """Shape a flat ZRANGEBYSCORE reply into the tool's return value,
    like _zrange_result, and fail when the probe asked for one extra
    member and got it — the range holds more than MAX_ZRANGE_MEMBERS
    members, so the caller must narrow it or pass a limit instead of
    getting a silently truncated list. `tool` names the tool in the
    error message, so kv_zrevrangebyscore shares this shaper."""
    members = _zrange_result(flat, withscores)
    if len(members) > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the "
            "range or pass a limit" % (tool, MAX_ZRANGE_MEMBERS)
        )
    return members


def _call_zrangebyscore(client, args):
    """kv_zrangebyscore: run ZRANGEBYSCORE or ZREVRANGEBYSCORE and
    shape the reply. The argv always carries a LIMIT (see _op_argv),
    so a range wider than the cap is caught from the reply."""
    return _zrangebyscore_result(
        client.command(*_op_argv("kv_zrangebyscore", args)) or [],
        _zrangebyscore_args(args)[3],
    )


def _call_zrevrangebyscore(client, args):
    """kv_zrevrangebyscore: the same as kv_zrangebyscore with rev,
    as its own tool — run ZREVRANGEBYSCORE and shape the reply.
    The argv always carries a LIMIT (see _op_argv), so a range
    wider than the cap is caught from the reply."""
    return _zrangebyscore_result(
        client.command(*_op_argv("kv_zrevrangebyscore", args)) or [],
        _zrevrangebyscore_args(args)[3],
        "kv_zrevrangebyscore",
    )


def _format_lex_bound(value, side, tool="kv_zrangebylex"):
    """One ZRANGEBYLEX bound as a RESP argument: "-" is -inf (min
    only), "+" is +inf (max only), "[x" is inclusive and "(x"
    exclusive, exactly as cinder's lex-bound parser reads them. A
    bare member name is a syntax error in cinder, so fail here as
    invalid params instead; so is the wrong infinity on a side, an
    empty bracket, and anything that is not a string."""
    if not isinstance(value, str):
        raise ValueError(
            "%s %s bound must be a string, got %r" % (tool, side, value)
        )
    if value == "-":
        if side != "min":
            raise ValueError(
                "%s max bound must not be \"-\"" % tool
            )
        return value
    if value == "+":
        if side != "max":
            raise ValueError(
                "%s min bound must not be \"+\"" % tool
            )
        return value
    if value.startswith(("[", "(")) and len(value) > 1:
        return value
    raise ValueError(
        "%s %s bound %r is not a valid lex bound: use \"-\", \"+\", "
        "\"[member\" or \"(member\"" % (tool, side, value)
    )


def _lex_range_args(args, tool, allow_rev):
    """Validate a lex-range call for `tool`: (key, min, max, rev,
    offset, count). min defaults to "-" and max to "+", as in
    Redis; offset defaults to 0 and count to -1, meaning all
    matches from the offset. count is at most MAX_ZRANGE_MEMBERS,
    and an offset below 0 or a count below -1 fails the call
    instead of sending a half-formed command. There is no
    withscores: cinder reads WITHSCORES as a syntax error, so
    neither tool offers it. kv_zrevrangebylex takes no rev either
    (cinder reads a REV token on ZREVRANGEBYLEX as a syntax
    error); its rev is always true."""
    key = _require(args, "key")
    min_b = _format_lex_bound(args.get("min", "-"), "min", tool)
    max_b = _format_lex_bound(args.get("max", "+"), "max", tool)
    if allow_rev:
        rev = args.get("rev", False)
        if not isinstance(rev, bool):
            raise ValueError("%s rev must be true or false" % tool)
    else:
        rev = True
    offset = args.get("offset", 0)
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError("%s offset must be an integer" % tool)
    if offset < 0:
        raise ValueError("%s offset must be 0 or more" % tool)
    count = args.get("count", -1)
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("%s count must be an integer" % tool)
    if count < -1:
        raise ValueError("%s count must be -1 or more" % tool)
    if count > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the "
            "range or pass a smaller count" % (tool, MAX_ZRANGE_MEMBERS)
        )
    return key, min_b, max_b, rev, offset, count


def _zrangebylex_args(args):
    """Validate a kv_zrangebylex call: (key, min, max, rev, offset,
    count). See _lex_range_args."""
    return _lex_range_args(args, "kv_zrangebylex", True)


def _zrevrangebylex_args(args):
    """Validate a kv_zrevrangebylex call: (key, min, max, offset,
    count). Bounds are still given min then max; _op_argv sends
    them max-first, as ZREVRANGEBYLEX reads them. See
    _lex_range_args."""
    key, min_b, max_b, _rev, offset, count = _lex_range_args(
        args, "kv_zrevrangebylex", False)
    return key, min_b, max_b, offset, count


def _zrangebylex_result(flat, tool="kv_zrangebylex"):
    """Shape a flat ZRANGEBYLEX / ZREVRANGEBYLEX reply into the
    tool's return value,
    a list of member names in lex order, and fail when the probe
    asked for one extra member and got it — the range holds more
    than MAX_ZRANGE_MEMBERS members, so the caller must narrow it
    or pass a limit instead of getting a silently truncated list."""
    members = _zrange_result(flat, False)
    if len(members) > MAX_ZRANGE_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; narrow the "
            "range or pass a limit" % (tool, MAX_ZRANGE_MEMBERS)
        )
    return members


def _call_zrangebylex(client, args):
    """kv_zrangebylex: run ZRANGEBYLEX and shape the reply. The
    argv always carries a LIMIT (see _op_argv), so a range wider
    than the cap is caught from the reply. The call is read-only:
    the set is untouched, so the audit treats it as a read op."""
    return _zrangebylex_result(
        client.command(*_op_argv("kv_zrangebylex", args)) or []
    )


def _call_zrevrangebylex(client, args):
    """kv_zrevrangebylex: run ZREVRANGEBYLEX and shape the reply.
    The argv always carries a LIMIT (see _op_argv), so a range
    wider than the cap is caught from the reply. The call is
    read-only: the set is untouched, so the audit treats it as a
    read op."""
    return _zrangebylex_result(
        client.command(*_op_argv("kv_zrevrangebylex", args)) or [],
        "kv_zrevrangebylex",
    )


def _zremrangebyscore_args(args):
    """Validate a kv_zremrangebyscore call: (key, min, max). The
    bounds parse exactly like kv_zrangebyscore's: numbers or
    strings with an optional leading '(' for exclusivity,
    -inf/+inf by default."""
    key = _require(args, "key")
    min_b = _format_score_bound(args.get("min", "-inf"),
                                "kv_zremrangebyscore")
    max_b = _format_score_bound(args.get("max", "+inf"),
                                "kv_zremrangebyscore")
    return key, min_b, max_b


def _zremrangebyrank_args(args):
    """Validate a kv_zremrangebyrank call: (key, start, stop).
    start defaults to 0 and stop to -1, as in ZRANGE; negative
    indices count from the end. Bad types fail the call instead
    of sending a half-formed ZREMRANGEBYRANK."""
    key = _require(args, "key")
    start = args.get("start", 0)
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError("kv_zremrangebyrank start must be an integer")
    stop = args.get("stop", -1)
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError("kv_zremrangebyrank stop must be an integer")
    return key, start, stop


def _zremrangebylex_args(args):
    """Validate a kv_zremrangebylex call: (key, min, max). The
    bounds parse exactly like kv_zrangebylex's: "-" / "+" or "[x"
    / "(x", defaulting to "-" / "+". There is no REV: the removed
    set does not depend on order, so the bounds are always min
    first. A bare member, the wrong infinity, or a non-string
    bound fails the call as invalid params instead of as a
    server error."""
    key = _require(args, "key")
    min_b = _format_lex_bound(args.get("min", "-"), "min",
                              "kv_zremrangebylex")
    max_b = _format_lex_bound(args.get("max", "+"), "max",
                              "kv_zremrangebylex")
    return key, min_b, max_b


def _zcount_args(args):
    """Validate a kv_zcount call: (key, min, max). The bounds parse
    exactly like kv_zrangebyscore's: numbers or strings with an
    optional leading '(' for exclusivity, -inf/+inf by default."""
    key = _require(args, "key")
    min_b = _format_score_bound(args.get("min", "-inf"), "kv_zcount")
    max_b = _format_score_bound(args.get("max", "+inf"), "kv_zcount")
    return key, min_b, max_b


def _type_args(args):
    """Validate a kv_type call: (key). The key must be a string —
    a non-string key fails as invalid params instead of being sent
    to cinder, which would stringify it."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_type key must be a string")
    return key


def _call_zcount(client, args):
    """kv_zcount: count the members in a score range with cinder
    0.119.0's native ZCOUNT. The count is server-side, so no member
    cap applies — a range of any width counts honestly."""
    return client.command(*_op_argv("kv_zcount", args))


def _zlexcount_args(args):
    """Validate a kv_zlexcount call: (key, min, max). The bounds parse
    exactly like kv_zrangebylex's: "-" / "+" or "[x" / "(x",
    defaulting to "-" / "+". There is no REV and no LIMIT: the count
    does not depend on order, and cinder counts server-side, so no
    cap applies and no probe member is needed."""
    key = _require(args, "key")
    min_b = _format_lex_bound(args.get("min", "-"), "min", "kv_zlexcount")
    max_b = _format_lex_bound(args.get("max", "+"), "max", "kv_zlexcount")
    return key, min_b, max_b


def _zrevrank_args(args):
    """Validate a kv_zrevrank call: (key, member)."""
    return _require(args, "key"), _require(args, "member")


def _zpop_args(args, name):
    """Validate a kv_zpopmin / kv_zpopmax call: (key, count).
    count defaults to 1 and must be a positive integer — cinder
    rejects 0 or a negative count as out of range, so fail here
    as invalid params instead."""
    key = _require(args, "key")
    count = args.get("count", 1)
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("%s count must be an integer" % name)
    if count < 1:
        raise ValueError(
            "%s count must be 1 or more, got %d" % (name, count)
        )
    return key, count


def _zpop_result(flat):
    """Shape a flat ZPOPMIN/ZPOPMAX reply [member, score, ...] into
    a list of {"member": ..., "score": ...} objects, the scores
    parsed as numbers, lowest score first for ZPOPMIN and highest
    first for ZPOPMAX. A missing key replies as an empty list,
    which becomes []."""
    flat = flat or []
    return [
        {"member": flat[i], "score": float(flat[i + 1])}
        for i in range(0, len(flat), 2)
    ]


def _call_zpop(client, args, name):
    """kv_zpopmin / kv_zpopmax: pop the lowest- / highest-scoring
    member(s) and shape the reply into member/score objects."""
    return _zpop_result(client.command(*_op_argv(name, args)) or [])


# The most keys one kv_zmpop call scans; a wider call fails
# instead of sending a half-formed ZMPOP with a huge argv.
MAX_ZMPOP_KEYS = 1000


def _zmpop_args(args):
    """Validate a kv_zmpop call: (keys, where, count). `keys`
    must be a non-empty list of string key names, at most
    MAX_ZMPOP_KEYS; `where` is "min" or "max", in any case —
    cinder compares it case-insensitively — and is sent as MIN
    or MAX; `count` defaults to 1 and must be a positive
    integer, as cinder rejects 0 or a negative count as out of
    range. Anything else fails here as invalid params instead
    of as a server error."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_zmpop keys must be a non-empty list")
    if len(keys) > MAX_ZMPOP_KEYS:
        raise ValueError(
            "kv_zmpop scans at most %d keys; narrow the list"
            % MAX_ZMPOP_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_zmpop keys must be strings")
    where = _require(args, "where")
    if not isinstance(where, str) or where.lower() not in ("min", "max"):
        raise ValueError('kv_zmpop where must be "min" or "max"')
    count = args.get("count", 1)
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("kv_zmpop count must be an integer")
    if count < 1:
        raise ValueError(
            "kv_zmpop count must be 1 or more, got %d" % count
        )
    return list(keys), where.upper(), count


def _zmpop_result(reply):
    """Shape a ZMPOP reply [key, [[member, score], ...]] into
    {"key": ..., "members": [{"member": ..., "score": ...}]},
    the scores parsed as numbers, lowest score first for MIN
    and highest first for MAX. Every key missing replies nil,
    which becomes None."""
    if reply is None:
        return None
    key, pairs = reply
    return {
        "key": key,
        "members": [
            {"member": member, "score": float(score)}
            for member, score in pairs
        ],
    }


def _call_zmpop(client, args):
    """kv_zmpop: pop from the first non-empty sorted set in the
    key list and shape the reply into a key/members object, or
    None when every key is missing. Keys are scanned in order,
    so a wrong-type key met before any non-empty set errors
    and pops nothing, and keys after the one popped from are
    never looked at, as in cinder."""
    return _zmpop_result(client.command(*_op_argv("kv_zmpop", args)))


# The longest a blocking-pop call (kv_blmpop / kv_bzmpop /
# kv_blpop / kv_brpop / kv_bzpopmin / kv_bzpopmax /
# kv_blmove / kv_brpoplpush) may wait, in
# seconds: the socket to cinder times out after 5 seconds, so
# a longer wait would die as a connection error instead of a
# clean null, and cinder's timeout 0 would wait forever.
MAX_MPOP_TIMEOUT_SECONDS = 4


def _mpop_timeout(args, name):
    """Validate a blocking-pop `timeout`: seconds to wait, a
    number (not a bool, not a string) above 0 and at most
    MAX_MPOP_TIMEOUT_SECONDS, finite. Cinder itself takes a
    double and rejects a negative or non-finite timeout;
    0 (wait forever) and anything past the socket timeout
    fail here as invalid params instead of hanging."""
    timeout = _require(args, "timeout")
    if isinstance(timeout, bool) or \
            not isinstance(timeout, (int, float)):
        raise ValueError("%s timeout must be a number" % name)
    if timeout != timeout or timeout in (float("inf"), float("-inf")):
        raise ValueError("%s timeout must be finite" % name)
    if timeout <= 0 or timeout > MAX_MPOP_TIMEOUT_SECONDS:
        raise ValueError(
            "%s timeout must be more than 0 and at most %d "
            "seconds, got %r"
            % (name, MAX_MPOP_TIMEOUT_SECONDS, timeout)
        )
    return timeout


def _bzmpop_args(args):
    """Validate a kv_bzmpop call: (timeout, keys, where,
    count), the kv_zmpop arguments plus the blocking
    timeout."""
    keys, where, count = _zmpop_args(args)
    return _mpop_timeout(args, "kv_bzmpop"), keys, where, count


def _call_bzmpop(client, args):
    """kv_bzmpop: kv_zmpop that waits up to `timeout` seconds
    for a member to appear when every key is missing,
    answering None when the wait times out. A wrong-type key
    met before any non-empty set errors at once; one that
    turns wrong-type while waiting is skipped, as in
    cinder."""
    return _zmpop_result(client.command(*_op_argv("kv_bzmpop", args)))


# The most keys one kv_lmpop call scans; a wider call fails
# instead of sending a half-formed LMPOP with a huge argv.
MAX_LMPOP_KEYS = 1000


def _lmpop_args(args):
    """Validate a kv_lmpop call: (keys, where, count). `keys`
    must be a non-empty list of string key names, at most
    MAX_LMPOP_KEYS; `where` is "left" or "right", in any
    case — cinder compares it case-insensitively — and is
    sent as LEFT or RIGHT; `count` defaults to 1 and must be
    a positive integer, as cinder rejects 0 or a negative
    count as out of range. Anything else fails here as
    invalid params instead of as a server error."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("kv_lmpop keys must be a non-empty list")
    if len(keys) > MAX_LMPOP_KEYS:
        raise ValueError(
            "kv_lmpop scans at most %d keys; narrow the list"
            % MAX_LMPOP_KEYS
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("kv_lmpop keys must be strings")
    where = _require(args, "where")
    if not isinstance(where, str) or where.lower() not in ("left", "right"):
        raise ValueError('kv_lmpop where must be "left" or "right"')
    count = args.get("count", 1)
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("kv_lmpop count must be an integer")
    if count < 1:
        raise ValueError(
            "kv_lmpop count must be 1 or more, got %d" % count
        )
    return list(keys), where.upper(), count


def _lmpop_result(reply):
    """Shape an LMPOP reply [key, [element, ...]] into
    {"key": ..., "elements": [...]}, elements in pop order.
    Every key missing replies nil, which becomes None."""
    if reply is None:
        return None
    key, elements = reply
    return {"key": key, "elements": list(elements)}


def _call_lmpop(client, args):
    """kv_lmpop: pop from the first non-empty list in the key
    list and shape the reply into a key/elements object, or
    None when every key is missing. Keys are scanned in
    order, so a wrong-type key met before any non-empty list
    errors and pops nothing, and keys after the one popped
    from are never looked at, as in cinder."""
    return _lmpop_result(client.command(*_op_argv("kv_lmpop", args)))


def _blmpop_args(args):
    """Validate a kv_blmpop call: (timeout, keys, where,
    count), the kv_lmpop arguments plus the blocking
    timeout."""
    keys, where, count = _lmpop_args(args)
    return _mpop_timeout(args, "kv_blmpop"), keys, where, count


def _call_blmpop(client, args):
    """kv_blmpop: kv_lmpop that waits up to `timeout` seconds
    for an element to appear when every key is missing,
    answering None when the wait times out. A wrong-type key
    met before any non-empty list errors at once; one that
    turns wrong-type while waiting is skipped, as in
    cinder."""
    return _lmpop_result(client.command(*_op_argv("kv_blmpop", args)))


def _bpop_args(args, name):
    """Validate a kv_blpop / kv_brpop / kv_bzpopmin /
    kv_bzpopmax call: (timeout, keys). `keys` must be a
    non-empty list of string key names, at most 1000, as
    with kv_lmpop; `timeout` follows the kv_blmpop cap
    (more than 0, at most 4 seconds). Cinder's syntax puts
    the timeout last: BLPOP key [key ...] timeout."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("%s keys must be a non-empty list" % name)
    if len(keys) > MAX_LMPOP_KEYS:
        raise ValueError(
            "%s scans at most %d keys; narrow the list"
            % (name, MAX_LMPOP_KEYS)
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("%s keys must be strings" % name)
    return _mpop_timeout(args, name), list(keys)


def _bpop_result(reply):
    """Shape a BLPOP/BRPOP reply [key, element] into
    {"key": ..., "element": ...}. Every key missing (or a
    timed-out wait) replies nil, which becomes None."""
    if reply is None:
        return None
    key, element = reply
    return {"key": key, "element": element}


def _bzpop_result(reply):
    """Shape a BZPOPMIN/BZPOPMAX reply [key, member, score]
    into {"key": ..., "member": ..., "score": ...} with the
    score as a number. Every key missing (or a timed-out
    wait) replies nil, which becomes None."""
    if reply is None:
        return None
    key, member, score = reply
    return {"key": key, "member": member, "score": float(score)}


def _call_bpop(client, args, name):
    """kv_blpop / kv_brpop / kv_bzpopmin / kv_bzpopmax: pop
    one element/member from the first non-empty key in the
    list, waiting up to `timeout` seconds for one to appear
    when every key is missing and answering None on timeout.
    A wrong-type key met before any non-empty key errors at
    once; one that turns wrong-type while waiting is
    skipped, as in cinder."""
    reply = client.command(*_op_argv(name, args))
    if name in ("kv_bzpopmin", "kv_bzpopmax"):
        return _bzpop_result(reply)
    return _bpop_result(reply)


# The most fields one kv_hrandfield count call returns, in
# either direction: a positive count is naturally capped by the
# hash's size, but a negative count samples with replacement and
# is unbounded in cinder, so a huge one would ask it to build a
# huge reply.
MAX_HRANDFIELD_COUNT = 1000


def _hrandfield_args(args):
    """Validate a kv_hrandfield call: (key, count, withvalues).
    count is optional: without it the call returns one field (or
    null for a missing key); with it, that many fields. A
    positive count returns distinct fields, a negative count
    samples with replacement, 0 returns an empty list. count is
    at most MAX_HRANDFIELD_COUNT in either direction.
    withvalues needs a count: cinder reads the second argument
    as the count, so HRANDFIELD key WITHVALUES is a
    not-an-integer error there, not a bare call with values."""
    key = _require(args, "key")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_hrandfield count must be an integer")
        if abs(count) > MAX_HRANDFIELD_COUNT:
            raise ValueError(
                "kv_hrandfield count must be between -%d and %d"
                % (MAX_HRANDFIELD_COUNT, MAX_HRANDFIELD_COUNT)
            )
    withvalues = args.get("withvalues", False)
    if not isinstance(withvalues, bool):
        raise ValueError("kv_hrandfield withvalues must be true or false")
    if withvalues and count is None:
        raise ValueError("kv_hrandfield withvalues needs a count")
    return key, count, withvalues


def _hrandfield_result(reply, count, withvalues):
    """Shape an HRANDFIELD reply into the tool's return value: a
    bare call returns one field string, or null for a missing
    key; a count call returns a list of field names, or with
    withvalues a list of {"field": ..., "value": ...} objects
    paired from the flat field/value reply. A count of 0
    returns an empty list."""
    if count is None:
        return reply
    flat = list(reply or [])
    if not withvalues:
        return flat
    return [
        {"field": flat[i], "value": flat[i + 1]}
        for i in range(0, len(flat) - 1, 2)
    ]


def _call_hrandfield(client, args):
    """kv_hrandfield: one random field, or `count` of them. A
    positive count returns distinct fields (at most the whole
    hash), a negative count samples with replacement, 0 returns
    an empty list; withvalues pairs each field with its value.
    The call is read-only: the hash is untouched, so the audit
    treats it as a read op."""
    key, count, withvalues = _hrandfield_args(args)
    return _hrandfield_result(
        client.command(*_op_argv("kv_hrandfield", args)),
        count, withvalues,
    )


# The most members one kv_zrandmember count call returns, in
# either direction: a positive count is naturally capped by the
# set's size, but a negative count samples with replacement and
# is unbounded in cinder, so a huge one would ask it to build a
# huge reply.
MAX_ZRANDMEMBER_COUNT = 1000


def _zrandmember_args(args):
    """Validate a kv_zrandmember call: (key, count, withscores).
    count is optional: without it the call returns one member (or
    null for a missing key); with it, that many members. A
    positive count returns distinct members, a negative count
    samples with replacement, 0 returns an empty list. count is
    at most MAX_ZRANDMEMBER_COUNT in either direction. withscores
    needs a count: cinder reads the second argument as the count,
    so ZRANDMEMBER key WITHSCORES is a syntax error there, not a
    bare call with scores."""
    key = _require(args, "key")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_zrandmember count must be an integer")
        if abs(count) > MAX_ZRANDMEMBER_COUNT:
            raise ValueError(
                "kv_zrandmember count must be between -%d and %d"
                % (MAX_ZRANDMEMBER_COUNT, MAX_ZRANDMEMBER_COUNT)
            )
    withscores = args.get("withscores", False)
    if not isinstance(withscores, bool):
        raise ValueError("kv_zrandmember withscores must be true or false")
    if withscores and count is None:
        raise ValueError("kv_zrandmember withscores needs a count")
    return key, count, withscores


def _zrandmember_result(reply, count, withscores):
    """Shape a ZRANDMEMBER reply into the tool's return value: a
    bare call returns one member string, or null for a missing
    key; a count call returns a list of member names, or with
    withscores a list of {"member": ..., "score": ...} objects.
    A count of 0 returns an empty list."""
    if count is None:
        return reply
    return _zrange_result(reply or [], withscores)


def _call_zrandmember(client, args):
    """kv_zrandmember: one random member, or `count` of them. A
    positive count returns distinct members (at most the whole
    set), a negative count samples with replacement, 0 returns an
    empty list; withscores pairs each member with its score. The
    call is read-only: the set is untouched, so the audit treats
    it as a read op."""
    key, count, withscores = _zrandmember_args(args)
    return _zrandmember_result(
        client.command(*_op_argv("kv_zrandmember", args)),
        count, withscores,
    )


# The OBJECT subcommands cinder answers, and the ones it honestly
# refuses: ENCODING and IDLETIME answer from the stored entry;
# REFCOUNT and FREQ error on an existing key because cinder tracks
# neither reference counts nor access frequencies, and answer null
# on a missing key, as in Redis.
OBJECT_SUBCOMMANDS = ("encoding", "idletime", "refcount", "freq")


def _object_args(args):
    """Validate a kv_object call: (subcommand, key). The subcommand
    is one of encoding, idletime, refcount or freq, any case;
    anything else fails as invalid params instead of sending a
    command cinder would reject with an unknown-subcommand error."""
    key = _require(args, "key")
    subcommand = args.get("subcommand")
    if not isinstance(subcommand, str) or \
            subcommand.lower() not in OBJECT_SUBCOMMANDS:
        raise ValueError(
            "kv_object subcommand must be encoding, idletime, "
            "refcount or freq"
        )
    return subcommand.lower(), key


def _call_object(client, args):
    """kv_object: OBJECT ENCODING|IDLETIME|REFCOUNT|FREQ key. A
    read: it answers from the stored entry and touches neither the
    key's version nor its last-access stamp, so the audit treats it
    as a read op. REFCOUNT and FREQ come back from cinder as errors
    on an existing key — an honest refusal, not an invented number
    — and the client surfaces them as server errors, as with
    WRONGTYPE."""
    return client.command(*_op_argv("kv_object", args))


# The most members one kv_smismember call checks; a wider call fails
# instead of sending a huge command to cinder.
MAX_SMISMEMBER_MEMBERS = 1000


def _smismember_args(args, name="kv_smismember"):
    """The member names for an SMISMEMBER, as an argv list.
    `members` must be a non-empty list of strings, at most
    MAX_SMISMEMBER_MEMBERS; anything else fails the call instead
    of sending a half-formed command."""
    members = args.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError("%s members must be a non-empty list" % name)
    if len(members) > MAX_SMISMEMBER_MEMBERS:
        raise ValueError(
            "%s takes at most %d members, got %d"
            % (name, MAX_SMISMEMBER_MEMBERS, len(members))
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError("%s members must be strings" % name)
    return list(members)


def _call_smismember(client, args):
    """kv_smismember: one 0/1 per member, in order. A missing key
    answers all 0s, as in Redis; a key holding a non-set errors
    with WRONGTYPE. A read, so the audit treats it as a read op."""
    return list(client.command(*_op_argv("kv_smismember", args)) or [])


# The most members one kv_srandmember count call returns, in either
# direction: a positive count is naturally capped by the set's size,
# but a negative count samples with replacement and is unbounded in
# cinder, so a huge one would ask it to build a huge reply.
MAX_SRANDMEMBER_COUNT = 1000


def _srandmember_args(args):
    """Validate a kv_srandmember call: (key, count). count is
    optional: without it the call returns one member (or null for a
    missing key); with it, that many members. A positive count
    returns distinct members, a negative count samples with
    replacement, 0 returns an empty list. count is at most
    MAX_SRANDMEMBER_COUNT in either direction."""
    key = _require(args, "key")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_srandmember count must be an integer")
        if abs(count) > MAX_SRANDMEMBER_COUNT:
            raise ValueError(
                "kv_srandmember count must be between -%d and %d"
                % (MAX_SRANDMEMBER_COUNT, MAX_SRANDMEMBER_COUNT)
            )
    return key, count


def _call_srandmember(client, args):
    """kv_srandmember: one random member, or `count` of them. A
    positive count returns distinct members (at most the whole
    set), a negative count samples with replacement, 0 returns an
    empty list; a bare call returns one member string, or null for
    a missing key. The call is read-only: the set is untouched, so
    the audit treats it as a read op."""
    key, count = _srandmember_args(args)
    reply = client.command(*_op_argv("kv_srandmember", args))
    if count is None:
        return reply
    return list(reply or [])


# The most elements one kv_lpop / kv_rpop count call returns:
# a count is capped so one call cannot dump a huge list into
# one tool result, like kv_spop's cap.
MAX_LPOP_COUNT = 1000


def _lpop_args(args, name):
    """Validate a kv_lpop / kv_rpop call: (key, count). count
    is optional: without it the call pops one element (or null
    for a missing key); with it, that many elements as a list
    in pop order (at most the whole list), and 0 pops nothing
    and answers null, as cinder 0.115.0 does. A negative count
    is out of range in cinder, so it fails here as invalid
    params instead of as a server error. count is at most
    MAX_LPOP_COUNT."""
    key = _require(args, "key")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("%s count must be an integer" % name)
        if count < 0 or count > MAX_LPOP_COUNT:
            raise ValueError(
                "%s count must be between 0 and %d"
                % (name, MAX_LPOP_COUNT)
            )
    return key, count


def _call_lpop(client, args, name):
    """kv_lpop / kv_rpop: pop one element, or `count` of them.
    A bare call returns one element string, or null for a
    missing key; a count call returns a list of elements in
    pop order — head first for kv_lpop, tail first for
    kv_rpop — or null for a count of 0 or a missing key, as
    cinder answers. Popping the last element deletes the key,
    as in Redis, and the TTL is preserved while elements
    remain."""
    _key, count = _lpop_args(args, name)
    reply = client.command(*_op_argv(name, args))
    if count is None or reply is None:
        return reply
    return list(reply)


# The most members one kv_spop count call returns: a count is
# capped by the set's size in cinder, so the bound is only on the
# reply the tool asks for.
MAX_SPOP_COUNT = 1000


def _spop_args(args):
    """Validate a kv_spop call: (key, count). count is optional:
    without it the call pops one member (or null for a missing
    key); with it, that many distinct members (at most the whole
    set), and 0 pops nothing. A negative count is out of range in
    cinder — SPOP has no with-replacement form — so it fails here
    as invalid params instead of as a server error. count is at
    most MAX_SPOP_COUNT."""
    key = _require(args, "key")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_spop count must be an integer")
        if count < 0 or count > MAX_SPOP_COUNT:
            raise ValueError(
                "kv_spop count must be between 0 and %d"
                % MAX_SPOP_COUNT
            )
    return key, count


def _call_spop(client, args):
    """kv_spop: pop one random member, or `count` of them. A bare
    call returns one member string, or null for a missing key; a
    count call returns a list of member names — distinct, at most
    the whole set — or an empty list for a count of 0 or a missing
    key. Popping the last member deletes the key, as in Redis, and
    the TTL is preserved while members remain. The call writes:
    the audit treats it as a write op."""
    key, count = _spop_args(args)
    reply = client.command(*_op_argv("kv_spop", args))
    if count is None:
        return reply
    return list(reply or [])


# The most keys one kv_sdiff / kv_sdiffstore / kv_sinter /
# kv_sinterstore / kv_sintercard / kv_sunion / kv_sunionstore
# call reads, and the
# most members one kv_sdiff / kv_sinter / kv_sunion call
# returns; a wider call fails instead of sending a half-formed
# command or dumping a huge result into one tool result. The
# three families share the caps.
MAX_SDIFF_KEYS = 1000
MAX_SDIFF_MEMBERS = 1000
MAX_SINTER_KEYS = MAX_SDIFF_KEYS
MAX_SINTER_MEMBERS = MAX_SDIFF_MEMBERS
MAX_SINTERCARD_KEYS = MAX_SDIFF_KEYS
MAX_SUNION_KEYS = MAX_SDIFF_KEYS
MAX_SUNION_MEMBERS = MAX_SDIFF_MEMBERS


def _set_keys_args(args, name):
    """Validate a kv_sdiff / kv_sinter / kv_sunion call:
    `keys` must be a non-empty list of string key names, at most MAX_SDIFF_KEYS.
    Anything else fails the call instead of sending a half-formed
    SDIFF / SINTER / SUNION."""
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("%s keys must be a non-empty list" % name)
    if len(keys) > MAX_SDIFF_KEYS:
        raise ValueError(
            "%s reads at most %d keys; narrow the list"
            % (name, MAX_SDIFF_KEYS)
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("%s keys must be strings" % name)
    return list(keys)


def _sdiff_args(args):
    return _set_keys_args(args, "kv_sdiff")


def _sinter_args(args):
    return _set_keys_args(args, "kv_sinter")


def _sunion_args(args):
    return _set_keys_args(args, "kv_sunion")


def _call_set_read(client, args, name, noun):
    """Run a kv_sdiff / kv_sinter / kv_sunion read and cap
    the reply at MAX_SDIFF_MEMBERS — cinder has no LIMIT for
    SDIFF / SINTER / SUNION,
    so the reply is checked after the fact."""
    members = list(client.command(*_op_argv(name, args)) or [])
    if len(members) > MAX_SDIFF_MEMBERS:
        raise ValueError(
            "%s returns at most %d members; the %s "
            "is larger" % (name, MAX_SDIFF_MEMBERS, noun)
        )
    return members


def _call_sdiff(client, args):
    """kv_sdiff: the members of the first set that are in none of
    the other sets, once each, in the first set's insertion order.
    A missing key counts as an empty set, so a difference against
    only missing keys is the whole first set and a missing first
    key diffs to nothing, as in cinder. The call is read-only:
    the sets are untouched, so the audit treats it as a read op."""
    return _call_set_read(client, args, "kv_sdiff", "difference")


def _call_sinter(client, args):
    """kv_sinter: the members common to every set, once each, in
    the first set's insertion order. A missing key counts as an
    empty set, so an intersection with any missing key is empty
    and a single key intersects to the whole set, as in cinder.
    The call is read-only: the sets are untouched, so the audit
    treats it as a read op."""
    return _call_set_read(client, args, "kv_sinter", "intersection")


def _sintercard_args(args):
    """Validate a kv_sintercard call: (keys, limit). `keys` is
    validated like kv_sinter's; `limit` is optional: without it
    (or 0) the whole intersection is counted, with a positive
    limit counting stops as soon as the cardinality reaches it.
    A negative limit is an error in cinder ("LIMIT can't be
    negative"), so it fails here as invalid params instead of
    as a server error."""
    keys = _set_keys_args(args, "kv_sintercard")
    limit = args.get("limit")
    if limit is not None:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise ValueError("kv_sintercard limit must be an integer")
        if limit < 0:
            raise ValueError("kv_sintercard limit must be 0 or more")
    return keys, limit


def _call_sintercard(client, args):
    """kv_sintercard: the cardinality of the intersection of
    several sets, without returning the members. A missing key
    counts as an empty set, so an intersection with any missing
    key counts 0 and a single key counts the whole set, as in
    cinder. With a positive `limit` the count stops at the
    limit, so a result equal to it means at least that many.
    The call is read-only: the sets are untouched, so the audit
    treats it as a read op."""
    return client.command(*_op_argv("kv_sintercard", args))


def _call_sunion(client, args):
    """kv_sunion: the members present in any of the sets, once
    each, in first-seen order — each set's members in its
    insertion order, skipping members an earlier set already
    contributed. A missing key counts as an empty set, so a
    union with a missing key is the other sets' members and a
    single key unions to the whole set, as in cinder. The call
    is read-only: the sets are untouched, so the audit treats
    it as a read op."""
    return _call_set_read(client, args, "kv_sunion", "union")


def _set_store_args(args, name):
    """Validate a kv_sdiffstore / kv_sinterstore /
    kv_sunionstore call: (destination, keys). `destination` must be a string and
    `keys` a non-empty list of string key names, at most
    MAX_SDIFF_KEYS. Anything else fails the call instead of
    sending a half-formed SDIFFSTORE / SINTERSTORE /
    SUNIONSTORE."""
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("%s destination must be a string" % name)
    keys = args.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError("%s keys must be a non-empty list" % name)
    if len(keys) > MAX_SDIFF_KEYS:
        raise ValueError(
            "%s reads at most %d keys; narrow the list"
            % (name, MAX_SDIFF_KEYS)
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError("%s keys must be strings" % name)
    return destination, list(keys)


def _sdiffstore_args(args):
    return _set_store_args(args, "kv_sdiffstore")


def _sinterstore_args(args):
    return _set_store_args(args, "kv_sinterstore")


def _sunionstore_args(args):
    return _set_store_args(args, "kv_sunionstore")


def _call_set_store(client, args, name, noun):
    """Run a kv_sdiffstore / kv_sinterstore / kv_sunionstore
    write and return the number of members stored (cinder answers an integer, not a
    member list). The destination is overwritten whatever it held
    and its TTL is cleared, an empty result deletes it instead,
    and it may itself be one of the inputs, since the result is
    computed before it is touched. When the destination already
    holds exactly the result nothing is written and its TTL is
    kept. The call writes, so the audit treats it as a write
    op."""
    return client.command(*_op_argv(name, args))


def _call_sdiffstore(client, args):
    """kv_sdiffstore: store the difference of several sets at the
    destination; see _call_set_store."""
    return _call_set_store(client, args, "kv_sdiffstore",
                           "difference")


def _call_sinterstore(client, args):
    """kv_sinterstore: store the intersection of several sets at
    the destination; see _call_set_store."""
    return _call_set_store(client, args, "kv_sinterstore",
                           "intersection")


def _call_sunionstore(client, args):
    """kv_sunionstore: store the union of several sets at
    the destination; see _call_set_store."""
    return _call_set_store(client, args, "kv_sunionstore",
                           "union")


def _smove_args(args):
    """Validate a kv_smove call: (source, destination, member).
    All three must be strings. Bad values fail the call instead
    of sending a half-formed SMOVE."""
    source, destination = _rename_args(args, "kv_smove")
    member = _require(args, "member")
    if not isinstance(member, str):
        raise ValueError("kv_smove member must be a string")
    return source, destination, member


def _call_smove(client, args):
    """kv_smove: move one member from the source set to the
    destination set, creating the destination when missing,
    and return 1; 0 when the source is missing or does not
    hold the member, and then the destination is not created.
    A member the destination already holds still leaves the
    source; emptying the source deletes it; both keys keep
    their TTLs; a same-key move of a present member answers
    1 but changes nothing, as in cinder. The call writes, so
    the audit treats it as a write op."""
    return client.command(*_op_argv("kv_smove", args))


def _call_zrevrank(client, args):
    """kv_zrevrank: the member's rank, highest score first, from
    cinder's native ZREVRANK (shipped in cinder 0.42.0) — one
    command, where the tool used to send ZRANK and ZCARD and return
    ZCARD - 1 - ZRANK. Null when the key or the member does not
    exist (cinder replies nil for the rank)."""
    key, member = _zrevrank_args(args)
    return client.command("ZREVRANK", key, member)


# The most elements one kv_lrange call returns; a wider range fails
# instead of dumping a huge list into one tool result.
MAX_LRANGE_ELEMENTS = 1000


def _list_elements_args(args, name):
    """The element names for an LPUSH/RPUSH, as an argv list.
    `elements` must be a non-empty list of strings; anything else
    fails the call instead of sending a half-formed push."""
    elements = args.get("elements")
    if not isinstance(elements, list) or not elements:
        raise ValueError("%s elements must be a non-empty list" % name)
    for element in elements:
        if not isinstance(element, str):
            raise ValueError("%s elements must be strings" % name)
    return list(elements)


def _list_index_args(args, name):
    """Validate a kv_lindex / kv_lset index: (key, index). The index
    must be an integer; a negative one counts from the end, as in
    Redis. Bad types fail the call instead of sending a half-formed
    LINDEX or LSET."""
    key = _require(args, "key")
    index = _require(args, "index")
    if isinstance(index, bool) or not isinstance(index, int):
        raise ValueError("%s index must be an integer" % name)
    return key, index


def _lset_args(args):
    """Validate a kv_lset call: (key, index, value)."""
    key, index = _list_index_args(args, "kv_lset")
    value = _require(args, "value")
    if not isinstance(value, str):
        raise ValueError("kv_lset value must be a string")
    return key, index, value


def _linsert_args(args):
    """Validate a kv_linsert call: (key, where, pivot, element).
    `where` is \"before\" or \"after\", in any case — cinder compares
    it case-insensitively — and is sent as BEFORE or AFTER. Bad
    values fail the call instead of sending a half-formed LINSERT."""
    key = _require(args, "key")
    where = _require(args, "where")
    if not isinstance(where, str) or where.lower() not in ("before", "after"):
        raise ValueError("kv_linsert where must be \"before\" or \"after\"")
    pivot = _require(args, "pivot")
    if not isinstance(pivot, str):
        raise ValueError("kv_linsert pivot must be a string")
    element = _require(args, "element")
    if not isinstance(element, str):
        raise ValueError("kv_linsert element must be a string")
    return key, where.upper(), pivot, element


def _ltrim_args(args):
    """Validate a kv_ltrim call: (key, start, stop). Both bounds
    are required — cinder takes no defaults — and must be integers;
    negative ones count from the end, as in Redis. Bad types fail
    the call instead of sending a half-formed LTRIM."""
    key = _require(args, "key")
    start = _require(args, "start")
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError("kv_ltrim start must be an integer")
    stop = _require(args, "stop")
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError("kv_ltrim stop must be an integer")
    return key, start, stop


# The most indexes one kv_lpos count call returns: count is
# capped, and a count of 0 (every match) fails instead of
# dumping more than this many indexes into one tool result,
# like kv_lrange's cap.
MAX_LPOS_INDEXES = 1000


def _lpos_args(args):
    """Validate a kv_lpos call: (key, element, rank, count,
    maxlen). element must be a string. rank, when given, is a
    non-zero integer (negative counts matches from the tail);
    count, when given, is an integer between 0 and
    MAX_LPOS_INDEXES (0 means every match from the rank-th
    one on); maxlen, when given, is a non-negative integer
    (0 examines the whole list). Bad values fail here as
    invalid params instead of as the server errors cinder
    0.116.0 answers for them."""
    key = _require(args, "key")
    element = _require(args, "element")
    if not isinstance(element, str):
        raise ValueError("kv_lpos element must be a string")
    rank = args.get("rank")
    if rank is not None:
        if isinstance(rank, bool) or not isinstance(rank, int):
            raise ValueError("kv_lpos rank must be an integer")
        if rank == 0:
            raise ValueError("kv_lpos rank must not be 0")
    count = args.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError("kv_lpos count must be an integer")
        if count < 0 or count > MAX_LPOS_INDEXES:
            raise ValueError(
                "kv_lpos count must be between 0 and %d"
                % MAX_LPOS_INDEXES
            )
    maxlen = args.get("maxlen")
    if maxlen is not None:
        if isinstance(maxlen, bool) or not isinstance(maxlen, int):
            raise ValueError("kv_lpos maxlen must be an integer")
        if maxlen < 0:
            raise ValueError("kv_lpos maxlen must not be negative")
    return key, element, rank, count, maxlen


def _call_lpos(client, args):
    """kv_lpos: the index of the rank-th match, or, with count,
    the list of indexes from there on in search order. A bare
    call returns one index, or null for a missing key or no
    match; a count call returns a list, empty for a missing
    key or no match, as cinder 0.116.0 answers. A count of 0
    asks for every match, so an answer wider than
    MAX_LPOS_INDEXES fails instead of dumping a huge list
    into one tool result. A read: the list is untouched, so
    the audit treats it as a read op."""
    _key, _element, _rank, count, _maxlen = _lpos_args(args)
    reply = client.command(*_op_argv("kv_lpos", args))
    if count is None:
        return reply
    indexes = list(reply or [])
    if len(indexes) > MAX_LPOS_INDEXES:
        raise ValueError(
            "kv_lpos returns at most %d indexes; narrow the "
            "count or maxlen" % MAX_LPOS_INDEXES
        )
    return indexes


def _lrem_args(args):
    """Validate a kv_lrem call: (key, count, element). count is
    a required integer — positive removes from the head,
    negative from the tail, 0 removes every match — and
    element must be a string. Bad types fail here as invalid
    params instead of sending a half-formed LREM."""
    key = _require(args, "key")
    count = _require(args, "count")
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError("kv_lrem count must be an integer")
    element = _require(args, "element")
    if not isinstance(element, str):
        raise ValueError("kv_lrem element must be a string")
    return key, count, element


def _lmove_args(args, name="kv_lmove"):
    """Validate a kv_lmove / kv_blmove call: (source,
    destination, from, to). `from` and `to` are "left" or
    "right" in any case — cinder compares them
    case-insensitively — and are sent as LEFT or RIGHT. Bad
    values fail the call instead of sending a half-formed
    LMOVE or BLMOVE."""
    source = _require(args, "source")
    if not isinstance(source, str):
        raise ValueError("%s source must be a string" % name)
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("%s destination must be a string" % name)
    from_side = _require(args, "from")
    if not isinstance(from_side, str) \
            or from_side.lower() not in ("left", "right"):
        raise ValueError(
            "%s from must be \"left\" or \"right\"" % name)
    to_side = _require(args, "to")
    if not isinstance(to_side, str) \
            or to_side.lower() not in ("left", "right"):
        raise ValueError(
            "%s to must be \"left\" or \"right\"" % name)
    return source, destination, from_side.upper(), to_side.upper()


def _blmove_args(args):
    """Validate a kv_blmove call: (timeout, source,
    destination, from, to), the kv_lmove arguments plus the
    blocking timeout (more than 0, at most 4 seconds, the
    kv_blmpop cap). Cinder's syntax puts the timeout last:
    BLMOVE source destination LEFT|RIGHT LEFT|RIGHT timeout."""
    source, destination, from_side, to_side = _lmove_args(
        args, "kv_blmove")
    return (_mpop_timeout(args, "kv_blmove"), source,
            destination, from_side, to_side)


def _brpoplpush_args(args):
    """Validate a kv_brpoplpush call: (timeout, source,
    destination), the kv_rpoplpush arguments plus the
    blocking timeout (more than 0, at most 4 seconds, the
    kv_blmove cap). Cinder's syntax puts the timeout last:
    BRPOPLPUSH source destination timeout."""
    source, destination = _rename_args(args, "kv_brpoplpush")
    return (_mpop_timeout(args, "kv_brpoplpush"), source,
            destination)


def _rename_args(args, name):
    """Validate a kv_rename / kv_renamenx call: (source,
    destination). Both must be strings. Bad values fail the call
    instead of sending a half-formed RENAME or RENAMENX."""
    source = _require(args, "source")
    if not isinstance(source, str):
        raise ValueError("%s source must be a string" % name)
    destination = _require(args, "destination")
    if not isinstance(destination, str):
        raise ValueError("%s destination must be a string" % name)
    return source, destination


def _copy_args(args):
    """Validate a kv_copy call: (source, destination, replace).
    Both keys must be strings and replace, when given, a boolean.
    Bad values fail the call instead of sending a half-formed
    COPY."""
    source, destination = _rename_args(args, "kv_copy")
    replace = args.get("replace", False)
    if not isinstance(replace, bool):
        raise ValueError("kv_copy replace must be true or false")
    return source, destination, replace


def _memory_usage_args(args):
    """Validate a kv_memory_usage call: (key, samples). The key
    must be a string and samples, when given, an integer of 0
    or more — cinder syntax-errors a negative count and refuses
    a non-integer, so both fail here as invalid params instead
    of being stringified into a server error."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_memory_usage key must be a string")
    samples = args.get("samples")
    if samples is not None and (
            isinstance(samples, bool)
            or not isinstance(samples, int) or samples < 0):
        raise ValueError(
            "kv_memory_usage samples must be an integer of 0 "
            "or more")
    return key, samples


# At most this many glob patterns one kv_config_get call
# sends, and at most this many parameter pairs one
# kv_config_set call sends: cinder has twelve parameters, so
# both caps are generous and only stop a runaway call.
MAX_CONFIG_PATTERNS = 1000
MAX_CONFIG_PARAMETERS = 100


def _config_get_args(args):
    """Validate a kv_config_get call: the patterns list,
    defaulting to ["*"] (every parameter). It must be a
    non-empty list of at most MAX_CONFIG_PATTERNS strings;
    the patterns themselves are cinder's to match (glob
    `*`/`?`, case-insensitive, an unmatched pattern
    contributing nothing)."""
    patterns = args.get("patterns", ["*"])
    if not isinstance(patterns, list) or not patterns \
            or len(patterns) > MAX_CONFIG_PATTERNS \
            or not all(isinstance(pattern, str)
                       for pattern in patterns):
        raise ValueError(
            "kv_config_get patterns must be a non-empty list "
            "of at most %d strings" % MAX_CONFIG_PATTERNS)
    return patterns


def _config_set_args(args):
    """Validate a kv_config_set call: [(parameter, value), ...]
    in the order given. `parameters` must be a non-empty
    object of at most MAX_CONFIG_PARAMETERS pairs, names
    strings, values strings or integers (sent as their
    decimal spelling, for max-entries and friends; an empty
    string is a real value — it clears requirepass /
    masterauth). Only the shape is judged here: whether a
    parameter exists, is settable at runtime, or takes the
    value is cinder's call, so its errors stay cinder's.
    Values are never echoed in an error: requirepass and
    masterauth travel through here."""
    parameters = _require(args, "parameters")
    if not isinstance(parameters, dict) or not parameters \
            or len(parameters) > MAX_CONFIG_PARAMETERS:
        raise ValueError(
            "kv_config_set parameters must be a non-empty "
            "object of at most %d parameter/value pairs"
            % MAX_CONFIG_PARAMETERS)
    pairs = []
    for param, value in parameters.items():
        if not isinstance(param, str) or not param:
            raise ValueError(
                "kv_config_set parameter names must be "
                "non-empty strings")
        if isinstance(value, bool) or not isinstance(
                value, (str, int)):
            raise ValueError(
                "kv_config_set values must be strings or "
                "integers")
        pairs.append((param, value if isinstance(value, str)
                      else str(value)))
    return pairs


def _config_result(reply):
    """Shape a CONFIG GET flat [name, value, ...] reply into
    an object, in cinder's parameter order, like
    _hello_result shapes HELLO. Values stay strings, as
    cinder sends them — requirepass and masterauth
    included, in plain text, as cinder (and Redis) answer
    them."""
    flat = list(reply or [])
    return {flat[i]: flat[i + 1]
            for i in range(0, len(flat) - 1, 2)}


# At most this many slow log entries one kv_slowlog_get
# call returns: the default capacity is 128, so the cap
# only bites when slowlog-max-len was raised far past it
# and every entry is asked for at once.
MAX_SLOWLOG_ENTRIES = 1000


def _slowlog_get_args(args):
    """Validate a kv_slowlog_get call: the count, or None
    for cinder's default (the newest 10). A negative count
    means every entry and 0 none, as in cinder; a count
    over MAX_SLOWLOG_ENTRIES fails here as invalid params
    instead of asking for a reply the tool would refuse
    to hand back."""
    count = args.get("count")
    if count is not None and (
            isinstance(count, bool)
            or not isinstance(count, int)
            or count > MAX_SLOWLOG_ENTRIES):
        raise ValueError(
            "kv_slowlog_get count must be an integer of at "
            "most %d (negative for every entry)"
            % MAX_SLOWLOG_ENTRIES)
    return count


def _slowlog_result(reply):
    """Shape a SLOWLOG GET reply — raw [id, timestamp,
    duration-us, argv, client-addr, client-name] entries,
    newest first — into a list of objects, like
    _config_result shapes CONFIG GET. A reply wider than
    MAX_SLOWLOG_ENTRIES (every entry asked for from a log
    whose capacity was raised past the cap) fails instead
    of handing back an unbounded list."""
    entries = list(reply or [])
    if len(entries) > MAX_SLOWLOG_ENTRIES:
        raise ValueError(
            "kv_slowlog_get returns at most %d entries; "
            "pass a count" % MAX_SLOWLOG_ENTRIES)
    return [
        {"id": entry[0], "timestamp": entry[1],
         "duration_us": entry[2],
         "command": list(entry[3]),
         "client_addr": entry[4],
         "client_name": entry[5]}
        for entry in entries
    ]


# At most this many event names one kv_latency_reset call
# names: cinder measures one event ("command"), so the cap
# only refuses a plan that cannot mean anything more.
MAX_LATENCY_RESET_EVENTS = 1000


def _latency_event_args(args, name):
    """Validate a kv_latency_history / kv_latency_graph
    call: the event, a required non-empty string. Whether
    cinder measures it is cinder's to answer — an unknown
    event is an empty HISTORY and a GRAPH error — but a
    missing, empty, or non-string event fails here as
    invalid params and sends nothing."""
    event = _require(args, "event")
    if not isinstance(event, str) or not event:
        raise ValueError(
            "%s event must be a non-empty string" % name)
    return event


def _latency_reset_args(args):
    """Validate a kv_latency_reset call: the event names,
    [] for every event. An events list, when given, must
    be non-empty (an empty list would be ambiguous with
    resetting everything), at most
    MAX_LATENCY_RESET_EVENTS long, and hold only non-empty
    strings; anything else fails as invalid params and
    sends nothing. Unknown and repeated names pass
    through: cinder counts a known event each time it is
    named and an unknown one not at all."""
    events = args.get("events")
    if events is None:
        return []
    if not isinstance(events, list) or not events or \
            len(events) > MAX_LATENCY_RESET_EVENTS or \
            any(not isinstance(event, str) or not event
                for event in events):
        raise ValueError(
            "kv_latency_reset events must be a non-empty "
            "list of at most %d non-empty strings (omit "
            "it to reset every event)"
            % MAX_LATENCY_RESET_EVENTS)
    return list(events)


def _latency_latest_result(reply):
    """Shape a LATENCY LATEST reply — raw [event,
    timestamp, latest-ms, max-ms] rows, one per event
    with samples — into a list of objects, like
    _slowlog_result shapes SLOWLOG GET."""
    return [
        {"event": row[0], "timestamp": row[1],
         "latest_ms": row[2], "max_ms": row[3]}
        for row in (reply or [])
    ]


def _latency_history_result(reply):
    """Shape a LATENCY HISTORY reply — raw [timestamp,
    latency-ms] pairs, oldest first, at most the newest
    160 cinder keeps — into a list of objects."""
    return [
        {"timestamp": pair[0], "latency_ms": pair[1]}
        for pair in (reply or [])
    ]


# At most this many command names one
# kv_latency_histogram call names: cinder answers each
# known command once, so the cap only refuses a plan
# that cannot mean anything more.
MAX_LATENCY_HISTOGRAM_COMMANDS = 1000


def _latency_histogram_args(args):
    """Validate a kv_latency_histogram call: the command
    names, [] for every command with recorded calls. A
    commands list, when given, must be non-empty (an
    empty list would be ambiguous with asking for all),
    at most MAX_LATENCY_HISTOGRAM_COMMANDS long, and
    hold only non-empty strings; anything else fails as
    invalid params and sends nothing. Unknown and
    repeated names pass through: cinder leaves an
    unknown name out and answers a repeated one once."""
    commands = args.get("commands")
    if commands is None:
        return []
    if not isinstance(commands, list) or not commands or \
            len(commands) > MAX_LATENCY_HISTOGRAM_COMMANDS or \
            any(not isinstance(command, str) or not command
                for command in commands):
        raise ValueError(
            "kv_latency_histogram commands must be a "
            "non-empty list of at most %d non-empty "
            "strings (omit it for every command)"
            % MAX_LATENCY_HISTOGRAM_COMMANDS)
    return list(commands)


def _latency_histogram_result(reply):
    """Shape a LATENCY HISTOGRAM reply — the flat
    [name, ["calls", n, "histogram", [bucket-us,
    cumulative-count, ...]], ...] map RESP2 carries —
    into a list of objects, in cinder's answer order
    (COMMAND-table order unasked, asked order named),
    each histogram a list of bucket objects, empty
    buckets already left out by cinder."""
    flat = list(reply or [])
    shaped = []
    for i in range(0, len(flat) - 1, 2):
        entry = flat[i + 1] or []
        buckets = []
        # entry is ["calls", n, "histogram", [flat pairs]]
        pairs = entry[3] if len(entry) > 3 else []
        pairs = list(pairs or [])
        for j in range(0, len(pairs) - 1, 2):
            buckets.append(
                {"bucket_us": pairs[j],
                 "cumulative_count": pairs[j + 1]})
        shaped.append(
            {"command": flat[i],
             "calls": entry[1] if len(entry) > 1 else 0,
             "histogram": buckets})
    return shaped


def _dump_args(args):
    """Validate a kv_dump call: the key, which must be a string.
    A bad value fails the call instead of sending a half-formed
    DUMP."""
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_dump key must be a string")
    return key


def _restore_args(args):
    """Validate a kv_restore call: (key, payload, ttl_ms, replace,
    absttl, idle_time_seconds). The key and payload must be
    strings, ttl_ms (default 0, no expiry — or an absolute Unix
    time in milliseconds under absttl) and idle_time_seconds
    integers of 0 or more, replace and absttl booleans. A freq
    argument is refused here: cinder evicts by LRU, not LFU, and
    answers FREQ with an error, so the tool rejects it as
    invalid params before anything is sent. The payload's
    contents are cinder's to judge."""
    if args.get("freq") is not None:
        raise ValueError(
            "kv_restore does not take freq: cinder evicts by "
            "LRU, not LFU, so it tracks no access frequency")
    key = _require(args, "key")
    if not isinstance(key, str):
        raise ValueError("kv_restore key must be a string")
    payload = _require(args, "payload")
    if not isinstance(payload, str):
        raise ValueError("kv_restore payload must be a string")
    ttl_ms = args.get("ttl_ms", 0)
    if isinstance(ttl_ms, bool) or not isinstance(ttl_ms, int) \
            or ttl_ms < 0:
        raise ValueError(
            "kv_restore ttl_ms must be an integer of 0 or more")
    replace = args.get("replace", False)
    if not isinstance(replace, bool):
        raise ValueError("kv_restore replace must be true or false")
    absttl = args.get("absttl", False)
    if not isinstance(absttl, bool):
        raise ValueError("kv_restore absttl must be true or false")
    idle = args.get("idle_time_seconds")
    if idle is not None and (isinstance(idle, bool)
                             or not isinstance(idle, int)
                             or idle < 0):
        raise ValueError(
            "kv_restore idle_time_seconds must be an integer "
            "of 0 or more")
    return key, payload, ttl_ms, replace, absttl, idle


def _auth_args(args):
    """Validate a kv_auth call: (username or None, password).
    The password is required and must be a string; the username,
    when given, must be a string too. Neither is echoed in an
    error message."""
    password = _require(args, "password")
    if not isinstance(password, str):
        raise ValueError("kv_auth password must be a string")
    username = args.get("username")
    if username is not None and not isinstance(username, str):
        raise ValueError("kv_auth username must be a string")
    return username, password


def _hello_args(args):
    """Validate a kv_hello call: (protover, username, password,
    setname). The protover defaults to 2, the only protocol
    cinder speaks, and must be an integer — any other integer is
    cinder's NOPROTO to give, sent as given. The inline AUTH
    credentials go together or not at all, as strings; setname
    must be a string when given."""
    protover = args.get("protover", 2)
    if isinstance(protover, bool) or not isinstance(protover, int):
        raise ValueError("kv_hello protover must be an integer")
    username = args.get("username")
    password = args.get("password")
    if (username is None) != (password is None):
        raise ValueError(
            "kv_hello username and password go together")
    if username is not None and not isinstance(username, str):
        raise ValueError("kv_hello username must be a string")
    if password is not None and not isinstance(password, str):
        raise ValueError("kv_hello password must be a string")
    setname = args.get("setname")
    if setname is not None and not isinstance(setname, str):
        raise ValueError("kv_hello setname must be a string")
    return protover, username, password, setname


def _hello_result(reply):
    """Shape a HELLO reply — the flat [key, value, ...] array
    RESP2 uses for the handshake map — into an object. Values
    keep their types: proto and id are integers, modules the
    empty list cinder answers."""
    flat = list(reply or [])
    return {flat[i]: flat[i + 1] for i in range(0, len(flat) - 1, 2)}


# The most INFO sections one kv_info call names. Cinder
# emits eight (server, clients since 0.153.0, stats
# since 0.162.0, keyspace, replication, commandstats
# since 0.147.0, latencystats since 0.151.0, errorstats
# since 0.148.0) plus the
# all/default/everything aliases, so
# 16 is generous headroom for duplicates and a future section
# or two without letting a call spray section names.
MAX_INFO_SECTIONS = 16

INFO_SECTION_ALIASES = ("all", "default", "everything")


def _info_sections_arg(args):
    """Validate a kv_info call's section ask: None for the
    whole output, else the lower-cased section names to send
    as INFO <section> [...], duplicates collapsed in ask
    order (cinder 0.146.0 collapses them too and answers in
    canonical order; sending each once keeps the request
    bytes honest). `section` (one name) and `sections` (a
    list) are mutually exclusive. The names themselves are
    judged against the reply by _info_result, since the
    sections present are cinder's to report."""
    section = args.get("section")
    sections = args.get("sections")
    if section is not None and sections is not None:
        raise ValueError(
            "kv_info takes section or sections, not both")
    if sections is not None:
        if (not isinstance(sections, list)
                or not sections
                or len(sections) > MAX_INFO_SECTIONS
                or any(not isinstance(name, str)
                       or not name.strip()
                       for name in sections)):
            raise ValueError(
                "kv_info sections must be a non-empty list "
                "of at most %d non-empty strings"
                % MAX_INFO_SECTIONS)
        names = [name.strip().lower() for name in sections]
    elif section is not None:
        if not isinstance(section, str) or not section.strip():
            raise ValueError(
                "kv_info section must be a non-empty string")
        names = [section.strip().lower()]
    else:
        return None
    return list(dict.fromkeys(names))


def _stat_value(value, required):
    """One commandstats/errorstats/latencystats line's
    value — calls=<n>,usec=<n>,usec_per_call=<x.xx>
    [,rejected_calls=<n>,failed_calls=<n>] (cinder 0.147.0,
    rejected_calls 0.150.0, failed_calls 0.149.0; that is
    the wire order live cinder 0.150.0 answers), count=<n>
    (errorstats, 0.148.0), or p50=<x.xx>,p99=<x.xx>,
    p99.9=<x.xx> (latencystats, 0.151.0; required=None,
    since the percentile set is cinder's to report) — as
    an object of ints/floats. A value that does not parse
    that way, or lacks the required field, stays the
    string cinder sent, so a future field cinder adds
    is reported, not dropped or mangled. A repeated
    field, an empty value, an underscore-grouped number
    (a Python literal spelling, not a wire one), or a
    non-finite float (nan/inf, which JSON cannot carry)
    likewise stays the string cinder sent, rather than
    silently keeping the last duplicate or emitting a
    value no strict JSON reader accepts."""
    parsed = {}
    for pair in value.split(","):
        key, sep, raw = pair.partition("=")
        key = key.strip()
        raw = raw.strip()
        if (not sep or not key or not raw
                or key in parsed or "_" in raw):
            return value
        try:
            parsed[key] = int(raw)
            continue
        except ValueError:
            pass
        try:
            number = float(raw)
        except ValueError:
            return value
        if not math.isfinite(number):
            return value
        parsed[key] = number
    if required is not None and required not in parsed:
        return value
    return parsed


def _info_result(reply, section=None, sections=None):
    """Shape an INFO reply — "# Section" headers over
    field:value lines — into {section: {field: value}},
    section names lower-cased, integer values as integers
    and the rest (cinder_version, role, aof_fsync_policy,
    a replica's slaveN line, ...) as strings. The
    commandstats section's cmdstat_<command> lines (cinder
    0.147.0, rejected_calls since 0.150.0, failed_calls
    since 0.149.0) parse into {"calls", "usec",
    "usec_per_call", "rejected_calls", "failed_calls"}
    objects — a rejected-only line (calls 0, refused at
    the NOAUTH gate, bare HELLO included) included —
    objects (an older line without failed_calls or
    rejected_calls parses without it — absent, never an
    invented zero), the errorstats section's
    errorstat_<CODE> lines (0.148.0) into {"count"}
    objects, and the latencystats section's
    latency_percentiles_usec_<command> lines (0.151.0)
    into {"p50", "p99", "p99.9"} float objects (the
    percentile set as cinder reports it; a command with
    no recorded latency has no line at all, and on an
    older cinder the whole section is absent rather
    than empty or zeroed), each in the order cinder
    reports them. With `section`, answer just that section's
    object; with `sections`, an object holding just those
    sections, in the reply's order (cinder 0.146.0 answers
    canonical server/clients/stats/keyspace/
    replication/commandstats/latencystats/errorstats
    order whatever
    order they
    were asked in, duplicates
    collapsed, unknown names contributing nothing). The
    names were sent server-side, and extracting here keeps
    an older cinder that ignored them and answered
    everything it has giving the same result. An
    "all" / "default" / "everything" anywhere in the ask
    answers the whole object, as in Redis and cinder. A
    named section cinder does not report fails as invalid
    params, whether the reply held the other sections
    (older cinder, or a mixed ask 0.146.0 filtered) or was
    empty (an all-unknown ask filtered down to nothing).
    The clients section's connected_clients /
    blocked_clients (cinder 0.153.0), tracking_clients
    (cinder 0.154.0), watching_clients (cinder
    0.155.0), total_watching_keys (cinder
    0.156.0), total_blocking_keys (cinder
    0.157.0), total_blocking_keys_on_nokey
    (cinder 0.158.0), clients_in_timeout_table
    (cinder 0.159.0, live-verified) and
    client_recent_max_input_buffer (cinder 0.160.0,
    live-verified) and
    client_recent_max_output_buffer (cinder 0.161.0,
    live-verified) come through as the integers
    cinder
    reports — live normal-client counts, blocked the
    subset parked on a blocking command, tracking the
    subset with client tracking on, watching the
    subset with a non-empty WATCH set and
    total_watching_keys the sum of those clients'
    WATCH-set sizes (the same key watched by two
    clients counts twice, a key named twice in one
    WATCH counts once), total_blocking_keys the
    sum of the blocked clients' blocking-key counts
    (the same key blocked on by two clients counts
    twice, a key named twice in one blocking command
    once) and total_blocking_keys_on_nokey the
    subset of that total whose key does not exist
    when INFO runs (an expired key counts as
    missing) and clients_in_timeout_table the
    subset of blocked_clients parked with a finite
    timeout (timeout 0 waits forever and is not in
    the table, as in Redis) and
    client_recent_max_input_buffer the biggest
    pending input buffer, in bytes, among current
    normal client connections (the per-connection
    qbuf: bytes read but not yet executed, the
    running command already consumed) and
    client_recent_max_output_buffer the biggest
    pending output buffer among them (the
    per-connection obl: reply bytes composed but
    not yet written to the socket, the INFO reply
    itself not yet queued); on cinder
    0.160.0 and older
    client_recent_max_output_buffer is absent, as
    client_recent_max_input_buffer is on cinder
    0.159.0 and older, as
    clients_in_timeout_table is on cinder 0.158.0 and
    older, as
    total_blocking_keys_on_nokey is on cinder
    0.157.0 and older, as
    total_blocking_keys is on cinder 0.156.0 and
    older, as
    total_watching_keys is on cinder 0.155.0 and
    older, as
    watching_clients is on a cinder older than
    0.155.0 (older than 0.154.0, tracking_clients
    too), rather
    than an invented zero, on one older than
    0.153.0 the section is simply absent, and asking for
    it fails as not reported like any unreported section.
    The stats section holds (cinder 0.165.0,
    live-verified) instantaneous_ops_per_sec, then
    (cinder 0.166.0, live-verified)
    instantaneous_input_kbps /
    instantaneous_output_kbps as floats, then
    (cinder 0.163.0, live-verified) sync_full /
    sync_partial_ok / sync_partial_err, then
    (cinder 0.164.0,
    live-verified) total_error_replies, ahead of
    (cinder 0.162.0, live-verified)
    total_reads_processed / total_writes_processed,
    then (cinder 0.167.0, live-verified)
    eventloop_cycles, then (cinder 0.168.0,
    live-verified) eventloop_duration_sum, then
    (cinder 0.169.0, live-verified)
    eventloop_duration_cmd_sum, then (cinder
    0.170.0, live-verified)
    instantaneous_eventloop_cycles_per_sec, then
    (cinder 0.171.0, live-verified)
    instantaneous_eventloop_duration_usec, then
    (cinder 0.172.0, live-verified)
    tracking_total_keys / tracking_total_items,
    then (cinder 0.173.0, live-verified)
    tracking_total_prefixes, then (cinder
    0.174.0, live-verified)
    unexpected_error_replies, then (cinder
    0.175.0, live-verified)
    dump_payload_sanitizations, then (cinder
    0.176.0, live-verified)
    total_net_repl_input_bytes /
    total_net_repl_output_bytes, then (cinder
    0.177.0, live-verified)
    instantaneous_input_repl_kbps /
    instantaneous_output_repl_kbps as floats,
    then (cinder 0.178.0, live-verified)
    concurrent_connections_peak, then (cinder
    0.179.0, live-verified) rdb_saves, then
    (cinder 0.180.0, live-verified)
    rdb_changes_since_last_save, then
    (cinder 0.181.0, live-verified)
    rdb_last_bgsave_time_sec, then
    (cinder 0.182.0, live-verified)
    rdb_current_bgsave_time_sec, then
    (cinder 0.183.0, live-verified)
    rdb_last_cow_size, then
    (cinder 0.184.0, live-verified)
    rdb_last_load_keys_expired, then
    (cinder 0.185.0, live-verified)
    rdb_last_load_keys_loaded, then
    (cinder 0.186.0, live-verified)
    aof_enabled, then
    (cinder 0.187.0, live-verified)
    aof_rewrite_in_progress, then
    (cinder 0.188.0, live-verified)
    aof_rewrite_scheduled, then
    (cinder 0.189.0, live-verified)
    aof_last_rewrite_time_sec, then
    (cinder 0.190.0, live-verified)
    aof_current_rewrite_time_sec, then
    (cinder 0.191.0, live-verified)
    aof_last_bgrewrite_status, the rest
    as the integers (that last status
    as the string cinder reports)
    cinder reports, in that wire
    order — sampled ops and net-byte rates (each
    counter's growth since the oldest sample inside
    the last 1.6 s over its age, kbps bytes/sec /
    1024; samples at most every 100 ms, 0 until the
    window spans 100 ms and again once it ages out
    idle), then full syncs served, partial resyncs
    answered +CONTINUE, and partial resyncs refused
    and fallen back to a full sync (each refused one
    also counting in sync_full; PSYNC ? -1 is
    sync_full only), then dispatched commands whose
    reply was a top-level error, counted where
    errorstats sees it (its sum, save a code that
    found that table full; queued at EXEC, unknown
    names under ERR, outside-dispatch errors and
    successes counting nothing), then read/write
    events on client sockets, not commands (a
    pipeline in one read answered in one batch write
    is one of each), then turns of the epoll event
    loop, one per epoll_wait that returns, timeout
    turns included (an idle server advances it about
    ten a second; a signal-interrupted wait counts
    nothing), then the processing time of completed
    cycles in microseconds (a cycle closes just
    before the next epoll_wait, so time blocked in
    the wait counts nothing and an idle sum barely
    moves; the asking INFO's own cycle is still in
    progress, so its duration is not in the sum
    yet), then the command-execution share of that
    processing time in microseconds (each dispatched
    command's execution time summed where
    commandstats times it — queued commands at EXEC,
    replicated commands on the replica, AOF replay
    and outside-dispatch commands, the per-client
    family, transaction control and a blocking
    wait, counting nothing, an unknown name adding
    its tiny time; the asking INFO lands from the
    next INFO on), then the recent cycle rate
    sampled from eventloop_cycles the same way
    (a 16-entry ring fed where the loop turns,
    idle timeout turns included, so an idle
    server reads about ten a second, not 0; the
    asking INFO's own cycle is in the endpoint;
    0 until the window spans 100 ms), then the
    recent average cycle processing time read off
    the same ring (eventloop_duration_sum's growth
    over the window divided by eventloop_cycles'
    growth, the blocked wait excluded, so an idle
    server averages its timeout turns' handling,
    far under the 100 ms wait; 0 until the window
    spans 100 ms), then the CLIENT TRACKING
    table's size counted live off the connection
    table (distinct keys default-mode tracking
    connections have read and not yet had
    invalidated, misses included, the
    per-connection entries behind them, and the
    distinct BCAST prefixes, the shared empty
    prefix included; BCAST connections contribute
    no keys or items, default-mode connections no
    prefixes; a key leaves on invalidation or a
    flush, a prefix survives both, and either
    kind goes with TRACKING OFF, a re-issued
    TRACKING ON, RESET or disconnect), then the
    subset of total_error_replies streamed from
    a primary (a dispatched top-level error
    while a streamed command applies, live or
    full-sync dump, so always a subset of the
    total; a normal client's error counts in
    the total only, outside-dispatch errors and
    AOF replay in neither), then client RESTORE
    payloads put through deep whole-payload
    validation (reaching the parse counts,
    adopted or Bad data format; refused before
    it — BUSYKEY, malformed hex, wrong version
    or checksum, bad arguments — counts nothing,
    as do streamed/AOF RESTOREs and DUMP
    itself), then those replication counters'
    rates sampled from them on the same ring and
    window as the total kbps pair (normal client
    traffic alone leaves both 0.00 while it moves
    the total rates, and the asking INFO, a
    normal client, moves neither endpoint; a
    primary's streamed writes are its output
    repl rate and a replica's its input repl
    rate, with nothing coming back on either),
    then the high-water mark of
    connected_clients (normal clients only,
    replica connections and the outbound
    primary link excluded, a dead connection
    awaiting the sweep not counted; updated in
    the accept loop, not sampled at INFO, so a
    client that connects and disconnects
    between INFO calls still moves it, a
    connection that later becomes a replica
    counts at accept, and the asking INFO's
    own connection can raise it), then
    completed snapshot saves (a SAVE that
    wrote dump.rdb or a BGSAVE whose worker
    landed it, counted where the save
    completes, so a BGSAVE still in flight
    counts nothing yet; a failed save, a
    BGSAVE refused while one is in progress,
    and a snapshot received over the
    replication link count nothing), then
    mutating commands propagated since the
    last snapshot that landed (one per command
    that changed state however many keys it
    touched — a same-value SET counts, a
    refused SET NX, a DEL of a missing key, a
    duplicate SADD, reads and errors count
    nothing, an empty FLUSHALL counts; a SAVE
    clears it, a BGSAVE clears only the
    changes its snapshot held, a failed save
    clears nothing, AOF replay at startup
    counts nothing and a streamed write
    counts on the replica), then how long
    the last BGSAVE took in whole seconds
    (serializing plus the worker's write),
    -1 until a BGSAVE finishes in this
    process (a synchronous SAVE does not
    move it; a BGSAVE that finishes either
    way records its duration, with
    last_bgsave_status saying whether it
    landed; a BGSAVE refused while one is
    in progress records nothing), then how
    long the BGSAVE now in progress has
    been running in whole seconds, -1 when
    none is in progress (0 through its
    first second; a synchronous SAVE does
    not start it, and once the BGSAVE
    finishes, landed or failed, it returns
    to -1 as the last-bgsave time records
    the span), then the byte size of the
    last BGSAVE's serialized snapshot
    buffer — cinder does not fork, so that
    buffer is its copy-on-write
    counterpart, exactly the landed
    dump.rdb size — 0 until a BGSAVE
    finishes in this process (a
    synchronous SAVE writes straight to
    its temp file and does not move it; a
    BGSAVE that finishes either way
    installs its buffer's size, with
    last_bgsave_status saying whether it
    landed; a snapshot received over the
    replication link does not move it),
    then how many keys the snapshot load
    at startup dropped as already
    expired — their TTL had passed while
    the snapshot sat on disk, or a hash
    left with no field once its fields'
    expiries had all passed — 0 when
    there was no snapshot to load, set
    once by that load and never moved
    again in this process (a SAVE or
    BGSAVE is not a load, the AOF replay
    that follows the load is not one
    either, and neither is the command
    stream a replica receives over the
    replication link), then how many keys
    that same startup snapshot load
    actually restored — a key dropped as
    already expired counts in
    rdb_last_load_keys_expired, never
    here, and on a malformed snapshot it
    is the keys restored before the bad
    record — 0 when there was no snapshot
    to load, set once by that load and
    never moved again in this process (a
    SAVE or BGSAVE is not a load, the AOF
    replay that follows the load is not
    one either — keys it restores or
    overwrites do not move it — and
    neither is the command stream a
    replica receives over the replication
    link); the asking
    INFO's request read and its own cycle are
    counted, its reply write is not,
    and kv_config_resetstat zeroes all twelve
    counters, clears the rates' sample windows
    and resets concurrent_connections_peak to
    the connected-client count at the reset,
    not to 0,
    the cycle ring with its counter,
    restarting the in-progress cycle's clock (an
    INFO stats right after reads ops 0, kbps
    0.00/0.00, sync 0/0/0, error replies 0, unexpected
    error replies 0, dump payload sanitizations 0,
    replication bytes 0/0, replication kbps
    0.00/0.00, concurrent_connections_peak the
    connected-client count at the reset,
    rdb_saves 0, rdb_changes_since_last_save,
    rdb_last_bgsave_time_sec,
    rdb_current_bgsave_time_sec,
    rdb_last_cow_size,
    rdb_last_load_keys_expired,
    rdb_last_load_keys_loaded,
    aof_enabled,
    aof_rewrite_in_progress,
    aof_rewrite_scheduled,
    aof_last_rewrite_time_sec,
    aof_current_rewrite_time_sec and
    aof_last_bgrewrite_status standing
    at whatever they held (aof_enabled
    always 1, aof_rewrite_in_progress
    and aof_rewrite_scheduled
    always 0, aof_last_rewrite_time_sec
    and aof_current_rewrite_time_sec
    always -1, aof_last_bgrewrite_status
    always ok),
    events
    1/1, eventloop_cycles at least 1, its own
    cycle plus any idle turns since,
    eventloop_duration_sum only the reset cycle's
    post-reset remainder plus completed cycles
    since, eventloop_duration_cmd_sum only the
    reset call's own execution, and
    instantaneous_eventloop_cycles_per_sec 0 and
    instantaneous_eventloop_duration_usec 0
    unless idle turns since the reset have
    spanned the minimum window), and it leaves
    the tracking totals,
    rdb_changes_since_last_save,
    rdb_last_bgsave_time_sec,
    rdb_current_bgsave_time_sec,
    rdb_last_cow_size,
    rdb_last_load_keys_expired,
    rdb_last_load_keys_loaded,
    aof_enabled,
    aof_rewrite_in_progress,
    aof_rewrite_scheduled,
    aof_last_rewrite_time_sec,
    aof_current_rewrite_time_sec and
    aof_last_bgrewrite_status standing,
    state not statistics. On cinder 0.190.0
    and older aof_last_bgrewrite_status
    is absent rather than invented, as
    aof_current_rewrite_time_sec is on
    cinder 0.189.0 and older, as
    aof_last_rewrite_time_sec is on
    cinder 0.188.0 and older, as
    aof_rewrite_scheduled is on
    cinder 0.187.0 and older, as
    aof_rewrite_in_progress is on
    cinder 0.186.0 and older, as
    aof_enabled is on
    cinder 0.185.0 and older, as
    rdb_last_load_keys_loaded is on
    cinder 0.184.0 and older, as
    rdb_last_load_keys_expired is on
    cinder 0.183.0 and older, as
    rdb_last_cow_size is on
    cinder 0.182.0 and older, as
    rdb_current_bgsave_time_sec is on
    cinder 0.181.0 and older, as
    rdb_last_bgsave_time_sec is on
    cinder 0.180.0 and older, as
    rdb_changes_since_last_save is on
    cinder 0.179.0 and older, as rdb_saves
    is on cinder 0.178.0 and older, as
    concurrent_connections_peak is on cinder
    0.177.0 and older, as
    instantaneous_input_repl_kbps /
    instantaneous_output_repl_kbps are on
    cinder 0.176.0 and older, as
    total_net_repl_input_bytes /
    total_net_repl_output_bytes are on cinder
    0.175.0 and older, as
    dump_payload_sanitizations is on cinder
    0.174.0 and older, as
    unexpected_error_replies is
    on cinder 0.173.0 and older, as
    tracking_total_prefixes is on cinder
    0.172.0, as tracking_total_keys /
    tracking_total_items are on cinder 0.171.0
    and older, as
    instantaneous_eventloop_duration_usec is on
    cinder 0.170.0 and older, as
    instantaneous_eventloop_cycles_per_sec is on
    cinder 0.169.0 and older, as
    eventloop_duration_cmd_sum is on cinder
    0.168.0 and older, as eventloop_duration_sum
    is on cinder 0.167.0 and older, as
    eventloop_cycles is on cinder
    0.166.0 and older, as the kbps pair is on cinder
    0.165.0 and older, as instantaneous_ops_per_sec
    is on
    cinder 0.164.0 and older and total_error_replies
    is on cinder
    0.163.0 and older and the sync counters are on
    0.162.0 and
    older, on 0.161.0 and older the section is
    absent rather than empty or zeroed, and asking
    for it fails as not reported. A value that does not parse
    stays the string sent. The keyspace section's
    keyspace_hits / keyspace_misses /
    expired_keys / evicted_keys counters (cinder 0.144.0)
    and the server section's total_connections_received /
    total_net_input_bytes / total_net_output_bytes counters
    (cinder 0.145.0) come through as the integers cinder
    reports."""
    wanted = _info_sections_arg(
        {"section": section, "sections": sections})
    info = {}
    current = None
    for line in (reply or "").splitlines():
        line = line.strip()
        if not line:
            continue
        if line.startswith("#"):
            current = line.lstrip("#").strip().lower()
            info.setdefault(current, {})
            continue
        field, sep, value = line.partition(":")
        if not sep or current is None:
            continue
        field = field.strip()
        value = value.strip()
        if field.startswith("cmdstat_"):
            value = _stat_value(value, "calls")
        elif field.startswith("errorstat_"):
            value = _stat_value(value, "count")
        elif field.startswith("latency_percentiles_usec_"):
            value = _stat_value(value, None)
        elif field in ("instantaneous_input_kbps",
                       "instantaneous_output_kbps",
                       "instantaneous_input_repl_kbps",
                       "instantaneous_output_repl_kbps"):
            # cinder 0.166.0's two-decimal kbps rates
            # (and 0.177.0's replication pair)
            # parse as floats; a malformed, underscore-
            # grouped or non-finite value stays the
            # string cinder sent.
            if "_" not in value:
                try:
                    number = float(value)
                except ValueError:
                    pass
                else:
                    if math.isfinite(number):
                        value = number
        else:
            try:
                value = int(value)
            except ValueError:
                pass
        info[current][field] = value
    if wanted is None:
        return info
    if any(name in INFO_SECTION_ALIASES for name in wanted):
        return info
    missing = [name for name in wanted if name not in info]
    if missing:
        if info:
            raise ValueError(
                "kv_info section %r is not reported by "
                "cinder (sections in reply: %s)"
                % (missing[0], ", ".join(sorted(info))))
        raise ValueError(
            "kv_info section %r is not reported by cinder"
            % (missing[0],))
    if section is not None:
        return info[wanted[0]]
    return {name: info[name] for name in info
            if name in wanted}


# The connection types CLIENT LIST's TYPE filter accepts
# (cinder 0.133.0); pubsub matches nothing, cinder has no
# pub/sub, but the token is Redis's and cinder accepts it.
CLIENT_TYPES = ("normal", "master", "replica", "pubsub")

# The most connection ids one kv_client_list call filters on,
# and the most connections it returns; a wider list fails
# instead of dumping every connection into one tool result
# (the same cap the key/member lists use).
MAX_CLIENT_IDS = 1000
MAX_CLIENT_LIST = 1000


def _client_list_args(args):
    """Validate a kv_client_list call: (type or None, ids).
    The type, when given, must be one of CLIENT_TYPES (any
    case, sent lowercased); ids, when given, a non-empty list
    of at most MAX_CLIENT_IDS integers — an id no connection
    has matches nothing, as in cinder, so only the type is
    judged here."""
    client_type = args.get("type")
    if client_type is not None:
        if not isinstance(client_type, str) \
                or client_type.lower() not in CLIENT_TYPES:
            raise ValueError(
                "kv_client_list type must be one of %s"
                % ", ".join(CLIENT_TYPES))
        client_type = client_type.lower()
    ids = args.get("ids")
    if ids is None:
        ids = []
    if not isinstance(ids, list) or not ids and "ids" in args:
        raise ValueError(
            "kv_client_list ids must be a non-empty list")
    if len(ids) > MAX_CLIENT_IDS:
        raise ValueError(
            "kv_client_list filters on at most %d ids, got %d"
            % (MAX_CLIENT_IDS, len(ids)))
    for client_id in ids:
        if isinstance(client_id, bool) \
                or not isinstance(client_id, int):
            raise ValueError(
                "kv_client_list ids must be integers")
    return client_type, list(ids)


def _client_setname_args(args):
    """Validate a kv_client_setname call: the name, a required
    string (empty clears the label). Whether the name may
    hold spaces or newlines is cinder's to judge."""
    name = _require(args, "name")
    if not isinstance(name, str):
        raise ValueError("kv_client_setname name must be a string")
    return name


def _client_setinfo_args(args):
    """Validate a kv_client_setinfo call: (attribute, value).
    The attribute must be lib-name or lib-ver, the only two
    Redis accepts (any case, sent lowercased); the value a
    required string (empty clears the label), its contents
    cinder's to judge."""
    attribute = _require(args, "attribute")
    if not isinstance(attribute, str) \
            or attribute.lower() not in ("lib-name", "lib-ver"):
        raise ValueError(
            "kv_client_setinfo attribute must be lib-name "
            "or lib-ver")
    value = _require(args, "value")
    if not isinstance(value, str):
        raise ValueError(
            "kv_client_setinfo value must be a string")
    return attribute.lower(), value


# The connection types CLIENT KILL's TYPE filter accepts
# (cinder 0.134.0): CLIENT LIST's four plus "slave", Redis's
# old name for a replica connection, which cinder accepts
# here (LIST's TYPE does not).
CLIENT_KILL_TYPES = CLIENT_TYPES + ("slave",)


def _client_kill_args(args):
    """Validate a kv_client_kill call: (address, id, type,
    user, addr, laddr, skip_me, max_age_seconds), each None
    when not given. Two forms, as in cinder: `address` alone
    (the old ip:port form) or filters ANDed together. At
    least one selector is required — a bare call, or
    `skip_me` alone, would otherwise be cinder's broadest
    kill (every other connection) arrived at by omission, so
    it fails here and kills nothing; `type: "normal"` says
    the broad kill out loud. `address` cannot combine with
    any filter or with skip_me (cinder's old form has no
    SKIPME: naming its own address kills the caller). id
    must be an integer of 1 or more (cinder answers 0 and
    negatives with "Client ID must be a number"), type one
    of CLIENT_KILL_TYPES (any case, sent lowercased), user /
    addr / laddr non-empty strings (cinder matches them
    exactly; only user "default" ever matches), skip_me a
    boolean, max_age_seconds an integer of 0 or more."""
    address = args.get("address")
    client_id = args.get("id")
    client_type = args.get("type")
    user = args.get("user")
    addr = args.get("addr")
    laddr = args.get("laddr")
    skip_me = args.get("skip_me")
    max_age = args.get("max_age_seconds")
    filters = (client_id, client_type, user, addr, laddr,
               max_age)
    if address is not None:
        if not isinstance(address, str) or not address:
            raise ValueError(
                "kv_client_kill address must be a non-empty "
                "string")
        if any(value is not None for value in filters) \
                or skip_me is not None:
            raise ValueError(
                "kv_client_kill address is the old form and "
                "cannot combine with filters or skip_me")
        return (address, None, None, None, None, None,
                None, None)
    if all(value is None for value in filters):
        raise ValueError(
            "kv_client_kill needs a selector: address, id, "
            "type, user, addr, laddr, or max_age_seconds")
    if client_id is not None and (
            isinstance(client_id, bool)
            or not isinstance(client_id, int)
            or client_id < 1):
        raise ValueError(
            "kv_client_kill id must be an integer of 1 "
            "or more")
    if client_type is not None:
        if not isinstance(client_type, str) \
                or client_type.lower() not in CLIENT_KILL_TYPES:
            raise ValueError(
                "kv_client_kill type must be one of %s"
                % ", ".join(CLIENT_KILL_TYPES))
        client_type = client_type.lower()
    for field, value in (("user", user), ("addr", addr),
                         ("laddr", laddr)):
        if value is not None and (
                not isinstance(value, str) or not value):
            raise ValueError(
                "kv_client_kill %s must be a non-empty string"
                % field)
    if skip_me is not None and not isinstance(skip_me, bool):
        raise ValueError(
            "kv_client_kill skip_me must be true or false")
    if max_age is not None and (
            isinstance(max_age, bool)
            or not isinstance(max_age, int) or max_age < 0):
        raise ValueError(
            "kv_client_kill max_age_seconds must be an "
            "integer of 0 or more")
    return (None, client_id, client_type, user, addr, laddr,
            skip_me, max_age)


# The modes CLIENT PAUSE accepts (cinder 0.135.0): ALL holds
# every command from normal clients, WRITE only writes.
CLIENT_PAUSE_MODES = ("write", "all")


def _client_pause_args(args):
    """Validate a kv_client_pause call: (timeout_ms, mode),
    mode None when not given (cinder defaults to ALL) and
    uppercased when given, as cinder's grammar spells it.
    timeout_ms is required and must be an integer of 0 or
    more fitting in a signed 64-bit integer (cinder answers
    a negative with "timeout is negative" and a non-integer
    or overflowing value with its integer error); 0 is
    allowed and honest: it neither pauses an unpaused
    server nor shortens a pause already running. mode must
    be "write" or "all", any case."""
    timeout_ms = args.get("timeout_ms")
    mode = args.get("mode")
    if isinstance(timeout_ms, bool) \
            or not isinstance(timeout_ms, int) \
            or timeout_ms < 0 \
            or timeout_ms > 9223372036854775807:
        raise ValueError(
            "kv_client_pause timeout_ms must be an integer "
            "of 0 or more")
    if mode is not None:
        if not isinstance(mode, str) \
                or mode.lower() not in CLIENT_PAUSE_MODES:
            raise ValueError(
                "kv_client_pause mode must be one of %s"
                % ", ".join(CLIENT_PAUSE_MODES))
        mode = mode.upper()
    return timeout_ms, mode


# The most BCAST prefixes one kv_client_tracking call sets;
# a wider list fails as invalid params instead of sending a
# huge command (the same cap the key/member lists use).
MAX_TRACKING_PREFIXES = 1000


def _client_enabled_args(args, name):
    """Validate the required `enabled` boolean the CLIENT
    CACHING / NO-EVICT / NO-TOUCH tools take."""
    enabled = args.get("enabled")
    if not isinstance(enabled, bool):
        raise ValueError(
            "%s enabled must be true or false" % name)
    return enabled


def _client_tracking_args(args):
    """Validate a kv_client_tracking call: (enabled,
    redirect_id, bcast, prefixes, optin, optout, noloop).
    enabled is a required boolean; the options only ride
    with enabled true — cinder answers TRACKING OFF with
    options as a syntax error, so they fail here instead and
    change nothing. redirect_id must be an integer of 1 or
    more (cinder answers 0, negatives, and non-integers as a
    syntax error; a well-formed id no connection has is
    cinder's own does-not-exist error, sent as given).
    prefixes needs bcast (cinder: "PREFIX option requires
    BCAST mode to be enabled") and is a list of at most
    MAX_TRACKING_PREFIXES strings, empty string allowed (it
    matches every key, as does bcast with no prefixes).
    optin and optout cannot combine (cinder: "You can't
    specify both OPTIN and OPTOUT")."""
    enabled = _client_enabled_args(args, "kv_client_tracking")
    redirect_id = args.get("redirect_id")
    prefixes = args.get("prefixes")
    flags = {}
    for field in ("bcast", "optin", "optout", "noloop"):
        value = args.get(field)
        if value is not None and not isinstance(value, bool):
            raise ValueError(
                "kv_client_tracking %s must be true or false"
                % field)
        flags[field] = bool(value)
    if not enabled:
        if redirect_id is not None or prefixes is not None \
                or any(flags.values()):
            raise ValueError(
                "kv_client_tracking options need enabled "
                "true")
        return False, None, False, [], False, False, False
    if redirect_id is not None and (
            isinstance(redirect_id, bool)
            or not isinstance(redirect_id, int)
            or redirect_id < 1):
        raise ValueError(
            "kv_client_tracking redirect_id must be an "
            "integer of 1 or more")
    if prefixes is None:
        prefixes = []
    if not isinstance(prefixes, list) \
            or not prefixes and "prefixes" in args:
        raise ValueError(
            "kv_client_tracking prefixes must be a "
            "non-empty list")
    if len(prefixes) > MAX_TRACKING_PREFIXES:
        raise ValueError(
            "kv_client_tracking takes at most %d prefixes, "
            "got %d" % (MAX_TRACKING_PREFIXES, len(prefixes)))
    for prefix in prefixes:
        if not isinstance(prefix, str):
            raise ValueError(
                "kv_client_tracking prefixes must be strings")
    if prefixes and not flags["bcast"]:
        raise ValueError(
            "kv_client_tracking prefixes need bcast true")
    if flags["optin"] and flags["optout"]:
        raise ValueError(
            "kv_client_tracking optin and optout cannot "
            "combine")
    return (True, redirect_id, flags["bcast"], list(prefixes),
            flags["optin"], flags["optout"], flags["noloop"])


# The modes CLIENT REPLY accepts (cinder 0.137.0): ON answers
# every command, OFF answers nothing until ON, SKIP suppresses
# exactly the next command's reply.
CLIENT_REPLY_MODES = ("on", "off", "skip")


def _client_reply_args(args):
    """Validate a kv_client_reply call: the mode, uppercased
    as cinder's grammar spells it. Required, one of
    CLIENT_REPLY_MODES any case (cinder answers anything else
    with a syntax error — when it answers at all: a bad mode
    sent under a reply state this bridge never leaves behind
    would be suppressed, so it fails here instead and sends
    nothing)."""
    mode = args.get("mode")
    if not isinstance(mode, str) \
            or mode.lower() not in CLIENT_REPLY_MODES:
        raise ValueError(
            "kv_client_reply mode must be one of %s"
            % ", ".join(CLIENT_REPLY_MODES))
    return mode.upper()


# The reasons CLIENT UNBLOCK accepts (cinder 0.137.0):
# TIMEOUT answers the blocked client as its own timeout
# would, ERROR answers it -UNBLOCKED.
CLIENT_UNBLOCK_REASONS = ("timeout", "error")


def _client_unblock_args(args):
    """Validate a kv_client_unblock call: (id, reason), reason
    None when not given (cinder defaults to TIMEOUT) and
    uppercased when given. The reason is judged before the
    id, as cinder judges it. id must be an integer fitting in
    a signed 64-bit integer (cinder answers a non-integer or
    overflowing one with its integer error); 0, negatives,
    and ids no blocked client has are cinder's own 0, sent
    as given, so only the type is judged here."""
    reason = args.get("reason")
    if reason is not None:
        if not isinstance(reason, str) \
                or reason.lower() not in CLIENT_UNBLOCK_REASONS:
            raise ValueError(
                "kv_client_unblock reason must be one of %s"
                % ", ".join(CLIENT_UNBLOCK_REASONS))
        reason = reason.upper()
    client_id = args.get("id")
    if isinstance(client_id, bool) \
            or not isinstance(client_id, int) \
            or not -9223372036854775808 <= client_id \
            <= 9223372036854775807:
        raise ValueError(
            "kv_client_unblock id must be an integer")
    return client_id, reason


def _call_client_reply(client, args):
    """kv_client_reply standalone (or one plain-batch op, its
    own connection either way): CLIENT REPLY mode, verified
    by a real reply and answering OK.

    ON answers OK itself, one native command. OFF and SKIP
    answer nothing by design — OFF suppresses every reply
    until ON, SKIP exactly the next one — so they are
    pipelined with a completion marker on the same
    connection and the marker's OK is the reply read back:
    OFF then REPLY ON (the ON answers, even turning replies
    back on), SKIP then a sacrificial PING for the SKIP to
    absorb, then REPLY ON. Acceptance is proven by that OK
    instead of assumed after a timeout, and an answered
    refusal (NOAUTH, where the command never runs and
    nothing is suppressed) raises as usual. The reply state
    dies with the short-lived connection either way; inside
    an atomic kv_batch the queued form (_op_argv) is used
    instead, where each REPLY answers OK as an EXEC element."""
    mode = _client_reply_args(args)
    if mode == "ON":
        return client.command("CLIENT", "REPLY", "ON")
    commands = [["CLIENT", "REPLY", mode]]
    if mode == "SKIP":
        commands.append(["PING"])
    commands.append(["CLIENT", "REPLY", "ON"])
    return client.command_marker(commands)


def _client_trackinginfo_result(reply):
    """Shape a CLIENT TRACKINGINFO reply — the flat
    [flags, [...], redirect, id, prefixes, [...]] array —
    into an object, like _hello_result shapes HELLO."""
    flat = list(reply or [])
    return {flat[i]: flat[i + 1]
            for i in range(0, len(flat) - 1, 2)}


# CLIENT INFO/LIST fields cinder reports as integers; the
# rest (addr, name, flags, cmd, the lib labels, ...) stay
# strings, empty when unset.
_CLIENT_INT_FIELDS = ("id", "fd", "age", "idle", "db", "multi",
                      "qbuf", "obl", "resp", "redir")


def _client_info_result(reply):
    """Shape a CLIENT INFO reply — one space-separated
    key=value line, values never holding spaces (cinder
    refuses labels that would) — into an object. A value may
    hold "=", so each token splits on its first one."""
    info = {}
    for token in (reply or "").split(" "):
        if not token:
            continue
        field, _, value = token.partition("=")
        if field in _CLIENT_INT_FIELDS:
            try:
                value = int(value)
            except ValueError:
                pass
        info[field] = value
    return info


def _client_list_result(reply):
    """Shape a CLIENT LIST reply — one key=value line per
    connection, empty when nothing matches — into a list of
    objects. More than MAX_CLIENT_LIST connections fails
    instead of returning a truncated list."""
    lines = [line for line in (reply or "").split("\n") if line]
    if len(lines) > MAX_CLIENT_LIST:
        raise ValueError(
            "kv_client_list returns at most %d connections; "
            "narrow the type or ids filter" % MAX_CLIENT_LIST)
    return [_client_info_result(line) for line in lines]


# The most keys one kv_migrate call moves; a wider move fails as
# invalid params instead of sending a huge KEYS list (the same cap
# kv_del / kv_exists use).
MAX_MIGRATE_KEYS = 1000

# The longest kv_migrate timeout_ms accepted: cinder waits that
# long for the destination, and the socket to cinder times out
# after 5 seconds, so a longer wait would die as a connection
# error with the outcome unknown instead of cinder's own IOERR
# (the same cap the blocking pops use, in milliseconds).
MAX_MIGRATE_TIMEOUT_MS = 4000


def _migrate_args(args):
    """Validate a kv_migrate call: (host, port, keys,
    use_keys_form, destination_db, timeout_ms, copy, replace,
    auth, auth_user, auth_password). host must be a non-empty string and port an
    integer in 1-65535, the destination cinder will connect to.
    Exactly one of key (one key name) or keys (a list of
    1-MAX_MIGRATE_KEYS key names) names what moves; an empty
    string is not a key name here — on the wire it is the KEYS
    form's placeholder, so cinder answers it with a syntax
    error. destination_db defaults to 0 and must be 0 or more
    (cinder has only database 0, but the destination judges
    that, wrapped as a target error). timeout_ms defaults to
    1000 and must be 0-MAX_MIGRATE_TIMEOUT_MS. copy and replace
    are booleans. auth (a password) and auth_user with
    auth_password are the two destination-login forms and
    cannot combine, as cinder's parser refuses AUTH with
    AUTH2. Bad values fail the call instead of sending a
    half-formed MIGRATE — nothing moves."""
    host = _require(args, "host")
    if not isinstance(host, str) or not host:
        raise ValueError("kv_migrate host must be a non-empty string")
    port = _require(args, "port")
    if isinstance(port, bool) or not isinstance(port, int) \
            or not 1 <= port <= 65535:
        raise ValueError(
            "kv_migrate port must be an integer in 1-65535")
    key = args.get("key")
    keys = args.get("keys")
    if (key is None) == (keys is None):
        raise ValueError(
            "kv_migrate needs exactly one of key or keys")
    if key is not None:
        if not isinstance(key, str) or not key:
            raise ValueError(
                "kv_migrate key must be a non-empty string")
        keys = [key]
    else:
        if not isinstance(keys, list) or not keys:
            raise ValueError(
                "kv_migrate keys must be a list of at least "
                "one key")
        if len(keys) > MAX_MIGRATE_KEYS:
            raise ValueError(
                "kv_migrate moves at most %d keys, got %d"
                % (MAX_MIGRATE_KEYS, len(keys)))
        for name in keys:
            if not isinstance(name, str) or not name:
                raise ValueError(
                    "kv_migrate keys must be non-empty strings")
    destination_db = args.get("destination_db", 0)
    if isinstance(destination_db, bool) \
            or not isinstance(destination_db, int) \
            or destination_db < 0:
        raise ValueError(
            "kv_migrate destination_db must be an integer "
            "of 0 or more")
    timeout_ms = args.get("timeout_ms", 1000)
    if isinstance(timeout_ms, bool) \
            or not isinstance(timeout_ms, int) \
            or not 0 <= timeout_ms <= MAX_MIGRATE_TIMEOUT_MS:
        raise ValueError(
            "kv_migrate timeout_ms must be an integer in "
            "0-%d" % MAX_MIGRATE_TIMEOUT_MS)
    copy = args.get("copy", False)
    if not isinstance(copy, bool):
        raise ValueError("kv_migrate copy must be true or false")
    replace = args.get("replace", False)
    if not isinstance(replace, bool):
        raise ValueError(
            "kv_migrate replace must be true or false")
    auth = args.get("auth")
    auth_user = args.get("auth_user")
    auth_password = args.get("auth_password")
    if auth is not None and (auth_user is not None
                             or auth_password is not None):
        raise ValueError(
            "kv_migrate auth cannot combine with auth_user / "
            "auth_password")
    if auth is not None and not isinstance(auth, str):
        raise ValueError("kv_migrate auth must be a string")
    if (auth_user is None) != (auth_password is None):
        raise ValueError(
            "kv_migrate auth_user and auth_password go "
            "together")
    if auth_user is not None and not isinstance(auth_user, str):
        raise ValueError("kv_migrate auth_user must be a string")
    if auth_password is not None \
            and not isinstance(auth_password, str):
        raise ValueError(
            "kv_migrate auth_password must be a string")
    return (host, port, list(keys), key is None, destination_db,
            timeout_ms, copy, replace, auth, auth_user,
            auth_password)


def _lrange_args(args):
    """Validate a kv_lrange call: (key, start, stop). start defaults
    to 0 and stop to -1, as in Redis. Bad types fail the call instead
    of sending a half-formed LRANGE."""
    key = _require(args, "key")
    start = args.get("start", 0)
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError("kv_lrange start must be an integer")
    stop = args.get("stop", -1)
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError("kv_lrange stop must be an integer")
    return key, start, stop


def _check_lrange_window(client, args):
    """Fail a kv_lrange call whose range would return more than
    MAX_LRANGE_ELEMENTS elements. A range with a negative bound needs
    the list's length first, so it reads LLEN; a range both ends of
    which are non-negative is checked without a round trip. A missing
    key has length 0, so the check passes and the range returns []."""
    key, start, stop = _lrange_args(args)
    if start >= 0 and stop >= 0:
        window = stop - start + 1
    else:
        window = _zrange_window(start, stop, client.command("LLEN", key) or 0)
    if window > MAX_LRANGE_ELEMENTS:
        raise ValueError(
            "kv_lrange returns at most %d elements; narrow the range"
            % MAX_LRANGE_ELEMENTS
        )


def _call_lrange(client, args):
    """kv_lrange: bound the range first (see _check_lrange_window),
    then run LRANGE. A missing key replies as an empty list, which
    becomes []."""
    _check_lrange_window(client, args)
    return list(client.command(*_op_argv("kv_lrange", args)) or [])


# The most fields one kv_hkeys or kv_hvals call returns; a larger
# hash fails instead of dumping a huge hash into one tool result.
MAX_HASH_FIELDS = 1000


# The most members one kv_smembers call returns; a larger set fails
# instead of dumping a huge set into one tool result.
MAX_SMEMBERS = 1000


def _set_members_args(args, name):
    """The member names for an SADD or SREM, as an argv list.
    `members` must be a non-empty list of strings; anything else
    fails the call instead of sending a half-formed command."""
    members = args.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError("%s members must be a non-empty list" % name)
    for member in members:
        if not isinstance(member, str):
            raise ValueError("%s members must be strings" % name)
    return list(members)


def _call_smembers(client, args):
    """kv_smembers: bound the set first with SCARD, then run
    SMEMBERS. A missing key replies as an empty list, which becomes
    []. The SCARD check runs outside a transaction, so an atomic
    batch checks the reply length instead (see _call_batch_atomic)."""
    key = _require(args, "key")
    if (client.command("SCARD", key) or 0) > MAX_SMEMBERS:
        raise ValueError(
            "kv_smembers returns at most %d members; the set is larger"
            % MAX_SMEMBERS
        )
    return list(client.command("SMEMBERS", key) or [])


def _call_hkeys(client, args):
    """kv_hkeys: bound the hash first with HLEN, then run HKEYS. A
    missing key replies as an empty list, which becomes []. The
    HLEN check runs outside a transaction, so an atomic batch
    checks the reply length instead (see _call_batch_atomic)."""
    key = _require(args, "key")
    if (client.command("HLEN", key) or 0) > MAX_HASH_FIELDS:
        raise ValueError(
            "kv_hkeys returns at most %d fields; the hash is larger"
            % MAX_HASH_FIELDS
        )
    return list(client.command("HKEYS", key) or [])


def _call_hvals(client, args):
    """kv_hvals: bound the hash first with HLEN, then run HVALS. A
    missing key replies as an empty list, which becomes []. The
    HLEN check runs outside a transaction, so an atomic batch
    checks the reply length instead (see _call_batch_atomic)."""
    key = _require(args, "key")
    if (client.command("HLEN", key) or 0) > MAX_HASH_FIELDS:
        raise ValueError(
            "kv_hvals returns at most %d values; the hash is larger"
            % MAX_HASH_FIELDS
        )
    return list(client.command("HVALS", key) or [])


def _call_hincrbyfloat(client, args):
    """kv_hincrbyfloat: the field's new value as a number. Cinder
    replies with the value as a bulk string, formatted with %.17g,
    as it does for ZINCRBY scores."""
    return float(client.command(*_op_argv("kv_hincrbyfloat", args)))


def _call_single(client, name, args):
    if name == "kv_keys":
        return _call_keys(client, args)
    if name == "kv_keys_scan":
        return _call_keys_scan(client, args)
    if name == "kv_hscan":
        return _call_hscan(client, args)
    if name == "kv_zscan":
        return _call_zscan(client, args)
    if name == "kv_sscan":
        return _call_sscan(client, args)
    if name == "kv_hkeys":
        return _call_hkeys(client, args)
    if name == "kv_hvals":
        return _call_hvals(client, args)
    if name == "kv_hincrbyfloat":
        return _call_hincrbyfloat(client, args)
    if name == "kv_xrange":
        return _call_xrange(client, args)
    if name == "kv_xrevrange":
        return _call_xrevrange(client, args)
    if name == "kv_xread":
        return _call_xread(client, args)
    if name == "kv_xreadgroup":
        return _call_xreadgroup(client, args)
    if name == "kv_xpending":
        return _call_xpending(client, args)
    if name == "kv_xgroup_create":
        return _call_xgroup_create(client, args)
    if name == "kv_xack":
        return _call_xack(client, args)
    if name == "kv_xclaim":
        return _call_xclaim(client, args)
    if name == "kv_xdel":
        return _call_xdel(client, args)
    if name == "kv_xautoclaim":
        return _call_xautoclaim(client, args)
    if name == "kv_xgroup_setid":
        return _call_xgroup_setid(client, args)
    if name == "kv_xgroup_destroy":
        return _call_xgroup_destroy(client, args)
    if name == "kv_xgroup_delconsumer":
        return _call_xgroup_delconsumer(client, args)
    if name == "kv_xgroup_createconsumer":
        return _call_xgroup_createconsumer(client, args)
    if name == "kv_xinfo_stream":
        return _call_xinfo_stream(client, args)
    if name == "kv_xinfo_groups":
        return _call_xinfo_groups(client, args)
    if name == "kv_xinfo_consumers":
        return _call_xinfo_consumers(client, args)
    if name == "kv_info":
        return _info_result(
            client.command(*_op_argv(name, args)),
            args.get("section"), args.get("sections"))
    if name == "kv_hello":
        return _hello_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_client_info":
        return _client_info_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_client_list":
        return _client_list_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_client_trackinginfo":
        return _client_trackinginfo_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_client_reply":
        return _call_client_reply(client, args)
    if name == "kv_config_get":
        return _config_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_slowlog_get":
        return _slowlog_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_latency_latest":
        return _latency_latest_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_latency_history":
        return _latency_history_result(
            client.command(*_op_argv(name, args)))
    if name == "kv_latency_histogram":
        return _latency_histogram_result(
            client.command(*_op_argv(name, args)))
    if name in ("kv_sort", "kv_sort_ro"):
        return _call_sort(client, args, name)
    if name == "kv_smembers":
        return _call_smembers(client, args)
    if name == "kv_hgetall":
        return _hgetall_result(
            client.command("HGETALL", _require(args, "key")) or []
        )
    if name == "kv_lrange":
        return _call_lrange(client, args)
    if name == "kv_zadd":
        return _call_zadd(client, args)
    if name == "kv_zscore":
        return _call_zscore(client, args)
    if name == "kv_zmscore":
        return _call_zmscore(client, args)
    if name == "kv_zunion":
        return _call_zunion(client, args)
    if name == "kv_zinter":
        return _call_zinter(client, args)
    if name == "kv_zintercard":
        return _call_zintercard(client, args)
    if name == "kv_zdiff":
        return _call_zdiff(client, args)
    if name == "kv_zunionstore":
        return _call_zunionstore(client, args)
    if name == "kv_zinterstore":
        return _call_zinterstore(client, args)
    if name == "kv_zdiffstore":
        return _call_zdiffstore(client, args)
    if name == "kv_zincrby":
        return _call_zincrby(client, args)
    if name == "kv_zrange":
        return _call_zrange(client, args)
    if name == "kv_zrevrange":
        return _call_zrevrange(client, args)
    if name == "kv_zrangebyscore":
        return _call_zrangebyscore(client, args)
    if name == "kv_zrevrangebyscore":
        return _call_zrevrangebyscore(client, args)
    if name == "kv_zrangebylex":
        return _call_zrangebylex(client, args)
    if name == "kv_zrevrangebylex":
        return _call_zrevrangebylex(client, args)
    if name == "kv_zcount":
        return _call_zcount(client, args)
    if name == "kv_zrevrank":
        return _call_zrevrank(client, args)
    if name in ("kv_zpopmin", "kv_zpopmax"):
        return _call_zpop(client, args, name)
    if name == "kv_zmpop":
        return _call_zmpop(client, args)
    if name == "kv_bzmpop":
        return _call_bzmpop(client, args)
    if name == "kv_lmpop":
        return _call_lmpop(client, args)
    if name == "kv_blmpop":
        return _call_blmpop(client, args)
    if name in ("kv_blpop", "kv_brpop",
                "kv_bzpopmin", "kv_bzpopmax"):
        return _call_bpop(client, args, name)
    if name == "kv_zrandmember":
        return _call_zrandmember(client, args)
    if name == "kv_hrandfield":
        return _call_hrandfield(client, args)
    if name == "kv_object":
        return _call_object(client, args)
    if name == "kv_smismember":
        return _call_smismember(client, args)
    if name == "kv_srandmember":
        return _call_srandmember(client, args)
    if name == "kv_spop":
        return _call_spop(client, args)
    if name in ("kv_lpop", "kv_rpop"):
        return _call_lpop(client, args, name)
    if name == "kv_lpos":
        return _call_lpos(client, args)
    if name == "kv_sdiff":
        return _call_sdiff(client, args)
    if name == "kv_sdiffstore":
        return _call_sdiffstore(client, args)
    if name == "kv_sinter":
        return _call_sinter(client, args)
    if name == "kv_sinterstore":
        return _call_sinterstore(client, args)
    if name == "kv_sintercard":
        return _call_sintercard(client, args)
    if name == "kv_sunion":
        return _call_sunion(client, args)
    if name == "kv_sunionstore":
        return _call_sunionstore(client, args)
    if name == "kv_smove":
        return _call_smove(client, args)
    if name == "kv_geodist":
        return _call_geodist(client, args)
    if name == "kv_geopos":
        return _call_geopos(client, args)
    if name == "kv_geohash":
        return _call_geohash(client, args)
    if name == "kv_geosearch":
        return _call_geosearch(client, args)
    if name == "kv_geosearchstore":
        return _call_geosearchstore(client, args)
    if name in ("kv_georadius", "kv_georadiusbymember",
                "kv_georadius_ro", "kv_georadiusbymember_ro"):
        return _call_georadius(client, args, name)
    return client.command(*_op_argv(name, args))
