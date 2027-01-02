"""Prompt definitions for cinder-mcp.

Prompts are reusable starting points an MCP client can fetch: the
server fills them with live data from cinder and hands the client a
ready-to-send message. keyspace-summary samples cinder's INFO output
and lists the keys matching a pattern, then asks the model to check
what looks off: keys with no expiry, keys that should not be there,
and keys worth reading in full. key-deep-dive inspects one key in
detail — its type, TTL, size, a sample of its value, and the keys
related to it — and asks the model to judge whether that one key
looks healthy. ttl-audit scans the keyspace, groups every key by how
soon it expires, and asks the model to flag keys expiring soon and
keys with no expiry that the operator should act on. cleanup-plan
inspects the live keyspace — INFO, KEYS, and a per-key TTL, type,
and size sample — classifies every key as safe to delete, expiring
soon, risky to delete without confirmation, or keep, and asks the
model to turn that into a concrete cleanup plan with exact kv_del
calls. keyspace-health is the one-view health report: total keys,
type breakdown, keys without TTL, soonest-expiring keys, the
largest keys, and a short list of recommended actions. write-safety
audits a proposed write plan — a JSON list of kv_batch-shaped ops —
against the live keyspace before anything runs: it flags overwrites
of keys that never expire, overwrites of large keys, SETs, MSETs,
SETEXes and GETSETs that would destroy a list, set, or hash, GETDELs
that would delete a key that never expires, INCRs and DECRs that
would fail on a non-integer or a container, LSETs on a missing key
or with an index out of range, LSETs and LINSERTs on a container,
HINCRBYs that would fail
on a non-integer field or a container, HINCRBYFLOATs that would fail
on a non-float field or a container, HEXPIREs that would delete
fields at once or fail on a bad timeout, condition, or container,
HPERSISTs that would strip a field's expiry, PERSISTs that
would strip a key's expiry so it never expires, and FLUSHDBs /
FLUSHALLs that would delete every key in the database, XADDs that would
fail on a container or trim entries off a stream, GEORADIUSes and
GEORADIUSBYMEMBERs that would store their hits at a destination —
a plain GEORADIUS is a read, and GEOSEARCH is a read too — and
GEOSEARCHSTOREs that would store their hits at a destination,
overwriting it whatever it held, clearing its TTL, or deleting it
on an empty result, and
EXPIREs with a bad timeout, then asks the model for a go/no-go
per risky op. SETNX never
writes to a key that already exists, so the audit reports it as a
safe no-op there and a new key with no expiry elsewhere. ttl-renewal plans
renewing the TTLs of keys that are expiring soon or have no expiry:
it reads live TTLs, flags keys that are already expired or missing,
and proposes one kv_expire renewal per key up to a safety cap,
without ever printing a value. key-migration plans moving keys
matching a pattern to a new prefix: it audits each key's type, size,
and TTL, checks whether the target name already exists and with
what type, and lays out the ordered move steps — every ready key
moves with one atomic kv_rename call, whatever type it holds,
keeping the source's TTL and deleting the source, so there is no
read plus a write, no kv_expire to re-apply the TTL, and no kv_del
— without ever printing a value. The move itself is atomic; the
honest limit is the gap between the audit and the move, and the
prompt says so.
"""

import bisect
import json
import math
import re
import time

from .resp import RespError, encode_command
from .scan import DEFAULT_SCAN_BATCH_SIZE, iter_keys
from .tools import (MAX_GEOSEARCH_MEMBERS, MAX_SORT_ELEMENTS,
                    MAX_XPENDING_ENTRIES,
                    _client_enabled_args, _client_kill_args,
                    _client_list_result, _client_pause_args,
                    _client_reply_args, _client_tracking_args,
                    _client_unblock_args, _config_result,
                    _config_set_args,
                    _del_exists_keys_args, _flush_mode,
                    _latency_reset_args, _xack_args,
                    _xadd_args,
                    _xautoclaim_args, _xclaim_args, _xdel_args,
                    _xgroup_create_args, _xgroup_createconsumer_args,
                    _xgroup_delconsumer_args,
                    _xgroup_destroy_args, _xgroup_setid_args,
                    _xinfo_groups_result,
                    _migrate_args, _restore_args, _sort_args,
                    _xreadgroup_args, _xtrim_args)

# Keys per batch when ttl-audit and cleanup-plan scan the keyspace.
# The prompts process one batch at a time and keep only bounded
# result lists, so a huge keyspace never becomes a huge prompt.
PROMPT_SCAN_BATCH_SIZE = DEFAULT_SCAN_BATCH_SIZE

# A string sample longer than this is truncated in the prompt text.
MAX_SAMPLE_CHARS = 200

# At most this many related keys are listed in the prompt text.
MAX_RELATED_KEYS = 20

# At most this many soonest-expiring keys are listed in the ttl-audit.
MAX_SOON_KEYS = 10

# At most this many no-expiry keys are listed in the ttl-audit.
MAX_NO_EXPIRY_KEYS = 20

# At most this many keys are listed per section in the cleanup-plan.
MAX_CLEANUP_KEYS = 20

# At most this many keys are listed per section in the
# keyspace-health report: no-expiry keys, soonest-expiring keys,
# largest string keys, largest container keys.
MAX_HEALTH_KEYS = 10

# At most this many ops in a write plan are audited; the rest are
# counted as not audited, so a huge plan never becomes a huge
# prompt. Ops are audited in plan order.
MAX_WRITE_SAFETY_OPS = 50

# Default target TTL for a ttl-renewal plan, in seconds (1 day):
# keys expiring sooner than this are proposed for renewal to it.
DEFAULT_RENEWAL_TARGET_TTL = 86400

# Default safety cap on how many keys a ttl-renewal plan covers:
# renewals plus first-expiry keys, combined.
DEFAULT_RENEWAL_MAX_KEYS = 20

# The largest max_keys a ttl-renewal plan accepts. The cap is a
# safety bound on a plan an operator runs by hand, so it stays
# small enough to read; narrow the pattern or pass an explicit
# keys list instead of raising it.
MAX_RENEWAL_MAX_KEYS = 100

# At most this many keys are listed in the ttl-renewal report's
# already-fine and missing-or-expired sections.
MAX_RENEWAL_LISTED = 10

# Default safety cap on how many ready keys a key-migration plan
# covers: the plan lists the ready keys, soonest in key order, and
# counts the rest as not covered, so the prompt text stays bounded
# however large the keyspace is.
DEFAULT_MIGRATION_MAX_KEYS = 20

# The largest max_keys a key-migration plan accepts. The cap is a
# safety bound on a plan an operator runs by hand, so it stays
# small enough to read; narrow the pattern instead of raising it.
MAX_MIGRATION_MAX_KEYS = 100

# At most this many keys are listed in the key-migration report's
# overwrite, conflict, self-mapping, and missing-or-expired
# sections. Those sections are warnings, not the plan itself, so
# they are bounded separately from the max_keys cap and the rest
# are counted.
MAX_MIGRATION_FLAGGED_LISTED = 10

# Ops a write plan may contain that actually write. Read ops in a
# plan are not audited: they change nothing, so there is nothing
# to flag about them. kv_keys_scan is a read too, but it is not a
# kv_batch op at all, so it lands in the unparseable list instead.
WRITE_SAFETY_WRITE_OPS = (
    "kv_set", "kv_del", "kv_flushdb", "kv_flushall",
    "kv_incr", "kv_expire",
    "kv_pexpire", "kv_expireat", "kv_pexpireat", "kv_persist",
    "kv_mset", "kv_setnx", "kv_setex", "kv_getset", "kv_getdel",
    "kv_append", "kv_decr", "kv_decrby", "kv_getex", "kv_setrange",
    "kv_setbit", "kv_bitop", "kv_bitfield",
    "kv_hsetnx", "kv_hincrby", "kv_hincrbyfloat",
    "kv_hexpire", "kv_hpexpire", "kv_hexpireat", "kv_hpexpireat",
    "kv_hpersist",
    "kv_hset", "kv_hmset", "kv_hdel",
    "kv_zpopmin", "kv_zpopmax", "kv_zmpop", "kv_bzmpop",
    "kv_bzpopmin", "kv_bzpopmax",
    "kv_zadd", "kv_zrem", "kv_zincrby",
    "kv_zremrangebyscore", "kv_zremrangebyrank", "kv_zremrangebylex",
    "kv_zunionstore", "kv_zinterstore", "kv_zdiffstore",
    "kv_pfadd", "kv_pfmerge",
    "kv_geoadd",
    "kv_sadd", "kv_srem", "kv_spop", "kv_sdiffstore",
    "kv_sinterstore", "kv_sunionstore", "kv_smove",
    "kv_georadius", "kv_georadiusbymember", "kv_geosearchstore",
    "kv_sort", "kv_restore", "kv_migrate", "kv_client_kill",
    "kv_client_pause", "kv_client_unpause",
    "kv_client_tracking", "kv_client_caching",
    "kv_client_no_evict", "kv_client_no_touch",
    "kv_client_reply", "kv_client_unblock", "kv_config_set",
    "kv_config_resetstat",
    "kv_slowlog_reset", "kv_latency_reset",
    "kv_lset", "kv_linsert",
    "kv_lpush", "kv_rpush", "kv_lpop", "kv_rpop", "kv_lmpop", "kv_blmpop",
    "kv_blpop", "kv_brpop",
    "kv_lpushx", "kv_rpushx", "kv_ltrim", "kv_lrem", "kv_lmove",
    "kv_blmove", "kv_rpoplpush", "kv_brpoplpush",
    "kv_rename", "kv_renamenx", "kv_copy", "kv_unlink",
    "kv_xadd", "kv_xreadgroup", "kv_xgroup_create", "kv_xack",
    "kv_xclaim", "kv_xdel", "kv_xautoclaim", "kv_xgroup_setid", "kv_xgroup_destroy",
    "kv_xgroup_delconsumer", "kv_xgroup_createconsumer",
    "kv_xtrim",
)
WRITE_SAFETY_READ_OPS = ("kv_get", "kv_mget", "kv_keys", "kv_keys_scan",
                         "kv_dbsize", "kv_lastsave", "kv_info", "kv_bgsave",
                         "kv_randomkey",
                         "kv_select", "kv_reset", "kv_auth", "kv_hello",
                         "kv_client_id", "kv_client_info",
                         "kv_client_list", "kv_client_setname",
                         "kv_client_getname", "kv_client_setinfo",
                         "kv_client_trackinginfo",
                         "kv_client_getredir", "kv_client_help",
                         "kv_memory_usage", "kv_memory_help",
                         "kv_config_get", "kv_config_help",
                         "kv_slowlog_get", "kv_slowlog_len",
                         "kv_slowlog_help",
                         "kv_latency_latest",
                         "kv_latency_history",
                         "kv_latency_graph",
                         "kv_latency_doctor",
                         "kv_latency_histogram",
                         "kv_latency_help",
                         "kv_sort_ro", "kv_dump",
                         "kv_ttl", "kv_pttl",
                         "kv_exists", "kv_type",
                         "kv_strlen", "kv_getrange", "kv_getbit",
                         "kv_bitcount", "kv_hscan",
                         "kv_hget", "kv_hgetall", "kv_hlen", "kv_hmget",
                         "kv_hexists", "kv_hstrlen", "kv_hrandfield",
                         "kv_hkeys", "kv_hvals",
                         "kv_httl", "kv_hpttl",
                         "kv_zrandmember", "kv_zscan", "kv_zrangebylex",
                         "kv_zrevrangebylex",
                         "kv_zrange", "kv_zrangebyscore", "kv_zrank",
                         "kv_zrevrank", "kv_zcard", "kv_zcount", "kv_zscore",
                         "kv_zrevrange", "kv_zrevrangebyscore",
                         "kv_zlexcount", "kv_zmscore", "kv_zunion",
                         "kv_zinter", "kv_zintercard", "kv_zdiff", "kv_pfcount",
                         "kv_geodist", "kv_geopos", "kv_geohash",
                         "kv_geosearch", "kv_georadius_ro",
                         "kv_georadiusbymember_ro",
                         "kv_lindex", "kv_llen", "kv_lrange", "kv_lpos", "kv_sscan",
                         "kv_scard", "kv_sismember", "kv_smembers",
                         "kv_object", "kv_smismember", "kv_srandmember",
                         "kv_sdiff", "kv_sinter", "kv_sintercard", "kv_sunion",
                         "kv_xrange", "kv_xrevrange", "kv_xlen", "kv_xread",
                         "kv_xpending", "kv_xinfo_stream", "kv_xinfo_groups",
                         "kv_xinfo_consumers")

# A largest-string recommendation only fires when the biggest string
# is at least this many bytes, and a largest-container one when the
# biggest container holds at least this many elements: below that,
# the largest key is unremarkable and not worth an action.
HEALTH_BIG_STRING_BYTES = 1024
HEALTH_BIG_CONTAINER_ELEMENTS = 100

# TTL bucket boundaries, in seconds: under 1 hour, under 1 day,
# under 1 week, over 1 week. Keys with TTL -1 have no expiry.
BUCKET_BOUNDS = (3600, 86400, 604800)

# Cleanup-plan classification thresholds, in seconds. A key expiring
# within the hour dies on its own almost immediately, so deleting it
# early changes nothing; a key expiring within a day needs a renew-or-
# let-go decision; anything longer-lived is kept by default.
CLEANUP_SAFE_TTL = 3600
CLEANUP_SOON_TTL = 86400

# Name segments that suggest a key holds temporary data: a no-expiry
# key in one of these namespaces is flagged as likely stale, but it
# still needs a human to confirm the delete — the name is a hint, not
# proof the key is safe to drop.
TEMP_NAME_HINTS = ("cache", "tmp", "temp", "session", "sess", "lock", "rate")

PROMPTS = [
    {
        "name": "keyspace-summary",
        "description": (
            "Summarize the current cinder keyspace and suggest what to "
            "check next: which keys to read, which may be stale, and "
            "which look out of place."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to include (* and ?). Defaults to all keys.",
                "required": False,
            },
        ],
    },
    {
        "name": "key-deep-dive",
        "description": (
            "Deep dive on one key: its type, TTL, size, a sample of its "
            "value, and the keys related to it, and what looks off about it."
        ),
        "arguments": [
            {
                "name": "key",
                "description": "The key to inspect.",
                "required": True,
            },
        ],
    },
    {
        "name": "ttl-audit",
        "description": (
            "Audit TTLs across the keyspace: bucket keys by how soon "
            "they expire, list the soonest-expiring keys and the keys "
            "with no expiry, and flag what the operator should act on."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to include (* and ?). Defaults to all keys.",
                "required": False,
            },
        ],
    },
    {
        "name": "cleanup-plan",
        "description": (
            "Plan a keyspace cleanup: inspect the live keyspace, "
            "classify every key as safe to delete, expiring soon, "
            "risky to delete without confirmation, or keep, and "
            "produce a concrete cleanup plan with exact kv_del calls."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to include (* and ?). Defaults to all keys.",
                "required": False,
            },
        ],
    },
    {
        "name": "keyspace-health",
        "description": (
            "Report keyspace health in one view: total keys, type "
            "breakdown, keys without TTL, soonest-expiring keys, "
            "largest keys, and a short list of recommended actions."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to include (* and ?). Defaults to all keys.",
                "required": False,
            },
        ],
    },
    {
        "name": "write-safety",
        "description": (
            "Audit a proposed write plan against the live keyspace "
            "before it runs: flag overwrites of keys that never "
            "expire, overwrites of large keys, SETs, MSETs, SETEXes "
            "and GETSETs that would destroy a container, GETDELs "
            "that would delete a key that never expires, INCRs and "
            "DECRs that would fail, HINCRBYs that would fail on a "
            "non-integer field or a container, HINCRBYFLOATs that "
            "would fail on a non-float field or a container, "
            "HSETNXes that would fail on a container, SADDs, HSETs, "
            "ZADDs, HDELs, SREMs, ZREMs, ZINCRBYs, LPUSHes, RPUSHes, "
            "LPOPs and RPOPs that would fail on a container, APPENDs that "
            "would fail, SETBITs that would fail on a container or "
            "with a bad offset, BITOPs that would fail on a container "
            "or overwrite a key that never expires, BITFIELDs that "
            "would fail on a container or with a bad offset or a bad "
            "value, GETEXes that "
            "would change or remove a TTL, "
            "ZPOPs that would drain a sorted set, SPOPs that would "
            "drain a set, HDELs, SREMs and "
            "ZREMs that would remove every field or member of a "
            "container, LPOPs and RPOPs that would drain a "
            "list, ZREMRANGEBYSCOREs, "
            "ZREMRANGEBYRANKs and ZREMRANGEBYLEXes that would drain "
            "one, LPUSHXes and "
            "RPUSHXes that would fail on a container, LTRIMs that "
            "would delete a list outright, LMOVEs that would fail "
            "on a container or drain a source list, PFADDs that "
            "would fail on a plain string or a container, PFMERGEs "
            "that would discard a destination's registers or fail "
            "on a plain string or a container, GEOADDs that would "
            "fail on a key that is not a sorted set or move "
            "members of a geo set, GEORADIUSes and "
            "GEORADIUSBYMEMBERs that would store their hits at a "
            "destination, overwriting it whatever it held, clearing "
            "its TTL, or deleting it on an empty result — a plain "
            "GEORADIUS is a read, and GEOSEARCH, GEORADIUS_RO and "
            "GEORADIUSBYMEMBER_RO are reads too — "
            "GEOSEARCHSTOREs that would store their hits at a "
            "destination, overwriting it whatever it held, clearing "
            "its TTL, or deleting it on an empty result, XADDs that "
            "would fail on a container or trim entries off a stream, "
            "XREADGROUPs that would fail on a missing key or group "
            "or deliver new entries into a group's pending list, "
            "XGROUP CREATEs that would fail on a missing key or a "
            "group that already exists, XACKs that would fail on a "
            "missing key or group, XDELs that would delete entries "
            "of a stream, XCLAIMs that would fail on a missing key "
            "or group, XAUTOCLAIMs that would fail on a missing key "
            "or group or move pending entries to another consumer, "
            "XTRIMs that would fail on a "
            "container or delete a stream outright, "
            "and EXPIREs with "
            "a bad timeout, and give a go/no-go per risky op. Read "
            "ops in the plan are not audited — XRANGE, XREVRANGE, "
            "XLEN, XREAD and XPENDING are reads, like GET."
        ),
        "arguments": [
            {
                "name": "plan",
                "description": (
                    "JSON array of kv_batch-shaped ops to audit, e.g. "
                    '[{"op": "kv_set", "key": "user:1", "value": "x"}, '
                    '{"op": "kv_del", "key": "cache:old"}]. At most 50 '
                    "ops are audited."
                ),
                "required": True,
            },
        ],
    },
    {
        "name": "ttl-renewal",
        "description": (
            "Plan TTL renewals: read live TTLs for a key pattern or "
            "an explicit list of keys, flag keys that are already "
            "expired or missing and keys with no expiry, and propose "
            "one kv_expire renewal per key up to a safety cap, "
            "renewing each key to a configurable target TTL."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to include (* and ?). Defaults to all keys. Ignored when keys is given.",
                "required": False,
            },
            {
                "name": "keys",
                "description": (
                    "JSON array of exact key names to plan renewals "
                    "for, e.g. '[\"session:1\", \"cache:x\"]'. "
                    "Overrides pattern when given."
                ),
                "required": False,
            },
            {
                "name": "target_ttl",
                "description": (
                    "TTL in seconds to renew each key to. Defaults "
                    "to 86400 (1 day)."
                ),
                "required": False,
            },
            {
                "name": "max_keys",
                "description": (
                    "Safety cap: at most this many keys are covered "
                    "by the plan. Defaults to 20, at most 100."
                ),
                "required": False,
            },
        ],
    },
    {
        "name": "key-migration",
        "description": (
            "Plan migrating keys matching a pattern to a new prefix: "
            "audit each key's type, size, and TTL, flag target "
            "names that already exist, and lay out the ordered "
            "move steps — every ready key moves with one atomic "
            "kv_rename call, whatever type it holds, keeping the "
            "source's TTL and deleting the source — up to a safety "
            "cap."
        ),
        "arguments": [
            {
                "name": "pattern",
                "description": "Glob pattern of keys to migrate (* and ?). Defaults to all keys.",
                "required": False,
            },
            {
                "name": "target_prefix",
                "description": (
                    "The prefix migrated keys get, e.g. 'v2:': a key "
                    "'old:user:1' matching pattern 'old:*' migrates "
                    "to 'v2:user:1'."
                ),
                "required": True,
            },
            {
                "name": "max_keys",
                "description": (
                    "Safety cap: at most this many ready keys are "
                    "covered by the plan. Defaults to 20, at most 100."
                ),
                "required": False,
            },
        ],
    },
]


def _prompt_def(name):
    for prompt in PROMPTS:
        if prompt["name"] == name:
            return prompt
    raise ValueError("unknown prompt: %s" % name)


def get_prompt(client, name, arguments):
    """Build one prompt's messages from live cinder data. Returns the
    MCP prompts/get result dict: description plus a list of messages."""
    arguments = arguments or {}
    if name == "keyspace-summary":
        return _keyspace_summary(client, arguments)
    if name == "key-deep-dive":
        return _key_deep_dive(client, arguments)
    if name == "ttl-audit":
        return _ttl_audit(client, arguments)
    if name == "cleanup-plan":
        return _cleanup_plan(client, arguments)
    if name == "keyspace-health":
        return _keyspace_health(client, arguments)
    if name == "write-safety":
        return _write_safety(client, arguments)
    if name == "ttl-renewal":
        return _ttl_renewal(client, arguments)
    if name == "key-migration":
        return _key_migration(client, arguments)
    raise ValueError("unknown prompt: %s" % name)


def _keyspace_summary(client, arguments):
    pattern = arguments.get("pattern", "*")
    info = client.command("INFO")
    keys = client.command("KEYS", pattern)
    if keys is None:
        keys = []
    lines = [
        "Here is the current state of the cinder keyspace.",
        "",
        "Server info:",
        info.strip() if info else "(no INFO output)",
        "",
        "Keys matching %r (%d):" % (pattern, len(keys)),
    ]
    if keys:
        lines.extend("- %s" % key for key in sorted(keys))
    else:
        lines.append("(no keys)")
    lines.extend([
        "",
        "Summarize this keyspace: how many keys there are, what groups "
        "the key names fall into, and anything that looks out of place.",
        "Then suggest what to check next, in priority order: keys worth "
        "reading in full with kv_get or cinder://key/<key>, keys whose "
        "expiry is worth checking with kv_ttl, and any keys that look "
        "stale or orphaned and might be safe to delete with kv_del.",
    ])
    return {
        "description": _prompt_def("keyspace-summary")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _inspect_key(client, key):
    """Type and size of one key, plus a sample value for string keys.
    Returns (kind, size_value, size_text, sample) where sample is
    the string value for string keys and None for containers.
    size_value is the byte length for strings and the element count
    for containers, so callers can rank keys by size; size_text is
    the human rendering ("5 bytes", "2 elements"). Cinder has no
    TYPE command, so the type is probed the same way the per-key
    resource does: GET succeeds for strings, otherwise LLEN /
    SCARD / HLEN / ZCARD / XLEN are tried in turn and the first one
    that does not answer WRONGTYPE names it."""
    try:
        value = client.command("GET", key)
    except RespError:
        # Not a string: probe the container types.
        for probe, name in (("LLEN", "list"), ("SCARD", "set"),
                            ("HLEN", "hash"), ("ZCARD", "zset"),
                            ("XLEN", "stream")):
            try:
                length = client.command(probe, key)
            except RespError:
                continue
            return name, length, "%d elements" % length, None
        raise ValueError("key has an unreadable type: %s" % key)
    if value is None:
        # The key expired between EXISTS and GET, or was deleted.
        raise ValueError("key not found: %s" % key)
    size = len(value.encode("utf-8"))
    return "string", size, "%d bytes" % size, value


def _key_deep_dive(client, arguments):
    """One key in detail: type, TTL, size, a sample of its value, and
    the keys that share its namespace."""
    key = arguments.get("key")
    if not key:
        raise ValueError("key-deep-dive requires a key argument")
    if client.command("EXISTS", key) == 0:
        raise ValueError("key not found: %s" % key)
    ttl = client.command("TTL", key)
    kind, _size_value, size, sample = _inspect_key(client, key)
    if ttl == -2:
        ttl_text = "expired while reading"
    elif ttl == -1:
        ttl_text = "no expiry set"
    else:
        ttl_text = "%d seconds remaining" % ttl
    related = _related_keys(client, key)
    lines = [
        "Deep dive on key %r." % key,
        "",
        "Type: %s" % kind,
        "TTL: %s" % ttl_text,
        "Size: %s" % size,
    ]
    if sample is not None:
        if len(sample) > MAX_SAMPLE_CHARS:
            sample = sample[:MAX_SAMPLE_CHARS] + "... (truncated)"
        lines.extend(["", "Sample value:", sample])
    lines.extend([
        "",
        "Related keys (%d):" % len(related),
    ])
    if related:
        lines.extend("- %s" % other for other in related)
    else:
        lines.append("(none)")
    lines.extend([
        "",
        "Assess this key: is the TTL sane for what the value looks "
        "like, does the value look well-formed or corrupted, and do "
        "the related keys suggest this key belongs to a larger group "
        "that should be checked together? Say what, if anything, "
        "looks wrong, and what to do about it with kv_get, kv_ttl, "
        "kv_expire, kv_del, or cinder://key/%s." % key,
    ])
    return {
        "description": _prompt_def("key-deep-dive")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _bounded_insert(ordered, item, cap):
    """Insert `item` into the sorted list `ordered`, keeping at most
    `cap` smallest items. Items compare with <, so this works for
    keys, for (ttl, key) pairs, and for (key, line) pairs alike.
    The prompts use it to keep only the entries they actually print
    — the 10 soonest-expiring keys, the first 20 of a section —
    plus a count of the rest, instead of holding every key."""
    bisect.insort(ordered, item)
    if len(ordered) > cap:
        ordered.pop()


def _format_ttl(seconds):
    """Render a TTL in seconds as a short human duration: 45s, 12m,
    3h 20m, 2d 4h, 3w 1d."""
    if seconds < 60:
        return "%ds" % seconds
    if seconds < 3600:
        return "%dm" % (seconds // 60)
    if seconds < 86400:
        return "%dh %dm" % (seconds // 3600, (seconds % 3600) // 60)
    if seconds < 604800:
        return "%dd %dh" % (seconds // 86400, (seconds % 86400) // 3600)
    return "%dw %dd" % (seconds // 604800, (seconds % 604800) // 86400)


def _ttl_audit(client, arguments):
    """Scan the keyspace in bounded batches, group every key by how
    soon it expires, and list the soonest-expiring keys and the keys
    with no expiry so the operator can act on them. TTL is probed
    per key with TTL: -1 means no expiry, -2 means the key expired
    between the SCAN and the TTL probe and is counted
    separately rather than bucketed. The scan is streamed: keys are
    processed batch by batch and only counts plus the bounded
    soonest / no-expiry lists are kept, so the prompt text stays
    bounded however large the keyspace is."""
    pattern = arguments.get("pattern", "*")
    bucket_counts = {
        "no expiry": 0,
        "expiring in under 1 hour": 0,
        "expiring in under 1 day": 0,
        "expiring in under 1 week": 0,
        "expiring in over 1 week": 0,
    }
    expired = 0
    total = 0
    expiring = 0
    soonest = []  # bounded sorted (ttl, key), at most MAX_SOON_KEYS
    no_expiry = []  # bounded sorted keys, at most MAX_NO_EXPIRY_KEYS
    no_expiry_count = 0
    for batch in iter_keys(client, pattern, PROMPT_SCAN_BATCH_SIZE):
        for key in batch:
            total += 1
            ttl = client.command("TTL", key)
            if ttl == -2:
                expired += 1
            elif ttl == -1:
                bucket_counts["no expiry"] += 1
                no_expiry_count += 1
                _bounded_insert(no_expiry, key, MAX_NO_EXPIRY_KEYS)
            elif ttl < BUCKET_BOUNDS[0]:
                bucket_counts["expiring in under 1 hour"] += 1
                expiring += 1
                _bounded_insert(soonest, (ttl, key), MAX_SOON_KEYS)
            elif ttl < BUCKET_BOUNDS[1]:
                bucket_counts["expiring in under 1 day"] += 1
                expiring += 1
                _bounded_insert(soonest, (ttl, key), MAX_SOON_KEYS)
            elif ttl < BUCKET_BOUNDS[2]:
                bucket_counts["expiring in under 1 week"] += 1
                expiring += 1
                _bounded_insert(soonest, (ttl, key), MAX_SOON_KEYS)
            else:
                bucket_counts["expiring in over 1 week"] += 1
                expiring += 1
                _bounded_insert(soonest, (ttl, key), MAX_SOON_KEYS)
    lines = [
        "TTL audit of the cinder keyspace (pattern %r)." % pattern,
        "",
        "Total keys scanned: %d" % total,
    ]
    if expired:
        lines.append(
            "%d key(s) expired while scanning and were not bucketed."
            % expired
        )
    lines.extend(["", "TTL buckets:"])
    for label, count in bucket_counts.items():
        lines.append("- %s: %d" % (label, count))
    lines.extend(["", "Soonest expiring keys (%d):" % expiring])
    if soonest:
        for ttl, key in soonest:
            lines.append("- %s (in %s)" % (key, _format_ttl(ttl)))
        if expiring > MAX_SOON_KEYS:
            lines.append("... and %d more" % (expiring - MAX_SOON_KEYS))
    else:
        lines.append("(none expiring)")
    lines.extend(["", "Keys with no expiry (%d):" % no_expiry_count])
    if no_expiry:
        for key in no_expiry:
            lines.append("- %s" % key)
        if no_expiry_count > MAX_NO_EXPIRY_KEYS:
            lines.append(
                "... and %d more" % (no_expiry_count - MAX_NO_EXPIRY_KEYS)
            )
    else:
        lines.append("(none)")
    lines.extend([
        "",
        "Audit these TTLs: which keys expiring within the hour look "
        "like they should live longer, and should be renewed with "
        "kv_expire? Which keys with no expiry look like caches, "
        "sessions, or temporary data that should have an expiry set "
        "with kv_expire? Are there keys whose TTL looks wrong for "
        "their namespace — for example a session key expiring in a "
        "week, or a cache key with no expiry at all? List the "
        "actions in priority order, with the exact kv_expire or "
        "kv_del call for each.",
    ])
    return {
        "description": _prompt_def("ttl-audit")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _classify_cleanup(name, ttl):
    """Classify one key for the cleanup plan: "safe", "soon", "risky",
    or "keep". A key expiring within the hour is safe to delete now —
    it dies on its own almost immediately, so deleting early changes
    nothing. A key expiring within a day needs a renew-or-let-go
    decision. A key with no expiry is risky: only a human who knows
    what the key is for can say whether deleting it is safe, so it
    goes to the confirm list. A key living longer than a day is kept
    by default. ttl is the raw TTL reply: -1 means no expiry."""
    if ttl == -1:
        return "risky"
    if ttl < CLEANUP_SAFE_TTL:
        return "safe"
    if ttl < CLEANUP_SOON_TTL:
        return "soon"
    return "keep"


def _looks_temporary(name):
    """True when a key name suggests temporary data: one of its ':'
    segments is a temp hint (cache, tmp, session, lock, ...). A
    substring match would misfire on names like "mycache", so the
    segments are compared exactly."""
    return any(segment in TEMP_NAME_HINTS for segment in name.split(":"))


def _cleanup_plan(client, arguments):
    """Inspect the live keyspace in bounded batches — INFO, then a
    per-key TTL, type, and size probe — classify every key as safe
    to delete, expiring soon, risky to delete without confirmation,
    or keep, and ask the model to turn that into a concrete cleanup
    plan. Keys that expire between the SCAN and the TTL probe
    (TTL -2) are counted separately rather than classified. Keys
    that vanish between the TTL probe and the type probe are skipped
    the same way. The scan is streamed: each section keeps only its
    first 20 keys (in key order) plus a count of the rest, so the
    prompt text stays bounded however large the keyspace is."""
    pattern = arguments.get("pattern", "*")
    info = client.command("INFO")
    # Per section, a bounded sorted list of (key, rendered line).
    sections = {"safe": [], "soon": [], "risky": [], "keep": []}
    counts = {"safe": 0, "soon": 0, "risky": 0, "keep": 0}
    expired = 0
    total = 0
    for batch in iter_keys(client, pattern, PROMPT_SCAN_BATCH_SIZE):
        for key in batch:
            total += 1
            ttl = client.command("TTL", key)
            if ttl == -2:
                expired += 1
                continue
            try:
                kind, _size_value, size, _sample = _inspect_key(client, key)
            except ValueError:
                # The key vanished between the TTL probe and the type probe.
                expired += 1
                continue
            category = _classify_cleanup(key, ttl)
            if ttl == -1:
                ttl_text = "no expiry"
            else:
                ttl_text = "expires in %s" % _format_ttl(ttl)
            note = ""
            if category == "risky" and _looks_temporary(key):
                note = ", looks temporary"
            counts[category] += 1
            _bounded_insert(
                sections[category],
                (key, "- %s (%s, %s, %s%s)" % (key, kind, size, ttl_text, note)),
                MAX_CLEANUP_KEYS,
            )
    lines = [
        "Cleanup plan for the cinder keyspace (pattern %r)." % pattern,
        "",
        "Server info:",
        info.strip() if info else "(no INFO output)",
        "",
        "Total keys scanned: %d" % total,
    ]
    if expired:
        lines.append(
            "%d key(s) expired while scanning and were not classified."
            % expired
        )
    section_text = [
        ("safe",
         "Safe to delete (%d) — these expire within the hour, so "
         "deleting them now changes nothing:"),
        ("soon",
         "Expiring soon (%d) — these expire within a day; renew them "
         "with kv_expire or let them go:"),
        ("risky",
         "Risky — confirm before deleting (%d) — these have no "
         "expiry, so only a human who knows what each key is for can "
         "say whether deleting it is safe:"),
        ("keep",
         "Keep (%d) — long-lived by design, no action:"),
    ]
    for category, header in section_text:
        members = sections[category]
        lines.extend(["", header % counts[category]])
        if members:
            lines.extend(line for _key, line in members)
            if counts[category] > MAX_CLEANUP_KEYS:
                lines.append(
                    "... and %d more" % (counts[category] - MAX_CLEANUP_KEYS)
                )
        else:
            lines.append("(none)")
    lines.extend([
        "",
        "Produce a concrete cleanup plan, in this order: first the "
        "safe deletes, with the exact kv_del call for each key; then "
        "the keys expiring soon, saying for each whether to renew it "
        "with kv_expire or let it expire, and why; then the risky "
        "keys, saying what to check before deleting each one — its "
        "value with kv_get or cinder://key/<key>, its namespace, and "
        "whether its name suggests temporary data — and which ones, "
        "if any, you would still delete with kv_del. Challenge the "
        "classification where the key name or size suggests it is "
        "wrong: a key that looks like live user data must never be "
        "deleted on the basis of its TTL alone, and a no-expiry key "
        "in a temporary namespace is only a candidate until a human "
        "confirms it. Do not delete anything yourself: list the calls "
        "for the operator to run.",
    ])
    return {
        "description": _prompt_def("cleanup-plan")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _related_keys(client, key):
    """Keys that share the inspected key's namespace: the part before
    the first ':' (or the key's own prefix when there is no ':')."""
    if ":" in key:
        pattern = key.split(":", 1)[0] + ":*"
    else:
        pattern = key + "*"
    keys = client.command("KEYS", pattern)
    if keys is None:
        return []
    return sorted(k for k in keys if k != key)[:MAX_RELATED_KEYS]


def _keyspace_health(client, arguments):
    """One-view health report: total keys, type breakdown, keys
    without TTL, soonest-expiring keys, the largest keys, and a
    short list of recommended actions. Scanned in bounded batches
    like ttl-audit and cleanup-plan; only counts plus the bounded
    top-10 lists are kept, so the prompt text stays bounded however
    large the keyspace is. "Largest" is measured where it is cheap:
    string keys by byte length and containers by element count,
    reported separately because bytes and element counts are not
    comparable. Keys that expire between the SCAN and the
    probes are counted separately rather than reported. The
    recommended actions are derived from the data, not invented:
    no-expiry keys get a kv_expire suggestion (temporary-looking
    names first), keys expiring within the hour get a renew-or-let-
    go decision, and a largest key only earns an inspection action
    when it is big enough to be remarkable."""
    pattern = arguments.get("pattern", "*")
    info = client.command("INFO")
    type_counts = {"string": 0, "list": 0, "set": 0, "hash": 0}
    total = 0
    expired = 0
    no_expiry = []  # bounded sorted keys, at most MAX_HEALTH_KEYS
    no_expiry_count = 0
    expiring = 0
    expiring_soon = 0  # expiring within the hour
    soonest = []  # bounded sorted (ttl, key), at most MAX_HEALTH_KEYS
    # Largest keys, stored negated so _bounded_insert keeps the
    # biggest: (-size, key) sorts smallest-first, i.e. largest size
    # first, and pop() drops the smallest size.
    largest_strings = []  # (-bytes, key)
    largest_containers = []  # (-elements, key)
    for batch in iter_keys(client, pattern, PROMPT_SCAN_BATCH_SIZE):
        for key in batch:
            total += 1
            ttl = client.command("TTL", key)
            if ttl == -2:
                expired += 1
                continue
            try:
                kind, size_value, _size_text, _sample = _inspect_key(client, key)
            except ValueError:
                # The key vanished between the TTL probe and the type probe.
                expired += 1
                continue
            type_counts[kind] += 1
            if ttl == -1:
                no_expiry_count += 1
                _bounded_insert(no_expiry, key, MAX_HEALTH_KEYS)
            else:
                expiring += 1
                _bounded_insert(soonest, (ttl, key), MAX_HEALTH_KEYS)
                if ttl < CLEANUP_SAFE_TTL:
                    expiring_soon += 1
            if kind == "string":
                _bounded_insert(
                    largest_strings, (-size_value, key), MAX_HEALTH_KEYS
                )
            else:
                _bounded_insert(
                    largest_containers, (-size_value, key), MAX_HEALTH_KEYS
                )
    lines = [
        "Keyspace health report (pattern %r)." % pattern,
        "",
        "Server info:",
        info.strip() if info else "(no INFO output)",
        "",
        "Total keys scanned: %d" % total,
    ]
    if expired:
        lines.append(
            "%d key(s) expired while scanning and were not reported."
            % expired
        )
    lines.extend(["", "Type breakdown:"])
    for kind in ("string", "list", "set", "hash"):
        lines.append("- %s: %d" % (kind, type_counts[kind]))
    lines.extend(["", "Keys with no expiry (%d):" % no_expiry_count])
    if no_expiry:
        for key in no_expiry:
            lines.append("- %s" % key)
        if no_expiry_count > MAX_HEALTH_KEYS:
            lines.append(
                "... and %d more" % (no_expiry_count - MAX_HEALTH_KEYS)
            )
    else:
        lines.append("(none)")
    lines.extend(["", "Soonest expiring keys (%d):" % expiring])
    if soonest:
        for ttl, key in soonest:
            lines.append("- %s (in %s)" % (key, _format_ttl(ttl)))
        if expiring > MAX_HEALTH_KEYS:
            lines.append("... and %d more" % (expiring - MAX_HEALTH_KEYS))
    else:
        lines.append("(none expiring)")
    lines.extend(["", "Largest string keys (by bytes):"])
    if largest_strings:
        for neg_size, key in largest_strings:
            lines.append("- %s (%d bytes)" % (key, -neg_size))
        if type_counts["string"] > MAX_HEALTH_KEYS:
            lines.append(
                "... and %d more" % (type_counts["string"] - MAX_HEALTH_KEYS)
            )
    else:
        lines.append("(none)")
    containers = (
        type_counts["list"] + type_counts["set"] + type_counts["hash"]
    )
    lines.extend(["", "Largest container keys (by element count):"])
    if largest_containers:
        for neg_size, key in largest_containers:
            lines.append("- %s (%d elements)" % (key, -neg_size))
        if containers > MAX_HEALTH_KEYS:
            lines.append("... and %d more" % (containers - MAX_HEALTH_KEYS))
    else:
        lines.append("(none)")
    actions = []
    if total == 0:
        actions.append("Nothing to do: the keyspace is empty.")
    else:
        if no_expiry_count:
            temp = [k for k in no_expiry if _looks_temporary(k)]
            if temp:
                actions.append(
                    "Give the %d key(s) with no expiry a TTL with "
                    "kv_expire, starting with the temporary-looking "
                    "ones: %s." % (no_expiry_count, ", ".join(temp))
                )
            else:
                actions.append(
                    "Give the %d key(s) with no expiry a TTL with "
                    "kv_expire, starting with the ones listed above."
                    % no_expiry_count
                )
        if expiring_soon:
            actions.append(
                "Decide on the %d key(s) expiring within the hour: "
                "renew them with kv_expire or let them go."
                % expiring_soon
            )
        if largest_strings and -largest_strings[0][0] >= HEALTH_BIG_STRING_BYTES:
            big_key = largest_strings[0][1]
            actions.append(
                "Inspect the largest string key %r (%d bytes) with "
                "key-deep-dive or cinder://key/%s: a multi-kilobyte "
                "value may be a runaway cache entry."
                % (big_key, -largest_strings[0][0], big_key)
            )
        if (
            largest_containers
            and -largest_containers[0][0] >= HEALTH_BIG_CONTAINER_ELEMENTS
        ):
            big_key = largest_containers[0][1]
            actions.append(
                "Inspect the largest container %r (%d elements) with "
                "key-deep-dive or cinder://key/%s: a very long list, "
                "set, or hash may be growing without bound."
                % (big_key, -largest_containers[0][0], big_key)
            )
        dominant_kind, dominant_count = max(
            type_counts.items(), key=lambda item: item[1]
        )
        if total >= 5 and dominant_count * 5 >= total * 4:
            actions.append(
                "The keyspace is %d%% %s keys — check that matches "
                "what this cinder instance is for."
                % (dominant_count * 100 // total, dominant_kind)
            )
        if not actions:
            actions.append(
                "Nothing urgent: no key needs an expiry, a renewal, "
                "or a size check."
            )
    lines.extend(["", "Recommended actions:"])
    lines.extend("- %s" % action for action in actions)
    lines.extend([
        "",
        "Assess the health of this keyspace: which of the recommended "
        "actions matter most, in what order, and is there anything in "
        "the type breakdown or the largest keys that suggests a "
        "problem the actions above miss? Give the exact kv_expire, "
        "kv_del, or key-deep-dive call for each action you endorse, "
        "and say which actions you would not take and why.",
    ])
    return {
        "description": _prompt_def("keyspace-health")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _is_int(text):
    """True when `text` parses as an integer. Used for kv_incr's
    current value and kv_expire's seconds: cinder answers INCR on a
    non-integer and EXPIRE with a bad timeout with an error, so the
    audit can predict those failures instead of letting the plan
    discover them at runtime."""
    try:
        int(text)
    except (TypeError, ValueError):
        return False
    return True


def _hincrby_audit_increment(op):
    """The increment for a kv_hincrby op in a write plan, validated
    like the tool's own argument: it must be an integer, and a
    negative one counts down. Anything else raises ValueError, so
    the caller reports the op as not audited instead of guessing."""
    increment = op.get("increment")
    if increment is None:
        raise ValueError("kv_hincrby is missing increment: %r" % (op,))
    if not _is_int(increment):
        raise ValueError(
            "kv_hincrby increment is not an integer: %r" % (increment,)
        )
    return increment


def _hexpire_audit_args(op):
    """The arguments of a hash-field TTL op in a write plan,
    validated like the tool's own arguments: `fields` a non-empty
    list of strings, at most 1000; the expire family's time an
    integer, 0 or more when relative, within cinder's range when
    absolute; the condition one of nx, xx, gt, lt. Returns
    (fields, condition, time_value, is_ms, absolute) — the time
    parts are None for kv_hpersist, which takes no time. Anything
    wrong raises ValueError, so the caller reports the op as not
    audited instead of guessing."""
    name = op.get("op")
    fields = op.get("fields")
    if not isinstance(fields, list) or not fields:
        raise ValueError(
            "%s fields must be a non-empty list: %r" % (name, fields)
        )
    if len(fields) > 1000:
        raise ValueError(
            "%s fields must have at most 1000 entries: %r"
            % (name, fields)
        )
    for field in fields:
        if not isinstance(field, str):
            raise ValueError(
                "%s fields must be strings: %r" % (name, field)
            )
    condition = op.get("condition")
    if condition is not None:
        if not isinstance(condition, str) \
                or condition.lower() not in ("nx", "xx", "gt", "lt"):
            raise ValueError(
                "%s condition must be one of nx, xx, gt, lt: %r"
                % (name, condition)
            )
        condition = condition.lower()
    if name == "kv_hpersist":
        return fields, None, None, None, False
    absolute = name.endswith("at")
    is_ms = name in ("kv_hpexpire", "kv_hpexpireat")
    time_field = "milliseconds" if is_ms else "seconds"
    time_value = op.get(time_field)
    if time_value is None:
        raise ValueError(
            "%s is missing %s: %r" % (name, time_field, op)
        )
    if isinstance(time_value, bool) or not isinstance(time_value, int):
        raise ValueError(
            "%s %s is not an integer: %r"
            % (name, time_field, time_value)
        )
    if absolute:
        if is_ms:
            lo, hi = -(2 ** 63), 2 ** 63 - 1
        else:
            lo = -((2 ** 63 - 1) // 1000)
            hi = (2 ** 63 - 1) // 1000
        if time_value < lo or time_value > hi:
            raise ValueError(
                "%s %s is out of range: %r"
                % (name, time_field, time_value)
            )
    elif time_value < 0:
        raise ValueError(
            "%s %s must be 0 or more: %r"
            % (name, time_field, time_value)
        )
    return fields, condition, time_value, is_ms, absolute


def _hexpire_condition_applies(condition, current_ms, effective_ms):
    """Whether a HEXPIRE-family op with `condition` would change a
    field whose current TTL is `current_ms` milliseconds (-1 for
    no expiry), setting it to expire in `effective_ms` — 0 or less
    deletes it at once. A field with no expiry counts as never
    expiring, as in cinder: GT never applies to it, LT always
    does."""
    if condition is None:
        return True
    if condition == "nx":
        return current_ms == -1
    if condition == "xx":
        return current_ms != -1
    if condition == "gt":
        return current_ms != -1 and effective_ms > current_ms
    return current_ms == -1 or effective_ms < current_ms


def _hexpire_effective_ms(time_value, is_ms, absolute):
    """The new field TTL a HEXPIRE-family op would set, in
    milliseconds from now — 0 or less means the fields are
    deleted at once. A relative time is already a duration; an
    absolute one is measured against now."""
    if absolute:
        now_ms = int(time.time() * 1000)
        at_ms = time_value if is_ms else time_value * 1000
        return at_ms - now_ms
    return time_value if is_ms else time_value * 1000


def _expire_audit_args(op):
    """The arguments of a key-level EXPIRE-family op in a write
    plan, validated like the tool's own arguments: the time an
    integer, 0 or more when relative, within cinder's range when
    absolute; the condition one of nx, xx, gt, lt. Returns
    (time_value, condition, is_ms, absolute). Anything wrong
    raises ValueError, so the caller reports the op as not
    audited instead of guessing — except kv_expire, whose old
    bad-time verdict is kept by the caller."""
    name = op.get("op")
    absolute = name.endswith("at")
    is_ms = name in ("kv_pexpire", "kv_pexpireat")
    time_field = "milliseconds" if is_ms else "seconds"
    time_value = op.get(time_field)
    if time_value is None:
        raise ValueError(
            "%s is missing %s: %r" % (name, time_field, op)
        )
    if isinstance(time_value, bool) or not isinstance(time_value, int):
        raise ValueError(
            "%s %s is not an integer: %r"
            % (name, time_field, time_value)
        )
    if absolute:
        if is_ms:
            lo, hi = -(2 ** 63), 2 ** 63 - 1
        else:
            lo = -((2 ** 63 - 1) // 1000)
            hi = (2 ** 63 - 1) // 1000
        if time_value < lo or time_value > hi:
            raise ValueError(
                "%s %s is out of range: %r"
                % (name, time_field, time_value)
            )
    elif time_value < 0:
        raise ValueError(
            "%s %s must be 0 or more: %r"
            % (name, time_field, time_value)
        )
    condition = op.get("condition")
    if condition is not None:
        if not isinstance(condition, str) \
                or condition.lower() not in ("nx", "xx", "gt", "lt"):
            raise ValueError(
                "%s condition must be one of nx, xx, gt, lt: %r"
                % (name, condition)
            )
        condition = condition.lower()
    return time_value, condition, is_ms, absolute


def _lset_audit_args(op):
    """The index and value for a kv_lset op in a write plan,
    validated like the tool's own arguments: the index must be an
    integer and the value a string. Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing."""
    index = op.get("index")
    if index is None:
        raise ValueError("kv_lset is missing index: %r" % (op,))
    if isinstance(index, bool) or not isinstance(index, int):
        raise ValueError(
            "kv_lset index is not an integer: %r" % (index,)
        )
    if not isinstance(op.get("value"), str):
        raise ValueError(
            "kv_lset value must be a string: %r" % (op.get("value"),)
        )
    return index


def _linsert_audit_args(op):
    """The where, pivot, and element for a kv_linsert op in a write
    plan, validated like the tool's own arguments: `where` is
    "before" or "after" in any case, and the pivot and element are
    strings. Anything else raises ValueError, so the caller
    reports the op as not audited instead of guessing."""
    where = op.get("where")
    if not isinstance(where, str) or where.lower() not in ("before", "after"):
        raise ValueError(
            "kv_linsert where must be \"before\" or \"after\": %r" % (where,)
        )
    if not isinstance(op.get("pivot"), str):
        raise ValueError(
            "kv_linsert pivot must be a string: %r" % (op.get("pivot"),)
        )
    if not isinstance(op.get("element"), str):
        raise ValueError(
            "kv_linsert element must be a string: %r"
            % (op.get("element"),)
        )
    return where.lower()


def _lpushx_audit_elements(op):
    """The elements for a kv_lpushx / kv_rpushx op in a write plan,
    validated like the tool's own argument: a non-empty list of
    strings. Anything else raises ValueError, so the caller reports
    the op as not audited instead of guessing."""
    name = op.get("op")
    elements = op.get("elements")
    if not isinstance(elements, list) or not elements:
        raise ValueError(
            "%s elements must be a non-empty list: %r" % (name, elements)
        )
    for element in elements:
        if not isinstance(element, str):
            raise ValueError(
                "%s elements must be strings: %r" % (name, elements)
            )
    return elements


def _pfadd_audit_elements(op):
    """The elements for a kv_pfadd op in a write plan, validated
    like the tool's own argument: a non-empty list of strings.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    elements = op.get("elements")
    if not isinstance(elements, list) or not elements:
        raise ValueError(
            "kv_pfadd elements must be a non-empty list: %r" % (elements,)
        )
    for element in elements:
        if not isinstance(element, str):
            raise ValueError(
                "kv_pfadd elements must be strings: %r" % (elements,)
            )
    return elements


def _sadd_audit_members(op):
    """The members for a kv_sadd op in a write plan, validated
    like the tool's own argument: a non-empty list of strings.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    members = op.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError(
            "kv_sadd members must be a non-empty list: %r" % (members,)
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError(
                "kv_sadd members must be strings: %r" % (members,)
            )
    return members


def _srem_audit_members(op):
    """The members for a kv_srem op in a write plan, validated
    like the tool's own argument: a non-empty list of strings.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    members = op.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError(
            "kv_srem members must be a non-empty list: %r" % (members,)
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError(
                "kv_srem members must be strings: %r" % (members,)
            )
    return members


def _hset_audit_fields(op, name="kv_hset"):
    """The fields for a kv_hset/kv_hmset op in a write plan,
    validated like the tool's own argument: a non-empty object
    of string field names to string values. Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing. Returns the fields object."""
    fields = op.get("fields")
    if not isinstance(fields, dict) or not fields:
        raise ValueError(
            "%s fields must be a non-empty object: %r"
            % (name, fields)
        )
    for field, value in fields.items():
        if not isinstance(field, str) or not isinstance(value, str):
            raise ValueError(
                "%s fields must map string field names to string "
                "values: %r" % (name, fields)
            )
    return fields


def _hdel_audit_fields(op):
    """The fields for a kv_hdel op in a write plan, validated
    like the tool's own argument: a non-empty list of strings.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    fields = op.get("fields")
    if not isinstance(fields, list) or not fields:
        raise ValueError(
            "kv_hdel fields must be a non-empty list: %r" % (fields,)
        )
    for field in fields:
        if not isinstance(field, str):
            raise ValueError(
                "kv_hdel fields must be strings: %r" % (fields,)
            )
    return fields


def _zadd_audit_members(op):
    """The members for a kv_zadd op in a write plan, validated
    like the tool's own arguments: a non-empty object of string
    member names to numeric scores, NaN rejected. Anything else
    raises ValueError, so the caller reports the op as not
    audited instead of guessing. Returns the members object."""
    members = op.get("members")
    if not isinstance(members, dict) or not members:
        raise ValueError(
            "kv_zadd members must be a non-empty object: %r" % (members,)
        )
    for member, score in members.items():
        if not isinstance(member, str):
            raise ValueError(
                "kv_zadd members must map string member names to "
                "scores: %r" % (members,)
            )
        if isinstance(score, bool) or not isinstance(score, (int, float)):
            raise ValueError("kv_zadd scores must be numbers: %r" % (score,))
        if isinstance(score, float) and score != score:
            raise ValueError("kv_zadd scores must not be NaN: %r" % (score,))
    return members


def _zrem_audit_members(op):
    """The members for a kv_zrem op in a write plan, validated
    like the tool's own argument: a non-empty list of strings.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    members = op.get("members")
    if not isinstance(members, list) or not members:
        raise ValueError(
            "kv_zrem members must be a non-empty list: %r" % (members,)
        )
    for member in members:
        if not isinstance(member, str):
            raise ValueError(
                "kv_zrem members must be strings: %r" % (members,)
            )
    return members


def _zincrby_audit_args(op):
    """The increment and member for a kv_zincrby op in a write
    plan, validated like the tool's own arguments: the increment
    must be a number — NaN rejected, but infinity accepted, since
    cinder answers it live — and the member a string. Anything
    else raises ValueError, so the caller reports the op as not
    audited instead of guessing. Returns (increment, member)."""
    increment = op.get("increment")
    if isinstance(increment, bool) \
            or not isinstance(increment, (int, float)):
        raise ValueError(
            "kv_zincrby increment must be a number: %r" % (increment,)
        )
    if isinstance(increment, float) and increment != increment:
        raise ValueError(
            "kv_zincrby increment must not be NaN: %r" % (increment,)
        )
    member = op.get("member")
    if not isinstance(member, str):
        raise ValueError(
            "kv_zincrby member must be a string: %r" % (member,)
        )
    return increment, member


def _zadd_audit_options(op):
    """The NX / XX / GT / LT / CH / INCR flags for a kv_zadd op in
    a write plan, validated like the tool's own arguments: each
    flag must be a boolean when present, the combinations cinder
    rejects — NX with XX, GT with LT, NX with GT or LT — raise
    ValueError, and INCR needs exactly one member. Anything else
    raises ValueError, so the caller reports the op as not
    audited instead of guessing. Returns
    (nx, xx, gt, lt, ch, incr)."""
    flags = []
    for name in ("nx", "xx", "gt", "lt", "ch", "incr"):
        value = op.get(name, False)
        if not isinstance(value, bool):
            raise ValueError(
                "kv_zadd %s must be true or false: %r" % (name, value)
            )
        flags.append(value)
    nx, xx, gt, lt, _ch, incr = flags
    if nx and xx:
        raise ValueError("kv_zadd nx and xx cannot be used together")
    if gt and lt:
        raise ValueError("kv_zadd gt and lt cannot be used together")
    if nx and (gt or lt):
        raise ValueError("kv_zadd nx cannot be used with gt or lt")
    if incr:
        members = op.get("members")
        if isinstance(members, dict) and len(members) != 1:
            raise ValueError("kv_zadd incr takes exactly one member")
    return tuple(flags)


def _geoadd_audit_members(op):
    """The members for a kv_geoadd op in a write plan, validated
    like the tool's own arguments: a non-empty object mapping
    member names to [longitude, latitude] pairs, each coordinate
    finite and in range (longitude -180 to 180, latitude
    -85.05112878 to 85.05112878). Anything else raises ValueError,
    so the caller reports the op as not audited instead of
    guessing. Returns the member names, in the object's order."""
    members = op.get("members")
    if not isinstance(members, dict) or not members:
        raise ValueError(
            "kv_geoadd members must be a non-empty object: %r"
            % (members,)
        )
    for member, pair in members.items():
        if not isinstance(member, str):
            raise ValueError(
                "kv_geoadd members must be strings: %r" % (members,)
            )
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise ValueError(
                "kv_geoadd member %r must be a [longitude, latitude] "
                "pair: %r" % (member, pair)
            )
        for value, low, high, axis in (
            (pair[0], -180.0, 180.0, "longitude"),
            (pair[1], -85.05112878, 85.05112878, "latitude"),
        ):
            if isinstance(value, bool) \
                    or not isinstance(value, (int, float)):
                raise ValueError(
                    "kv_geoadd %s must be a number: %r" % (axis, value)
                )
            if not math.isfinite(value):
                raise ValueError(
                    "kv_geoadd %s must be finite: %r" % (axis, value)
                )
            if value < low or value > high:
                raise ValueError(
                    "kv_geoadd %s must be between %s and %s: %r"
                    % (axis, low, high, value)
                )
    return list(members)


def _geoadd_audit_options(op):
    """The NX / XX / CH flags for a kv_geoadd op in a write plan,
    validated like the tool's own arguments: each flag must be a
    boolean when present, and NX with XX raises ValueError, so the
    caller reports the op as not audited instead of guessing.
    Returns (nx, xx, ch)."""
    flags = []
    for name in ("nx", "xx", "ch"):
        value = op.get(name, False)
        if not isinstance(value, bool):
            raise ValueError(
                "kv_geoadd %s must be true or false: %r" % (name, value)
            )
        flags.append(value)
    if flags[0] and flags[1]:
        raise ValueError(
            "kv_geoadd nx and xx cannot be used together: %r" % (op,)
        )
    return tuple(flags)


def _ltrim_audit_args(op):
    """The start and stop for a kv_ltrim op in a write plan,
    validated like the tool's own arguments: both must be integers.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    start = op.get("start")
    if start is None:
        raise ValueError("kv_ltrim is missing start: %r" % (op,))
    if isinstance(start, bool) or not isinstance(start, int):
        raise ValueError(
            "kv_ltrim start is not an integer: %r" % (start,)
        )
    stop = op.get("stop")
    if stop is None:
        raise ValueError("kv_ltrim is missing stop: %r" % (op,))
    if isinstance(stop, bool) or not isinstance(stop, int):
        raise ValueError(
            "kv_ltrim stop is not an integer: %r" % (stop,)
        )
    return start, stop


def _lrem_audit_args(op):
    """The count and element for a kv_lrem op in a write plan,
    validated like the tool's own arguments: count must be an
    integer (positive from the head, negative from the tail,
    0 every match) and element a string. Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing."""
    count = op.get("count")
    if count is None:
        raise ValueError("kv_lrem is missing count: %r" % (op,))
    if isinstance(count, bool) or not isinstance(count, int):
        raise ValueError(
            "kv_lrem count is not an integer: %r" % (count,)
        )
    element = op.get("element")
    if not isinstance(element, str):
        raise ValueError(
            "kv_lrem element must be a string: %r" % (element,)
        )
    return count, element


def _lmove_audit_args(op, name="kv_lmove"):
    """The source, destination, sides, and timeout for a
    kv_lmove / kv_blmove / kv_rpoplpush / kv_brpoplpush op
    in a write plan, validated like the tool's own
    arguments: `from` and `to` are "left" or "right" in any
    case (fixed right-to-left for the rpoplpush pair, which
    takes no sides), and a kv_blmove / kv_brpoplpush
    `timeout` is a number more than 0 and at most 4 seconds
    (None for the non-blocking pair). Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing."""
    source = op.get("source")
    if not isinstance(source, str):
        raise ValueError(
            "%s source must be a string: %r" % (name, source)
        )
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string: %r"
            % (name, destination)
        )
    if name in ("kv_rpoplpush", "kv_brpoplpush"):
        from_side, to_side = "right", "left"
        timeout = None
        if name == "kv_brpoplpush":
            timeout = op.get("timeout")
            if isinstance(timeout, bool) or \
                    not isinstance(timeout, (int, float)) or \
                    timeout != timeout or timeout <= 0 \
                    or timeout > 4:
                raise ValueError(
                    "kv_brpoplpush timeout must be a number "
                    "more than 0 and at most 4 seconds: %r"
                    % (timeout,)
                )
        return (source, destination, from_side, to_side,
                timeout)
    from_side = op.get("from")
    if not isinstance(from_side, str) \
            or from_side.lower() not in ("left", "right"):
        raise ValueError(
            "%s from must be \"left\" or \"right\": %r"
            % (name, from_side)
        )
    to_side = op.get("to")
    if not isinstance(to_side, str) \
            or to_side.lower() not in ("left", "right"):
        raise ValueError(
            "%s to must be \"left\" or \"right\": %r"
            % (name, to_side)
        )
    timeout = None
    if name == "kv_blmove":
        timeout = op.get("timeout")
        if isinstance(timeout, bool) or \
                not isinstance(timeout, (int, float)) or \
                timeout != timeout or timeout <= 0 or timeout > 4:
            raise ValueError(
                "kv_blmove timeout must be a number more than "
                "0 and at most 4 seconds: %r" % (timeout,)
            )
    return (source, destination, from_side.lower(),
            to_side.lower(), timeout)

def _smove_audit_args(op):
    """The source, destination, and member for a kv_smove op in
    a write plan, validated like the tool's own arguments.
    Anything else raises ValueError, so the caller reports the
    op as not audited instead of guessing."""
    source = op.get("source")
    if not isinstance(source, str):
        raise ValueError(
            "kv_smove source must be a string: %r" % (source,)
        )
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "kv_smove destination must be a string: %r"
            % (destination,)
        )
    member = op.get("member")
    if not isinstance(member, str):
        raise ValueError(
            "kv_smove member must be a string: %r" % (member,)
        )
    return source, destination, member


def _is_float(text):
    """True when `text` parses as a finite float. Cinder's float
    parser accepts "inf" as a value, but adding anything to it
    overflows, so a stored infinity is not a field HINCRBYFLOAT
    can bump — the audit treats it as not a float, like NaN."""
    try:
        value = float(text)
    except (TypeError, ValueError):
        return False
    return value == value and value not in (float("inf"), float("-inf"))


def _hincrbyfloat_audit_increment(op):
    """The increment for a kv_hincrbyfloat op in a write plan,
    validated like the tool's own argument: it must be a finite
    number, an int or a float, and a negative one counts down.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    increment = op.get("increment")
    if increment is None:
        raise ValueError(
            "kv_hincrbyfloat is missing increment: %r" % (op,))
    if isinstance(increment, bool) or not isinstance(
        increment, (int, float)
    ):
        raise ValueError(
            "kv_hincrbyfloat increment is not a number: %r" % (increment,)
        )
    if isinstance(increment, float) and not _is_float(increment):
        raise ValueError(
            "kv_hincrbyfloat increment is not a finite number: %r"
            % (increment,)
        )
    return increment


def _getex_option(op):
    """The GETEX option from a write-plan op: (ex, px, persist).
    At most one option may be given, and persist must be a
    boolean; anything else raises ValueError, so the caller
    reports the op as not audited instead of guessing."""
    ex = op.get("ex")
    px = op.get("px")
    persist = op.get("persist", False)
    if not isinstance(persist, bool):
        raise ValueError(
            "kv_getex persist must be true or false: %r" % (persist,)
        )
    given = [name for name, value in (("ex", ex), ("px", px))
             if value is not None]
    if persist:
        given.append("persist")
    if len(given) > 1:
        raise ValueError(
            "kv_getex takes at most one of ex, px, persist: %r" % (op,)
        )
    return ex, px, persist


def _set_audit_flags(op):
    """The (nx, xx) flags for a kv_set op in a write plan. Each
    must be a boolean, and the two cannot be combined; anything
    else raises ValueError, so the caller reports the op as not
    audited instead of guessing."""
    nx = op.get("nx", False)
    xx = op.get("xx", False)
    for name, value in (("nx", nx), ("xx", xx)):
        if not isinstance(value, bool):
            raise ValueError(
                "kv_set %s must be true or false: %r" % (name, value)
            )
    if nx and xx:
        raise ValueError(
            "kv_set nx and xx cannot be used together: %r" % (op,)
        )
    return nx, xx


def _setrange_audit_args(op):
    """The (offset, value) for a kv_setrange op in a write plan,
    validated like the tool's own arguments: the offset must be an
    integer and the value a string. A negative offset is returned
    as-is — the caller reports it as risky (it would fail in
    cinder) rather than not audited. Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing."""
    offset = op.get("offset")
    if offset is None:
        raise ValueError("kv_setrange is missing offset: %r" % (op,))
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError(
            "kv_setrange offset must be an integer: %r" % (offset,)
        )
    value = op.get("value")
    if not isinstance(value, str):
        raise ValueError(
            "kv_setrange value must be a string: %r" % (value,)
        )
    return offset, value


def _setbit_audit_args(op):
    """The (offset, bit) for a kv_setbit op in a write plan,
    validated like the tool's own arguments: the offset must be
    an integer and the bit an integer. An out-of-range offset or
    a bit outside 0/1 is returned as-is — the caller reports it
    as risky (it would fail in cinder) rather than not audited.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    offset = op.get("offset")
    if offset is None:
        raise ValueError("kv_setbit is missing offset: %r" % (op,))
    if isinstance(offset, bool) or not isinstance(offset, int):
        raise ValueError(
            "kv_setbit offset must be an integer: %r" % (offset,)
        )
    bit = op.get("bit")
    if bit is None:
        raise ValueError("kv_setbit is missing bit: %r" % (op,))
    if isinstance(bit, bool) or not isinstance(bit, int):
        raise ValueError(
            "kv_setbit bit must be an integer: %r" % (bit,)
        )
    return offset, bit


def _bitop_audit_args(op):
    """The (operation, destination, sources) for a kv_bitop op in
    a write plan, validated like the tool's own arguments: the
    operation is "and", "or", "xor" or "not" in any case, the
    destination a string, the sources a non-empty list of
    strings, NOT with exactly one source and the rest with at
    least two. Anything else raises ValueError, so the caller
    reports the op as not audited instead of guessing."""
    operation = op.get("operation")
    if not isinstance(operation, str) \
            or operation.lower() not in ("and", "or", "xor", "not"):
        raise ValueError(
            "kv_bitop operation must be \"and\", \"or\", \"xor\" or "
            "\"not\": %r" % (op,)
        )
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "kv_bitop destination must be a string: %r" % (op,)
        )
    sources = op.get("sources")
    if not isinstance(sources, list) or not sources:
        raise ValueError(
            "kv_bitop sources must be a non-empty list: %r" % (op,)
        )
    for source in sources:
        if not isinstance(source, str):
            raise ValueError(
                "kv_bitop sources must be strings: %r" % (op,)
            )
    operation = operation.upper()
    if operation == "NOT":
        if len(sources) != 1:
            raise ValueError(
                "kv_bitop NOT takes exactly one source key: %r" % (op,)
            )
    elif len(sources) < 2:
        raise ValueError(
            "kv_bitop %s takes at least two source keys: %r"
            % (operation, op)
        )
    return operation, destination, sources


def _pfmerge_audit_args(op):
    """The (destination, sources) for a kv_pfmerge op in a write
    plan, validated like the tool's own arguments: the
    destination a string and the sources a non-empty list of
    strings, at most 1000. Anything else raises ValueError, so
    the caller reports the op as not audited instead of
    guessing."""
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "kv_pfmerge destination must be a string: %r" % (destination,)
        )
    sources = op.get("sources")
    if not isinstance(sources, list) or not sources:
        raise ValueError(
            "kv_pfmerge sources must be a non-empty list: %r" % (sources,)
        )
    if len(sources) > 1000:
        raise ValueError(
            "kv_pfmerge merges at most 1000 sources; narrow the list"
        )
    for source in sources:
        if not isinstance(source, str):
            raise ValueError(
                "kv_pfmerge sources must be strings: %r" % (sources,)
            )
    return destination, sources


def _bitfield_audit_args(op):
    """The parsed ops for a kv_bitfield op in a write plan,
    validated like the tool's own arguments: each op is an object
    with "op" naming "get", "set", "incrby" or "overflow"; get /
    set / incrby take a type (i1..i64, u1..u63) and an offset (an
    integer or '#n'); set / incrby take an integer value; overflow
    takes a policy ("wrap", "sat" or "fail"). Returns a list of
    (kind, bits, bit_offset, value) tuples — bits and bit_offset
    None for overflow, value None for get / overflow. An offset
    that would run a field past 2^32 bits, or a value outside the
    signed 64-bit range, is returned as-is — the caller reports it
    as risky (it would fail in cinder) rather than not audited.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    ops = op.get("ops")
    if not isinstance(ops, list) or not ops:
        raise ValueError(
            "kv_bitfield requires a non-empty ops list: %r" % (op,)
        )
    parsed = []
    for sub in ops:
        if not isinstance(sub, dict):
            raise ValueError(
                "kv_bitfield ops must be objects: %r" % (sub,)
            )
        kind = sub.get("op")
        if not isinstance(kind, str):
            raise ValueError(
                "kv_bitfield op needs an 'op': %r" % (sub,)
            )
        kind = kind.lower()
        if kind == "overflow":
            policy = sub.get("policy")
            if not isinstance(policy, str) \
                    or policy.lower() not in ("wrap", "sat", "fail"):
                raise ValueError(
                    "kv_bitfield overflow policy must be 'wrap', "
                    "'sat' or 'fail': %r" % (sub,)
                )
            parsed.append(("overflow", None, None, None))
            continue
        if kind not in ("get", "set", "incrby"):
            raise ValueError(
                "kv_bitfield op must be 'get', 'set', 'incrby' or "
                "'overflow': %r" % (sub,)
            )
        type_name = sub.get("type")
        if not isinstance(type_name, str):
            raise ValueError(
                "kv_bitfield type must be a string like 'i8' or "
                "'u8': %r" % (sub,)
            )
        text = type_name.lower()
        if len(text) < 2 or text[0] not in ("i", "u") \
                or not text[1:].isdigit():
            raise ValueError(
                "kv_bitfield type must be like 'i8' or 'u8': %r"
                % (sub,)
            )
        bits = int(text[1:])
        if bits < 1 or bits > 64 or (text[0] == "u" and bits == 64):
            raise ValueError(
                "kv_bitfield type must be i1..i64 or u1..u63: %r"
                % (sub,)
            )
        offset = sub.get("offset")
        if isinstance(offset, bool):
            raise ValueError(
                "kv_bitfield offset must be an integer or '#n': %r"
                % (sub,)
            )
        if isinstance(offset, int):
            bit_offset = offset
        elif isinstance(offset, str) and offset.startswith("#") \
                and offset[1:].isdigit():
            bit_offset = int(offset[1:]) * bits
        else:
            raise ValueError(
                "kv_bitfield offset must be an integer or '#n': %r"
                % (sub,)
            )
        value = None
        if kind in ("set", "incrby"):
            value = sub.get("value")
            if value is None:
                raise ValueError(
                    "kv_bitfield %s needs a value: %r" % (kind, sub)
                )
            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(
                    "kv_bitfield %s value must be an integer: %r"
                    % (kind, sub)
                )
        parsed.append((kind, bits, bit_offset, value))
    return parsed


def _bitfield_audit_problem(parsed):
    """The first thing a parsed kv_bitfield op would fail on in
    cinder, or None: an offset that would run a field past 2^32
    bits, or a SET / INCRBY value outside the signed 64-bit
    range."""
    for kind, bits, bit_offset, value in parsed:
        if kind == "overflow":
            continue
        if bit_offset < 0 or bit_offset + bits > 4294967296:
            return "bit offset is out of range"
        if kind in ("set", "incrby") and (
                value < -(1 << 63) or value > (1 << 63) - 1):
            return "value is not an integer or out of range"
    return None


def _format_key_list(keys):
    """Key names quoted and comma-joined for one audit line, with
    the rest counted when there are more than a few: a kv_mset can
    hold many keys and the audit line still has to stay readable."""
    keys = sorted(keys)
    shown = keys[:5]
    text = ", ".join(repr(k) for k in shown)
    if len(keys) > len(shown):
        text += ", and %d more" % (len(keys) - len(shown))
    return text


def _mset_values(op):
    """The key/value pairs for a kv_mset in a write plan: a
    non-empty object of string key names to string values, as in
    the tool itself. Anything else raises ValueError, so the
    caller reports the op as not audited instead of guessing."""
    values = op.get("values")
    if not isinstance(values, dict) or not values:
        raise ValueError(
            "kv_mset values must be a non-empty object: %r" % (values,)
        )
    for key, value in values.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValueError(
                "kv_mset values must map string key names to string "
                "values: %r" % (values,)
            )
    return values


def _audit_del(client, op):
    """Audit one multi-key kv_del op: every key in `keys` is probed
    live, because one DEL can delete several keys at once and each
    has its own type, size, and TTL. A key named twice is deleted
    once, so the audit probes each distinct key. Returns (verdict,
    line)."""
    keys = _del_exists_keys_args(op, "kv_del")
    distinct = sorted(set(keys))
    flags = []
    existed = 0
    for key in distinct:
        if client.command("EXISTS", key) == 0:
            continue
        existed += 1
        ttl = client.command("TTL", key)
        if ttl == -2:
            # The key expired while auditing; the delete is a no-op.
            existed -= 1
            continue
        try:
            kind, size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The key expired between the TTL read and the probe.
            existed -= 1
            continue
        large = (
            (kind == "string" and size_value >= HEALTH_BIG_STRING_BYTES)
            or (kind != "string" and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
        )
        if ttl == -1:
            flags.append("%r deletes a key that never expires" % key)
        if large:
            flags.append("%r deletes a large key (%s)" % (key, size))
        if kind != "string":
            flags.append("%r deletes a %s of %s" % (key, kind, size))
    if flags:
        return "risky", "kv_del %s — %s" % (
            _format_key_list(distinct), "; ".join(flags))
    if existed == 0:
        return "safe", (
            "kv_del %s — no-op, none of the keys exist"
            % _format_key_list(distinct))
    if existed < len(distinct):
        return "caution", (
            "kv_del %s — deletes %d existing key(s); %d of the keys "
            "do not exist"
            % (_format_key_list(distinct), existed,
               len(distinct) - existed)
        )
    return "caution", (
        "kv_del %s — deletes %d existing key(s)"
        % (_format_key_list(distinct), existed)
    )


def _audit_mset(client, op):
    """Audit one kv_mset op: every key in `values` is probed live,
    because one MSET can overwrite several keys at once and each
    has its own type, size, and TTL. Returns (verdict, line)."""
    values = _mset_values(op)
    keys = sorted(values)
    flags = []
    existed = 0
    for key in keys:
        if client.command("EXISTS", key) == 0:
            continue
        existed += 1
        ttl = client.command("TTL", key)
        if ttl == -2:
            # The key expired while auditing; the write creates it.
            existed -= 1
            continue
        try:
            kind, size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The key expired between the TTL read and the probe.
            existed -= 1
            continue
        large = (
            (kind == "string" and size_value >= HEALTH_BIG_STRING_BYTES)
            or (kind != "string" and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
        )
        if kind != "string":
            flags.append(
                "%r would replace a %s of %s with a string, destroying "
                "its contents" % (key, kind, size)
            )
        if ttl == -1:
            flags.append("%r overwrites a key that never expires" % key)
        if large:
            flags.append("%r overwrites a large key (%s)" % (key, size))
    if flags:
        return "risky", "kv_mset %s — %s" % (
            _format_key_list(keys), "; ".join(flags))
    new = len(keys) - existed
    if existed == 0:
        return "caution", (
            "kv_mset %s — creates %d new key(s) with no expiry"
            % (_format_key_list(keys), len(keys))
        )
    if new:
        return "caution", (
            "kv_mset %s — overwrites %d existing key(s) and creates "
            "%d new key(s) with no expiry"
            % (_format_key_list(keys), existed, new)
        )
    return "caution", (
        "kv_mset %s — overwrites %d existing key(s)"
        % (_format_key_list(keys), existed)
    )


def _audit_xreadgroup(client, op):
    """Audit one kv_xreadgroup op: every stream in `streams` is
    probed live, because one read can deliver entries on several
    streams at once and each has its own type, TTL, and group. A
    ">" read delivers new entries to the consumer and records them
    in the group's pending list until XACK; an explicit-ID read
    only re-reads this consumer's pending entries and changes no
    delivery state. BLOCK does not change the verdict: a blocked
    ">" read still delivers when entries arrive, and a blocked
    explicit-ID read still changes no delivery state — it only
    waits out the timeout, since new entries are never pending
    for that consumer. Returns (verdict, line)."""
    group, consumer, keys, ids, _count, block = _xreadgroup_args(op)
    risky = []
    caution = []
    safe = []
    wait = ("; waits up to %dms for new entries" % block
            if block is not None else "")
    for key, id_value in zip(keys, ids):
        if client.command("EXISTS", key) == 0:
            risky.append(
                "%r would fail: no such key or consumer group %r"
                % (key, group)
            )
            continue
        ttl = client.command("TTL", key)
        if ttl == -2:
            # The key expired while auditing; the read would fail.
            risky.append(
                "%r would fail: no such key or consumer group %r"
                % (key, group)
            )
            continue
        try:
            kind, _size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The key expired between the TTL read and the probe.
            risky.append(
                "%r would fail: no such key or consumer group %r"
                % (key, group)
            )
            continue
        if kind != "stream":
            risky.append(
                "%r would fail with WRONGTYPE: the key is a %s of %s"
                % (key, kind, size)
            )
            continue
        try:
            client.command("XPENDING", key, group)
        except RespError as exc:
            if "NOGROUP" in str(exc):
                risky.append(
                    "%r would fail: no such consumer group %r"
                    % (key, group)
                )
                continue
            raise
        if id_value == ">":
            if ttl == -1:
                caution.append(
                    "delivers new entries to consumer %r in group %r "
                    "on stream %r, recording them in the pending list "
                    "until XACK%s, on a stream that never expires"
                    % (consumer, group, key, wait)
                )
            else:
                caution.append(
                    "delivers new entries to consumer %r in group %r "
                    "on stream %r, recording them in the pending list "
                    "until XACK%s" % (consumer, group, key, wait)
                )
        else:
            safe.append(
                "re-reads the pending entries of consumer %r in group "
                "%r on stream %r without changing delivery state%s"
                % (consumer, group, key, wait)
            )
    if risky:
        return "risky", "kv_xreadgroup — %s" % "; ".join(
            risky + caution + safe)
    if caution:
        return "caution", "kv_xreadgroup — %s" % "; ".join(caution + safe)
    return "safe", "kv_xreadgroup — %s" % "; ".join(safe)


def _audit_xgroup_create(client, op):
    """Audit one kv_xgroup_create op: the stream is probed live,
    and the group is probed with XPENDING — it answers for a group
    that exists and fails NOGROUP for one that does not. A group
    that already exists fails BUSYGROUP, and creating one on a
    missing key fails unless mkstream is set. Returns (verdict,
    line)."""
    key, group, id_value, mkstream = _xgroup_create_args(op)
    if client.command("EXISTS", key) == 0:
        if mkstream:
            return "caution", (
                "kv_xgroup_create — creates consumer group %r on a "
                "new empty stream %r, with no expiry"
                % (group, key)
            )
        return "risky", (
            "kv_xgroup_create — %r would fail: no such key; pass "
            "mkstream to create the stream" % key
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the create would fail.
        if mkstream:
            return "caution", (
                "kv_xgroup_create — creates consumer group %r on a "
                "new empty stream %r, with no expiry"
                % (group, key)
            )
        return "risky", (
            "kv_xgroup_create — %r would fail: no such key; pass "
            "mkstream to create the stream" % key
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        if mkstream:
            return "caution", (
                "kv_xgroup_create — creates consumer group %r on a "
                "new empty stream %r, with no expiry"
                % (group, key)
            )
        return "risky", (
            "kv_xgroup_create — %r would fail: no such key; pass "
            "mkstream to create the stream" % key
        )
    if kind != "stream":
        return "risky", (
            "kv_xgroup_create — %r would fail with WRONGTYPE: the "
            "key is a %s of %s" % (key, kind, size)
        )
    try:
        client.command("XPENDING", key, group)
    except RespError as exc:
        if "NOGROUP" in str(exc):
            if ttl == -1:
                return "caution", (
                    "kv_xgroup_create — creates consumer group %r on "
                    "stream %r starting at %r, on a stream that never "
                    "expires" % (group, key, id_value)
                )
            return "safe", (
                "kv_xgroup_create — creates consumer group %r on "
                "stream %r starting at %r" % (group, key, id_value)
            )
        raise
    return "risky", (
        "kv_xgroup_create — %r would fail with BUSYGROUP: consumer "
        "group %r already exists" % (key, group)
    )


def _audit_xack(client, op):
    """Audit one kv_xack op: the stream and the group are probed
    live, and the pending list is read with the extended XPENDING
    form so the ids that are actually pending are known — acking
    drops them from the pending list, while the entries stay in
    the stream, so nothing is lost. A bare-millisecond id is
    normalised to its first sequence before comparing, as cinder
    reads it. Returns (verdict, line)."""
    key, group, ids = _xack_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xack — %r would fail: no such key or consumer group "
            "%r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the ack would fail.
        return "risky", (
            "kv_xack — %r would fail: no such key or consumer group "
            "%r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xack — %r would fail: no such key or consumer group "
            "%r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xack — %r would fail with WRONGTYPE: the key is a "
            "%s of %s" % (key, kind, size)
        )
    try:
        total = client.command("XPENDING", key, group)[0]
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xack — %r would fail: no such consumer group %r"
                % (key, group)
            )
        raise
    if total == 0:
        return "safe", (
            "kv_xack — no-op, nothing is pending in consumer group "
            "%r on stream %r" % (group, key)
        )
    checked = min(total, MAX_XPENDING_ENTRIES)
    pending = client.command("XPENDING", key, group, "-", "+", checked)
    pending_ids = {entry[0] for entry in pending}
    acked = [i for i in ids if _xack_normalised_id(i) in pending_ids]
    missed = [i for i in ids if _xack_normalised_id(i) not in pending_ids]
    if total > MAX_XPENDING_ENTRIES and missed:
        # Only the first 1000 pending entries were checked, so an
        # id outside them may still be pending.
        return "caution", (
            "kv_xack — drops %d pending %s from consumer group %r "
            "on stream %r, but only the first %d of %d pending "
            "entries were checked, so the other %d %s may still be "
            "pending"
            % (len(acked), "entry" if len(acked) == 1 else "entries",
               group, key, MAX_XPENDING_ENTRIES, total, len(missed),
               "id" if len(missed) == 1 else "ids")
        )
    if not acked:
        return "safe", (
            "kv_xack — no-op, none of the %d %s are pending in "
            "consumer group %r on stream %r"
            % (len(ids), "id" if len(ids) == 1 else "ids", group, key)
        )
    if not missed:
        return "safe", (
            "kv_xack — drops %d pending %s from consumer group %r "
            "on stream %r; the entries stay in the stream"
            % (len(acked), "entry" if len(acked) == 1 else "entries",
               group, key)
        )
    return "safe", (
        "kv_xack — drops %d pending %s from consumer group %r on "
        "stream %r and %d %s change nothing, since they are not "
        "pending; the entries stay in the stream"
        % (len(acked), "entry" if len(acked) == 1 else "entries",
           group, key, len(missed),
           "id" if len(missed) == 1 else "ids")
    )


def _xack_normalised_id(id_value):
    """One kv_xack id as the pending list spells it: a bare
    millisecond is the first sequence of that millisecond, so
    "2000" is "2000-0"; "ms-seq" is already spelled that way."""
    if "-" not in id_value:
        return "%s-0" % id_value
    return id_value


def _audit_xclaim(client, op):
    """Audit one kv_xclaim op: the stream and the group are probed
    live, and the pending list is read with the extended XPENDING
    form so the ids that are actually pending — and how long each
    has been idle — are known. A claim moves pending entries to
    another consumer and bumps their delivery count (or sets it
    with retrycount); the entries stay in the stream, so nothing
    is lost, but a claim on a stream that never expires leaves
    the moved entries pending there until XACK. With FORCE,
    entries in the stream but not pending are claimed too,
    creating new pending records — the audit cannot tell from the
    pending list alone whether such an id is in the stream, so it
    says so instead of guessing. A bare-millisecond id is
    normalised to its first sequence before comparing, as cinder
    reads it. Returns (verdict, line)."""
    (key, group, consumer, min_idle_ms, ids, idle_ms, time_ms,
     retrycount, force, justid) = _xclaim_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xclaim — %r would fail: no such key or consumer "
            "group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the claim would fail.
        return "risky", (
            "kv_xclaim — %r would fail: no such key or consumer "
            "group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xclaim — %r would fail: no such key or consumer "
            "group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xclaim — %r would fail with WRONGTYPE: the key is "
            "a %s of %s" % (key, kind, size)
        )
    try:
        total = client.command("XPENDING", key, group)[0]
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xclaim — %r would fail: no such consumer group "
                "%r" % (key, group)
            )
        raise
    checked = min(total, MAX_XPENDING_ENTRIES)
    pending = (client.command("XPENDING", key, group, "-", "+", checked)
               if checked else [])
    pending_by_id = {entry[0]: entry for entry in pending}
    wanted = []
    for id_value in ids:
        normalised = _xack_normalised_id(id_value)
        if normalised not in wanted:
            wanted.append(normalised)
    claimable = []
    too_fresh = []
    forced = []
    left_out = []
    for normalised in wanted:
        entry = pending_by_id.get(normalised)
        if entry is not None:
            if force or entry[2] >= min_idle_ms:
                claimable.append(normalised)
            else:
                too_fresh.append(normalised)
        elif force:
            forced.append(normalised)
        else:
            left_out.append(normalised)
    if total > MAX_XPENDING_ENTRIES and (too_fresh or left_out):
        # Only the first 1000 pending entries were checked, so an
        # id outside them may still be pending — and idle enough.
        return "caution", (
            "kv_xclaim — moves %d pending %s to consumer %r in "
            "group %r on stream %r, but only the first %d of %d "
            "pending entries were checked, so the other %d %s may "
            "still be claimed"
            % (len(claimable), "entry" if len(claimable) == 1
               else "entries", consumer, group, key,
               MAX_XPENDING_ENTRIES, total,
               len(too_fresh) + len(left_out),
               "id" if len(too_fresh) + len(left_out) == 1 else "ids")
        )
    if not claimable and not forced:
        return "safe", (
            "kv_xclaim — no-op, none of the %d %s can be claimed "
            "by consumer %r in group %r on stream %r"
            % (len(wanted), "id" if len(wanted) == 1 else "ids",
               consumer, group, key)
        )
    retry = (" with the delivery count set to %d" % retrycount
             if retrycount is not None else "")
    parts = []
    if claimable:
        parts.append(
            "moves %d pending %s to consumer %r%s"
            % (len(claimable),
               "entry" if len(claimable) == 1 else "entries",
               consumer, retry)
        )
    if forced:
        parts.append(
            "claims %d %s not currently pending — only the ones "
            "in the stream — creating pending records for them"
            % (len(forced), "entry" if len(forced) == 1 else "entries")
        )
    if too_fresh:
        parts.append(
            "%d %s are not idle enough yet and stay where they are"
            % (len(too_fresh),
               "id" if len(too_fresh) == 1 else "ids")
        )
    if left_out:
        parts.append(
            "%d %s are not pending and stay out of the claim"
            % (len(left_out),
               "id" if len(left_out) == 1 else "ids")
        )
    line = ("kv_xclaim — %s in group %r on stream %r; the entries "
            "stay in the stream"
            % ("; ".join(parts), group, key))
    if ttl == -1:
        return "caution", (
            "%s, on a stream that never expires, where they stay "
            "pending until XACK" % line
        )
    return "safe", line


def _xdel_normalised_id(id_value, top_id):
    """One kv_xdel id as the stream spells it: "-" is the first
    ID (0-0), "+" the top ID, a bare millisecond the first
    sequence of that millisecond; "ms-seq" is already spelled
    that way."""
    if id_value == "-":
        return "0-0"
    if id_value == "+":
        return top_id
    if "-" not in id_value:
        return "%s-0" % id_value
    return id_value


def _audit_xdel(client, op):
    """Audit one kv_xdel op: the stream is probed live, and its
    entries are read with XRANGE so the ids that are actually in
    the stream are known — deleting them removes the entries but
    leaves the key behind, even when the stream is emptied, and
    the deleted entries stay in the consumer groups' pending
    lists, so XPENDING still reports them and a later XAUTOCLAIM
    sweep reports them as deleted. A missing key deletes nothing.
    Returns (verdict, line)."""
    key, ids = _xdel_args(op)
    if client.command("EXISTS", key) == 0:
        return "safe", (
            "kv_xdel — no-op, the key does not exist"
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the delete would
        # answer 0.
        return "safe", (
            "kv_xdel — no-op, the key expired while auditing"
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "safe", (
            "kv_xdel — no-op, the key expired while auditing"
        )
    if kind != "stream":
        return "risky", (
            "kv_xdel — %r would fail with WRONGTYPE: the key is a "
            "%s of %s" % (key, kind, size)
        )
    length = client.command("XLEN", key)
    if length == 0:
        return "safe", (
            "kv_xdel — no-op, the stream is empty"
        )
    # XRANGE with one entry past the audit's read bound: a wider
    # stream is still audited, but only its first 1000 entries
    # are known.
    entries = client.command(
        "XRANGE", key, "-", "+", "COUNT", MAX_XPENDING_ENTRIES + 1)
    entry_ids = {entry[0] for entry in entries}
    top_id = entries[-1][0] if entries else "0-0"
    wanted = []
    for id_value in ids:
        normalised = _xdel_normalised_id(id_value, top_id)
        if normalised not in wanted:
            wanted.append(normalised)
    deleted = [i for i in wanted if i in entry_ids]
    missed = [i for i in wanted if i not in entry_ids]
    if len(entries) > MAX_XPENDING_ENTRIES and missed:
        # Only the first 1000 entries were read, so an id outside
        # them may still be in the stream.
        return "caution", (
            "kv_xdel — deletes %d %s from stream %r, but only the "
            "first %d of %d entries were read, so the other %d %s "
            "may still be deleted"
            % (len(deleted), "entry" if len(deleted) == 1
               else "entries", key, MAX_XPENDING_ENTRIES, length,
               len(missed), "id" if len(missed) == 1 else "ids")
        )
    if not deleted:
        return "safe", (
            "kv_xdel — no-op, none of the %d %s are in stream %r"
            % (len(wanted), "id" if len(wanted) == 1 else "ids", key)
        )
    pending_note = ("; the deleted entries stay in the consumer "
                    "groups' pending lists")
    if len(deleted) == length:
        # Every entry goes, but the key survives: an empty stream
        # with its top ID and groups intact.
        if ttl == -1:
            return "risky", (
                "kv_xdel — deletes every entry of a stream of %s "
                "that never expires, leaving an empty stream behind"
                "%s" % (size, pending_note)
            )
        return "caution", (
            "kv_xdel — deletes every entry of a stream of %s that "
            "%s, leaving an empty stream behind%s"
            % (size, "expires in %s" % _format_ttl(ttl)
               if ttl != -1 else "never expires", pending_note)
        )
    if ttl == -1:
        line = (
            "kv_xdel — deletes %d %s of a stream of %s that never "
            "expires%s"
            % (len(deleted), "entry" if len(deleted) == 1
               else "entries", size, pending_note)
        )
    else:
        line = (
            "kv_xdel — deletes %d %s of a stream of %s that %s%s"
            % (len(deleted), "entry" if len(deleted) == 1
               else "entries", size,
               "expires in %s" % _format_ttl(ttl), pending_note)
        )
    if missed:
        line += ("; %d %s change nothing, since they are not in "
                 "the stream"
                 % (len(missed), "id" if len(missed) == 1 else "ids"))
    if ttl == -1:
        return "caution", line
    return "safe", line


def _audit_xautoclaim(client, op):
    """Audit one kv_xautoclaim op: the stream and the group are
    probed live, the pending list is read with the extended
    XPENDING form and the stream's entries with XRANGE, so the
    entries the sweep would claim — idle strictly longer than
    min-idle-time, from `start` on — and the pending entries
    whose stream entry is gone are known. A sweep claims at most
    COUNT entries and examines at most COUNT * 10 pending
    entries, so the audit simulates the same walk: entries
    skipped as not idle yet are not revisited by continuing the
    cursor, and the next start is the first pending entry the
    sweep did not reach. A claimed entry moves to this consumer
    and stays pending until XACK; a deleted entry is dropped
    from the pending list. Returns (verdict, line)."""
    (key, group, consumer, min_idle_ms, start, count,
     justid) = _xautoclaim_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xautoclaim — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the sweep would fail.
        return "risky", (
            "kv_xautoclaim — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xautoclaim — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xautoclaim — %r would fail with WRONGTYPE: the "
            "key is a %s of %s" % (key, kind, size)
        )
    try:
        total = client.command("XPENDING", key, group)[0]
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xautoclaim — %r would fail: no such consumer "
                "group %r" % (key, group)
            )
        raise
    if total == 0:
        return "safe", (
            "kv_xautoclaim — no-op, nothing is pending in consumer "
            "group %r on stream %r" % (group, key)
        )
    checked = min(total, MAX_XPENDING_ENTRIES)
    pending = client.command("XPENDING", key, group, "-", "+", checked)
    # The stream's entries, one past the audit's read bound: a
    # wider stream is still audited, but only its first 1000
    # entries are known, so a pending id outside them cannot be
    # told from a deleted one.
    entries = client.command(
        "XRANGE", key, "-", "+", "COUNT", MAX_XPENDING_ENTRIES + 1)
    entry_ids = {entry[0] for entry in entries}
    stream_wide = len(entries) > MAX_XPENDING_ENTRIES
    want = count if count is not None else 100
    scan_cap = want * 10
    start_parts = _stream_id_parts(start)
    claimed = []
    deleted = []
    unknown = []
    scanned = 0
    next_start = "0-0"
    for entry_id, _entry_consumer, idle_ms, _deliveries in pending:
        if _stream_id_parts(entry_id) < start_parts:
            continue
        if scanned >= scan_cap or len(claimed) >= want:
            next_start = entry_id
            break
        scanned += 1
        if entry_id not in entry_ids:
            if stream_wide:
                unknown.append(entry_id)
            else:
                deleted.append(entry_id)
            continue
        if idle_ms <= min_idle_ms:
            continue
        claimed.append(entry_id)
    if total > MAX_XPENDING_ENTRIES and (claimed or deleted or unknown):
        # Only the first 1000 pending entries were checked, so
        # the ones past them may still be claimed or deleted.
        return "caution", (
            "kv_xautoclaim — claims %d pending %s for consumer %r "
            "in group %r on stream %r and drops %d deleted %s "
            "from the pending list, but only the first %d of %d "
            "pending entries were checked, so the rest may still "
            "be claimed or dropped"
            % (len(claimed), "entry" if len(claimed) == 1
               else "entries", consumer, group, key, len(deleted),
               "entry" if len(deleted) == 1 else "entries",
               MAX_XPENDING_ENTRIES, total)
        )
    if unknown:
        # A pending id outside the entries that were read: it may
        # be a live entry or a deleted one, and the audit cannot
        # tell which.
        return "caution", (
            "kv_xautoclaim — claims %d pending %s for consumer %r "
            "in group %r on stream %r and drops %d deleted %s "
            "from the pending list, but %d pending %s are past "
            "the entries that were read, so they may be claimed "
            "or dropped too"
            % (len(claimed), "entry" if len(claimed) == 1
               else "entries", consumer, group, key, len(deleted),
               "entry" if len(deleted) == 1 else "entries",
               len(unknown), "id" if len(unknown) == 1 else "ids")
        )
    if not claimed and not deleted:
        return "safe", (
            "kv_xautoclaim — no-op, none of the pending entries "
            "in consumer group %r on stream %r are idle enough "
            "to claim from %r" % (group, key, start)
        )
    parts = []
    if claimed:
        parts.append(
            "claims %d pending %s for consumer %r"
            % (len(claimed),
               "entry" if len(claimed) == 1 else "entries", consumer)
        )
    if deleted:
        parts.append(
            "drops %d deleted %s from the pending list"
            % (len(deleted),
               "entry" if len(deleted) == 1 else "entries")
        )
    if next_start != "0-0":
        parts.append(
            "continues from %r next time" % next_start
        )
    line = ("kv_xautoclaim — %s in group %r on stream %r from %r; "
            "the claimed entries stay pending until XACK"
            % ("; ".join(parts), group, key, start))
    if justid:
        line += "; JUSTID leaves the delivery counts alone"
    if claimed and ttl == -1:
        return "caution", (
            "%s, on a stream that never expires" % line
        )
    return "safe", line


def _stream_id_parts(id_text):
    """One validated stream ID as an (ms, seq) pair for comparing
    IDs: "ms-seq" is exact, a bare millisecond is the first
    sequence of that millisecond, "-" is the first ID and "+" the
    last. "$" is not an ID — the caller resolves it to the
    stream's top ID first."""
    if id_text == "-":
        return 0, 0
    if id_text == "+":
        return 2 ** 64 - 1, 2 ** 64 - 1
    if "-" not in id_text:
        return int(id_text), 0
    ms_text, seq_text = id_text.split("-", 1)
    return int(ms_text), int(seq_text)


def _audit_xgroup_setid(client, op):
    """Audit one kv_xgroup_setid op: the stream and the group are
    probed live, and the stream's top ID is read with XREVRANGE
    so the move is judged against it — cinder exposes no way to
    read the group's current cursor, so the audit says what the
    next ">" read does from the new ID instead of whether the
    cursor moved. Moving back re-delivers the entries after the
    new ID, bumping their delivery counts and re-stamping their
    delivery times; moving to or past the top delivers nothing
    already in the stream. Either way the pending list is
    untouched by the move itself, and the entries stay in the
    stream either way. When the op carries entries_read, the
    group's current entries-read is read with XINFO GROUPS and
    the line names the old and the new counter, since the next
    ">" read counts from the new value instead of the old one.
    Returns (verdict, line)."""
    key, group, id_value, entries_read = _xgroup_setid_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xgroup_setid — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the setid would fail.
        return "risky", (
            "kv_xgroup_setid — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xgroup_setid — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xgroup_setid — %r would fail with WRONGTYPE: the "
            "key is a %s of %s" % (key, kind, size)
        )
    try:
        client.command("XPENDING", key, group)
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xgroup_setid — %r would fail: no such consumer "
                "group %r" % (key, group)
            )
        raise
    entries_clause = ""
    if entries_read is not None:
        # XPENDING already proved the group exists, so the
        # group is in the XINFO GROUPS reply.
        current = None
        for candidate in _xinfo_groups_result(
                client.command("XINFO", "GROUPS", key) or []):
            if candidate["name"] == group:
                current = candidate["entries_read"]
                break
        was = "null" if current is None else str(current)
        entries_clause = ("; entries-read set to %d (was %s)"
                          % (entries_read, was))
    top_entries = client.command("XREVRANGE", key, "+", "-", "COUNT", 1)
    top = (_stream_id_parts(top_entries[0][0])
           if top_entries else (0, 0))
    target = top if id_value == "$" else _stream_id_parts(id_value)
    if target < top:
        return "caution", (
            "kv_xgroup_setid — moves consumer group %r on stream "
            "%r back to %r; the next '>' read delivers the entries "
            "after %r again, recording them in the pending list "
            "until XACK — the move itself leaves the pending list "
            "untouched%s%s"
            % (group, key, id_value, id_value,
               ", on a stream that never expires" if ttl == -1 else "",
               entries_clause)
        )
    if target > top:
        return "safe", (
            "kv_xgroup_setid — moves consumer group %r on stream "
            "%r past the top ID to %r; the next '>' read delivers "
            "only entries added after %r, and the entries already "
            "in the stream are never delivered as new entries — "
            "the pending list is untouched%s"
            % (group, key, id_value, id_value, entries_clause)
        )
    return "safe", (
        "kv_xgroup_setid — moves consumer group %r on stream %r "
        "to %r, the top ID; the next '>' read delivers only "
        "entries added after it, and the pending list is untouched%s"
        % (group, key, id_value, entries_clause)
    )


def _audit_xgroup_destroy(client, op):
    """Audit one kv_xgroup_destroy op: the stream and the group
    are probed live, and the pending list is read with XPENDING
    so a destroy that would drop unacknowledged work is judged
    against it. Destroying a group drops its cursor, its
    consumers and its pending list — the entries stay in the
    stream, and a group created again from "0" would deliver
    them again, but the delivery state itself is gone. A group
    with pending entries is risky, a group with nothing pending
    is caution, and a group that does not exist is a safe no-op
    answering 0. Returns (verdict, line)."""
    key, group = _xgroup_destroy_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xgroup_destroy — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the destroy would fail.
        return "risky", (
            "kv_xgroup_destroy — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xgroup_destroy — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xgroup_destroy — %r would fail with WRONGTYPE: the "
            "key is a %s of %s" % (key, kind, size)
        )
    try:
        total = client.command("XPENDING", key, group)[0]
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "safe", (
                "kv_xgroup_destroy — no-op, no such consumer group "
                "%r on stream %r" % (group, key)
            )
        raise
    if total == 0:
        return "caution", (
            "kv_xgroup_destroy — drops consumer group %r on stream "
            "%r — its cursor and consumers; the stream and its "
            "entries survive, and a group created again from '0' "
            "would deliver the entries again" % (group, key)
        )
    return "risky", (
        "kv_xgroup_destroy — drops consumer group %r on stream %r "
        "with %d pending %s; the entries stay in the stream, but "
        "the group's delivery state is gone, so the pending work "
        "would have to be re-read through another group"
        % (group, key, total,
           "entry" if total == 1 else "entries")
    )


def _audit_xgroup_delconsumer(client, op):
    """Audit one kv_xgroup_delconsumer op: the stream and the
    group are probed live, and the pending summary is read with
    XPENDING so a delete that would drop unacknowledged work is
    judged against the consumer's own count. Dropping a consumer
    deletes its pending entries with it — the entries stay in the
    stream, but they become unclaimable, so they would have to be
    re-read through another consumer or group. A consumer holding
    pending entries is risky, a consumer holding none is safe —
    the delete drops only the consumer itself and answers 0, and
    a consumer that does not exist at all answers 0 too, so the
    two cannot be told apart and are judged together. Returns
    (verdict, line)."""
    key, group, consumer = _xgroup_delconsumer_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xgroup_delconsumer — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the delete would fail.
        return "risky", (
            "kv_xgroup_delconsumer — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xgroup_delconsumer — %r would fail: no such key or "
            "consumer group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xgroup_delconsumer — %r would fail with WRONGTYPE: "
            "the key is a %s of %s" % (key, kind, size)
        )
    try:
        _total, _min_id, _max_id, consumers = client.command(
            "XPENDING", key, group)
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xgroup_delconsumer — %r would fail: no such key "
                "or consumer group %r" % (key, group)
            )
        raise
    for name, count in consumers:
        if name != consumer:
            continue
        return "risky", (
            "kv_xgroup_delconsumer — drops consumer %r in group %r "
            "on stream %r with %d pending %s; the entries stay in "
            "the stream, but they become unclaimable, so the "
            "pending work would have to be re-read through another "
            "consumer or group"
            % (consumer, group, key, count,
               "entry" if count == 1 else "entries")
        )
    return "safe", (
        "kv_xgroup_delconsumer — consumer %r holds no pending "
        "entries in group %r on stream %r, so deleting it drops "
        "only the consumer and answers 0" % (consumer, group, key)
    )


def _audit_xgroup_createconsumer(client, op):
    """Audit one kv_xgroup_createconsumer op: the stream and the
    group are probed live, and the pending summary is read with
    XPENDING so a create for a consumer that already holds
    pending entries is named exactly. Creating a consumer adds
    it to the group with no pending entries — it changes no
    delivery state, the group's cursor, the other consumers and
    their pending entries are untouched, and the stream is
    untouched — so it is safe either way: a consumer that
    already exists answers 0 and changes nothing, and a new one
    starts empty. A consumer that holds no pending entries
    cannot be told apart from one that does not exist at all
    from the pending list alone, so the two are judged together.
    Returns (verdict, line)."""
    key, group, consumer = _xgroup_createconsumer_args(op)
    if client.command("EXISTS", key) == 0:
        return "risky", (
            "kv_xgroup_createconsumer — %r would fail: no such key "
            "or consumer group %r" % (key, group)
        )
    ttl = client.command("TTL", key)
    if ttl == -2:
        # The key expired while auditing; the create would fail.
        return "risky", (
            "kv_xgroup_createconsumer — %r would fail: no such key "
            "or consumer group %r" % (key, group)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        # The key expired between the TTL read and the probe.
        return "risky", (
            "kv_xgroup_createconsumer — %r would fail: no such key "
            "or consumer group %r" % (key, group)
        )
    if kind != "stream":
        return "risky", (
            "kv_xgroup_createconsumer — %r would fail with WRONGTYPE: "
            "the key is a %s of %s" % (key, kind, size)
        )
    try:
        _total, _min_id, _max_id, consumers = client.command(
            "XPENDING", key, group)
    except RespError as exc:
        if "NOGROUP" in str(exc):
            return "risky", (
                "kv_xgroup_createconsumer — %r would fail: no such key "
                "or consumer group %r" % (key, group)
            )
        raise
    for name, count in consumers:
        if name != consumer:
            continue
        return "safe", (
            "kv_xgroup_createconsumer — consumer %r already exists "
            "in group %r on stream %r with %d pending %s, so "
            "creating it again answers 0 and changes nothing"
            % (consumer, group, key, count,
               "entry" if count == 1 else "entries")
        )
    return "safe", (
        "kv_xgroup_createconsumer — creates consumer %r in group "
        "%r on stream %r with no pending entries, or the consumer "
        "already exists with none, in which case the call answers "
        "0; either way no delivery state changes"
        % (consumer, group, key)
    )


def _audit_lmove(client, op, name="kv_lmove"):
    """Audit one kv_lmove / kv_blmove / kv_rpoplpush /
    kv_brpoplpush op: the source and the
    destination are both probed live, because the move reads
    the source, writes the destination, and deletes the
    source when its last element leaves. Cinder errors on a
    wrong-type destination before touching the source once
    the source has an element, and a missing source moves
    nothing — the blocking pair instead waits up to its
    timeout for
    an element to appear (a wrong-type destination is not
    even looked at until then, so it does not make a
    missing-source plan risky) — so both are checked in
    that order. Returns (verdict, line)."""
    source, destination, _from, _to, timeout = \
        _lmove_audit_args(op, name)
    if client.command("EXISTS", source) == 0:
        if timeout is not None:
            return "safe", (
                "%s %r — the source key does not exist "
                "now; waits up to %ss for an element to "
                "appear, then no-op if none does"
                % (name, source, timeout)
            )
        return "safe", (
            "%s %r — no-op, the source key does not exist"
            % (name, source)
        )
    ttl = client.command("TTL", source)
    if ttl == -2:
        if timeout is not None:
            return "safe", (
                "%s %r — the source expired while "
                "auditing; waits up to %ss for an element to "
                "appear, then no-op if none does"
                % (name, source, timeout)
            )
        return "safe", (
            "%s %r — no-op, the source expired while auditing"
            % (name, source)
        )
    try:
        kind, size_value, size, _sample = _inspect_key(client, source)
    except ValueError:
        if timeout is not None:
            return "safe", (
                "%s %r — the source expired while "
                "auditing; waits up to %ss for an element to "
                "appear, then no-op if none does"
                % (name, source, timeout)
            )
        return "safe", (
            "%s %r — no-op, the source expired while auditing"
            % (name, source)
        )
    if kind != "list":
        return "risky", (
            "%s %r — would fail with WRONGTYPE: the source is "
            "a %s of %s" % (name, source, kind, size)
        )
    dest_exists = client.command("EXISTS", destination) != 0
    dest_text = "into %r" % destination
    if dest_exists:
        try:
            dest_kind, _dv, dest_size, _ds = _inspect_key(
                client, destination)
        except ValueError:
            # The destination expired while auditing; the move
            # creates it.
            dest_exists = False
            dest_text = "creating %r" % destination
        else:
            if dest_kind != "list":
                return "risky", (
                    "%s %r — would fail with WRONGTYPE: the "
                    "destination %r is a %s of %s"
                    % (name, source, destination, dest_kind, dest_size)
                )
    else:
        dest_text = "creating %r" % destination
    if source == destination:
        # A move within one key is a rotation: the element stays
        # in the same list, so nothing is added or removed.
        return "safe", (
            "%s %r — rotates one element within the list; "
            "nothing is added or removed" % (name, source)
        )
    if size_value <= 1:
        # The only element leaves: the source key is deleted.
        if ttl == -1:
            return "risky", (
                "%s %r — moves the only element out of a list "
                "that never expires, deleting the key"
                % (name, source)
            )
        return "caution", (
            "%s %r — moves the only element out, deleting the "
            "source key" % (name, source)
        )
    if ttl == -1:
        return "caution", (
            "%s %r — moves one element from a list of %s that "
            "never expires, %s" % (name, source, size, dest_text)
        )
    return "safe", (
        "%s %r — moves one element from a list of %s that %s, "
        "%s" % (name, source, size,
                "expires in %s" % _format_ttl(ttl), dest_text)
    )

def _audit_smove(client, op):
    """Audit one kv_smove op: the source and the destination are
    both probed live, because the move reads the source, writes
    the destination, and deletes the source when its last member
    leaves. Cinder answers 0 for a missing source before looking
    at the destination, but type-checks an existing destination
    before membership, so a wrong-type destination errors even
    for a member the source does not hold; both are checked in
    that order. Returns (verdict, line)."""
    source, destination, member = _smove_audit_args(op)
    if client.command("EXISTS", source) == 0:
        return "safe", (
            "kv_smove %r — no-op, the source key does not exist"
            % source
        )
    ttl = client.command("TTL", source)
    if ttl == -2:
        return "safe", (
            "kv_smove %r — no-op, the source expired while auditing"
            % source
        )
    try:
        kind, size_value, size, _sample = _inspect_key(client, source)
    except ValueError:
        return "safe", (
            "kv_smove %r — no-op, the source expired while auditing"
            % source
        )
    if kind != "set":
        return "risky", (
            "kv_smove %r — would fail with WRONGTYPE: the source is "
            "a %s of %s" % (source, kind, size)
        )
    dest_exists = client.command("EXISTS", destination) != 0
    dest_holds = False
    dest_text = "into %r" % destination
    if dest_exists and destination != source:
        try:
            dest_kind, _dv, dest_size, _ds = _inspect_key(
                client, destination)
        except ValueError:
            # The destination expired while auditing; the move
            # creates it.
            dest_exists = False
            dest_text = "creating %r" % destination
        else:
            if dest_kind != "set":
                return "risky", (
                    "kv_smove %r — would fail with WRONGTYPE: the "
                    "destination %r is a %s of %s"
                    % (source, destination, dest_kind, dest_size)
                )
            dest_holds = client.command(
                "SISMEMBER", destination, member) == 1
            if dest_holds:
                dest_text = (
                    "into %r, which already holds the member, so "
                    "only the source changes" % destination)
    elif not dest_exists:
        dest_text = "creating %r" % destination
    if client.command("SISMEMBER", source, member) != 1:
        return "safe", (
            "kv_smove %r — no-op, the source does not hold %r"
            % (source, member)
        )
    if source == destination:
        # A move within one key changes nothing: the member is
        # already where it would land.
        return "safe", (
            "kv_smove %r — no-op, %r is already in the set it "
            "would move to" % (source, member)
        )
    if size_value <= 1:
        # The only member leaves: the source key is deleted.
        if ttl == -1:
            return "risky", (
                "kv_smove %r — moves the only member out of a set "
                "that never expires, deleting the key, %s"
                % (source, dest_text)
            )
        return "caution", (
            "kv_smove %r — moves the only member out, deleting "
            "the source key, %s" % (source, dest_text)
        )
    if ttl == -1:
        return "caution", (
            "kv_smove %r — moves one member from a set of %s that "
            "never expires, %s" % (source, size, dest_text)
        )
    return "safe", (
        "kv_smove %r — moves one member from a set of %s that %s, "
        "%s" % (source, size,
                "expires in %s" % _format_ttl(ttl), dest_text)
    )


def _zmpop_audit_args(op, name="kv_zmpop"):
    """The keys, where, count, and timeout for a kv_zmpop /
    kv_bzmpop / kv_bzpopmin / kv_bzpopmax op in a write
    plan, validated like the tool's own arguments. Anything
    else raises ValueError, so the caller reports the op as
    not audited instead of guessing."""
    keys = op.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError(
            "%s keys must be a non-empty list: %r" % (name, keys)
        )
    if len(keys) > 1000:
        raise ValueError(
            "%s scans at most 1000 keys; narrow the list" % name
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError(
                "%s keys must be strings: %r" % (name, key)
            )
    if name in ("kv_bzpopmin", "kv_bzpopmax"):
        # Single-member pops: no where/count, count is 1.
        where, count = name[-3:], 1
    else:
        where = op.get("where")
        if not isinstance(where, str) or \
                where.lower() not in ("min", "max"):
            raise ValueError(
                '%s where must be "min" or "max": %r'
                % (name, where)
            )
        count = op.get("count", 1)
        if not _is_int(count) or int(count) < 1:
            raise ValueError(
                "%s count is not a positive integer: %r"
                % (name, count)
            )
    timeout = None
    if name != "kv_zmpop":
        timeout = op.get("timeout")
        if isinstance(timeout, bool) or \
                not isinstance(timeout, (int, float)) or \
                timeout != timeout or timeout <= 0 or timeout > 4:
            raise ValueError(
                "%s timeout must be a number more than "
                "0 and at most 4 seconds: %r" % (name, timeout)
            )
    return list(keys), where.upper(), int(count), timeout


def _audit_zmpop(client, op, name="kv_zmpop"):
    """Audit one kv_zmpop / kv_bzmpop / kv_bzpopmin /
    kv_bzpopmax op: the keys are probed live in
    order, because the pop lands on the first non-empty sorted
    set — a missing key is skipped, a wrong-type key met
    before any non-empty set is a WRONGTYPE error that pops
    nothing, and keys after the one popped from are never
    looked at, as in cinder. The verdict then mirrors the
    kv_zpopmin / kv_zpopmax one for that key. Returns
    (verdict, line)."""
    keys, _where, count, timeout = _zmpop_audit_args(op, name)
    for key in keys:
        if client.command("EXISTS", key) == 0:
            continue
        ttl = client.command("TTL", key)
        if ttl == -2:
            # Expired while auditing: cinder would skip it.
            continue
        try:
            kind, size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            continue
        if kind != "zset":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the "
                "first non-missing key is a %s of %s, so nothing "
                "is popped" % (name, key, kind, size)
            )
        if size_value == 0:
            continue
        ttl_text = ("no expiry" if ttl == -1
                    else "expires in %s" % _format_ttl(ttl))
        if count >= size_value:
            # Popping every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "pops every member, deleting a sorted set "
                    "that never expires"
                )
            if size_value >= HEALTH_BIG_CONTAINER_ELEMENTS:
                flags.append(
                    "pops every member of a large sorted set "
                    "(%s)" % size
                )
            if flags:
                return "risky", "%s %r — %s" % (
                    name, key, "; ".join(flags))
            return "caution", (
                "%s %r — pops every member of a sorted "
                "set of %s that %s" % (name, key, size, ttl_text)
            )
        return "caution", (
            "%s %r — removes %d of %d members"
            % (name, key, count, size_value)
        )
    if timeout is not None:
        return "safe", (
            "%s — every key is missing now; waits up to %ss "
            "for one to appear, then no-op if none does"
            % (name, timeout)
        )
    return "safe", (
        "%s — no-op, every key is missing" % name
    )


def _lmpop_audit_args(op, name="kv_lmpop"):
    """The keys, where, count, and timeout for a kv_lmpop /
    kv_blmpop / kv_blpop / kv_brpop op in a write
    plan, validated like the tool's own arguments. Anything
    else raises ValueError, so the caller reports the op as
    not audited instead of guessing."""
    keys = op.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError(
            "%s keys must be a non-empty list: %r" % (name, keys)
        )
    if len(keys) > 1000:
        raise ValueError(
            "%s scans at most 1000 keys; narrow the list" % name
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError(
                "%s keys must be strings: %r" % (name, key)
            )
    if name in ("kv_blpop", "kv_brpop"):
        # Single-element pops: no where/count, count is 1.
        where = "left" if name == "kv_blpop" else "right"
        count = 1
    else:
        where = op.get("where")
        if not isinstance(where, str) or \
                where.lower() not in ("left", "right"):
            raise ValueError(
                '%s where must be "left" or "right": %r'
                % (name, where)
            )
        count = op.get("count", 1)
        if not _is_int(count) or int(count) < 1:
            raise ValueError(
                "%s count is not a positive integer: %r"
                % (name, count)
            )
    timeout = None
    if name != "kv_lmpop":
        timeout = op.get("timeout")
        if isinstance(timeout, bool) or \
                not isinstance(timeout, (int, float)) or \
                timeout != timeout or timeout <= 0 or timeout > 4:
            raise ValueError(
                "%s timeout must be a number more than "
                "0 and at most 4 seconds: %r" % (name, timeout)
            )
    return list(keys), where.upper(), int(count), timeout


def _audit_lmpop(client, op, name="kv_lmpop"):
    """Audit one kv_lmpop / kv_blmpop / kv_blpop / kv_brpop
    op: the keys are probed live in
    order, because the pop lands on the first non-empty list
    — a missing key is skipped, a wrong-type key met before
    any non-empty list is a WRONGTYPE error that pops
    nothing, and keys after the one popped from are never
    looked at, as in cinder. The verdict then mirrors the
    kv_lpop / kv_rpop one for that key, scaled by count.
    Returns (verdict, line)."""
    keys, _where, count, timeout = _lmpop_audit_args(op, name)
    for key in keys:
        if client.command("EXISTS", key) == 0:
            continue
        ttl = client.command("TTL", key)
        if ttl == -2:
            # Expired while auditing: cinder would skip it.
            continue
        try:
            kind, size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            continue
        if kind != "list":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the "
                "first non-missing key is a %s of %s, so nothing "
                "is popped" % (name, key, kind, size)
            )
        if size_value == 0:
            continue
        ttl_text = ("no expiry" if ttl == -1
                    else "expires in %s" % _format_ttl(ttl))
        if count >= size_value:
            # Popping every element deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "pops every element, deleting a list that "
                    "never expires"
                )
            if size_value >= HEALTH_BIG_CONTAINER_ELEMENTS:
                flags.append(
                    "pops every element of a large list "
                    "(%s)" % size
                )
            if flags:
                return "risky", "%s %r — %s" % (
                    name, key, "; ".join(flags))
            return "caution", (
                "%s %r — pops every element of a list of "
                "%s that %s" % (name, key, size, ttl_text)
            )
        return "caution", (
            "%s %r — removes %d of %d elements"
            % (name, key, count, size_value)
        )
    if timeout is not None:
        return "safe", (
            "%s — every key is missing now; waits up to %ss "
            "for one to appear, then no-op if none does"
            % (name, timeout)
        )
    return "safe", (
        "%s — no-op, every key is missing" % name
    )


def _rename_audit_args(op, name):
    """The source and destination for a kv_rename / kv_renamenx op
    in a write plan, validated like the tool's own arguments.
    Anything else raises ValueError, so the caller reports the op
    as not audited instead of guessing."""
    source = op.get("source")
    if not isinstance(source, str):
        raise ValueError(
            "%s source must be a string: %r" % (name, source)
        )
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string: %r" % (name, destination)
        )
    return source, destination


def _audit_rename(client, op):
    """Audit one kv_rename / kv_renamenx op: the source and the
    destination are both probed live, because the rename moves the
    value — whatever type it holds, TTL and all — deletes the source
    name, and, for RENAME, destroys whatever the destination held.
    RENAME has no WRONGTYPE: it moves any type. A missing source or
    a source renamed onto itself errors in cinder and changes
    nothing, and a RENAMENX onto an existing destination answers 0
    and moves nothing, so all three are safe no-ops. Overwriting a
    destination is judged like deleting it: risky when it never
    expires, is large, or is a container, caution when it expires
    soon enough to be a small expiring string. Moving a key that
    never expires under a new name is caution — the value survives,
    but the old name disappears — and moving one that expires is
    safe. Returns (verdict, line)."""
    name = op.get("op")
    source, destination = _rename_audit_args(op, name)
    if source == destination:
        return "safe", (
            "%s %r — no-op, the source and destination are the same "
            "key" % (name, source)
        )
    if client.command("EXISTS", source) == 0:
        return "safe", (
            "%s %r — no-op, the source key does not exist"
            % (name, source)
        )
    ttl = client.command("TTL", source)
    if ttl == -2:
        return "safe", (
            "%s %r — no-op, the source expired while auditing"
            % (name, source)
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, source)
    except ValueError:
        return "safe", (
            "%s %r — no-op, the source expired while auditing"
            % (name, source)
        )
    dest_exists = client.command("EXISTS", destination) != 0
    if dest_exists:
        if name == "kv_renamenx":
            return "safe", (
                "kv_renamenx %r — no-op, the destination %r already "
                "exists" % (source, destination)
            )
        dest_ttl = client.command("TTL", destination)
        if dest_ttl == -2:
            # The destination expired while auditing; the rename
            # creates it.
            dest_exists = False
        else:
            try:
                dest_kind, dest_size_value, dest_size, _ds = (
                    _inspect_key(client, destination))
            except ValueError:
                # The destination expired while auditing; the
                # rename creates it.
                dest_exists = False
            else:
                large = (
                    (dest_kind == "string"
                     and dest_size_value >= HEALTH_BIG_STRING_BYTES)
                    or (dest_kind != "string"
                        and dest_size_value
                        >= HEALTH_BIG_CONTAINER_ELEMENTS)
                )
                if dest_ttl == -1 or large or dest_kind != "string":
                    flags = []
                    if dest_ttl == -1:
                        flags.append("never expires")
                    if large:
                        flags.append("is large (%s)" % dest_size)
                    if dest_kind != "string":
                        flags.append(
                            "is a %s of %s" % (dest_kind, dest_size))
                    return "risky", (
                        "kv_rename %r — would overwrite %r, which %s"
                        % (source, destination, "; ".join(flags))
                    )
                return "caution", (
                    "kv_rename %r — overwrites %r, a %s of %s that "
                    "expires in %s"
                    % (source, destination, dest_kind, dest_size,
                       _format_ttl(dest_ttl))
                )
    dest_text = "creating %r" % destination
    if ttl == -1:
        return "caution", (
            "%s %r — renames a %s of %s that never expires, %s"
            % (name, source, kind, size, dest_text)
        )
    return "safe", (
        "%s %r — renames a %s of %s that expires in %s, %s"
        % (name, source, kind, size, _format_ttl(ttl), dest_text)
    )


def _audit_copy(client, op):
    """Audit one kv_copy op: the source and the destination are
    both probed live, because the copy duplicates the value —
    whatever type it holds, TTL and all — under a new name, and,
    with REPLACE, destroys whatever the destination held. COPY
    has no WRONGTYPE: it copies any type. A missing source, a
    source copied onto itself, or a copy onto an existing
    destination without REPLACE answers 0 and changes nothing, so
    all three are safe no-ops. Overwriting a destination is
    judged like deleting it: risky when it never expires, is
    large, or is a container, caution when it expires soon enough
    to be a small expiring string. Copying a key that never
    expires is caution — a second copy of it now exists under a
    new name — and copying one that expires is safe. Returns
    (verdict, line)."""
    source, destination = _rename_audit_args(op, "kv_copy")
    replace = op.get("replace", False)
    if not isinstance(replace, bool):
        raise ValueError(
            "kv_copy replace must be true or false: %r" % (replace,)
        )
    if source == destination:
        return "safe", (
            "kv_copy %r — no-op, the source and destination are the "
            "same key" % source
        )
    if client.command("EXISTS", source) == 0:
        return "safe", (
            "kv_copy %r — no-op, the source key does not exist"
            % source
        )
    ttl = client.command("TTL", source)
    if ttl == -2:
        return "safe", (
            "kv_copy %r — no-op, the source expired while auditing"
            % source
        )
    try:
        kind, _size_value, size, _sample = _inspect_key(client, source)
    except ValueError:
        return "safe", (
            "kv_copy %r — no-op, the source expired while auditing"
            % source
        )
    dest_exists = client.command("EXISTS", destination) != 0
    if dest_exists:
        if not replace:
            return "safe", (
                "kv_copy %r — no-op, the destination %r already "
                "exists and replace was not given"
                % (source, destination)
            )
        dest_ttl = client.command("TTL", destination)
        if dest_ttl == -2:
            # The destination expired while auditing; the copy
            # creates it.
            dest_exists = False
        else:
            try:
                dest_kind, dest_size_value, dest_size, _ds = (
                    _inspect_key(client, destination))
            except ValueError:
                # The destination expired while auditing; the
                # copy creates it.
                dest_exists = False
            else:
                large = (
                    (dest_kind == "string"
                     and dest_size_value >= HEALTH_BIG_STRING_BYTES)
                    or (dest_kind != "string"
                        and dest_size_value
                        >= HEALTH_BIG_CONTAINER_ELEMENTS)
                )
                if dest_ttl == -1 or large or dest_kind != "string":
                    flags = []
                    if dest_ttl == -1:
                        flags.append("never expires")
                    if large:
                        flags.append("is large (%s)" % dest_size)
                    if dest_kind != "string":
                        flags.append(
                            "is a %s of %s" % (dest_kind, dest_size))
                    return "risky", (
                        "kv_copy %r — would overwrite %r, which %s"
                        % (source, destination, "; ".join(flags))
                    )
                return "caution", (
                    "kv_copy %r — overwrites %r, a %s of %s that "
                    "expires in %s"
                    % (source, destination, dest_kind, dest_size,
                       _format_ttl(dest_ttl))
                )
    dest_text = "creating %r" % destination
    if ttl == -1:
        return "caution", (
            "kv_copy %r — copies a %s of %s that never expires, %s"
            % (source, kind, size, dest_text)
        )
    return "safe", (
        "kv_copy %r — copies a %s of %s that expires in %s, %s"
        % (source, kind, size, _format_ttl(ttl), dest_text)
    )


def _audit_restore(client, op):
    """Audit one kv_restore op: the destination is probed live,
    because RESTORE recreates a payload's value at that key —
    whatever type the payload holds — and, with REPLACE,
    destroys whatever the destination held. An existing
    destination without REPLACE is BUSYKEY, checked before the
    payload is even looked at, so it is a safe no-op however bad
    the payload is. Overwriting is judged like deleting the
    destination: risky when it never expires, is large, or is a
    container, caution when it is a small expiring string. A
    fresh key with no expiry is caution, one expiring is safe,
    and an ABSTTL time already past restores a key that is
    already gone, so nothing lands. The payload itself cannot
    be judged without restoring it, so a bad one is not flagged
    here — cinder refuses it whole and changes nothing.
    Returns (verdict, line)."""
    key, _payload, ttl_ms, replace, absttl, _idle = \
        _restore_args(op)
    if client.command("EXISTS", key) != 0:
        if not replace:
            return "safe", (
                "kv_restore %r — no-op, the key already exists "
                "and replace was not given (BUSYKEY)" % key
            )
        dest_ttl = client.command("TTL", key)
        if dest_ttl != -2:
            try:
                kind, size_value, size, _sample = \
                    _inspect_key(client, key)
            except ValueError:
                pass
            else:
                large = (
                    (kind == "string"
                     and size_value >= HEALTH_BIG_STRING_BYTES)
                    or (kind != "string"
                        and size_value
                        >= HEALTH_BIG_CONTAINER_ELEMENTS)
                )
                if dest_ttl == -1 or large or kind != "string":
                    flags = []
                    if dest_ttl == -1:
                        flags.append("never expires")
                    if large:
                        flags.append("is large (%s)" % size)
                    if kind != "string":
                        flags.append(
                            "is a %s of %s" % (kind, size))
                    return "risky", (
                        "kv_restore %r — would overwrite the "
                        "key, which %s"
                        % (key, "; ".join(flags))
                    )
                return "caution", (
                    "kv_restore %r — overwrites a %s of %s that "
                    "expires in %s"
                    % (key, kind, size, _format_ttl(dest_ttl))
                )
    if absttl and ttl_ms and ttl_ms <= int(time.time() * 1000):
        return "safe", (
            "kv_restore %r — restores a key whose absolute "
            "expiry is already past, so nothing lands" % key
        )
    if not ttl_ms:
        return "caution", (
            "kv_restore %r — creates a new key with no expiry"
            % key
        )
    if absttl:
        return "safe", (
            "kv_restore %r — creates a new key expiring at an "
            "absolute time" % key
        )
    return "safe", (
        "kv_restore %r — creates a new key expiring in %dms"
        % (key, ttl_ms)
    )


def _audit_migrate(client, op):
    """Audit one kv_migrate op: the source keys are probed live,
    because without COPY each one is deleted here once the
    destination confirms it — the data leaves this instance.
    The destination itself is never probed: an audit must not
    connect to an arbitrary host, so what the destination
    already holds is unknown, which is exactly why REPLACE is
    risky sight unseen and why a plain move can still fail
    BUSYKEY there. Keys move one at a time in order, so a
    failure part-way leaves the earlier keys already moved.
    No existing key is a safe NOKEY no-op — cinder answers
    without contacting the destination at all. Moving a key
    that never expires, is large, or is a container is risky,
    judged like deleting it; moving only small expiring
    strings is caution. COPY keeps the source, so it is
    caution without REPLACE and risky with it. An AUTH
    password will be sent to the destination; it is never
    printed. Returns (verdict, line)."""
    (host, port, keys, _use_keys_form, destination_db,
     _timeout_ms, copy, replace, auth, auth_user,
     _auth_password) = _migrate_args(op)
    distinct = list(dict.fromkeys(keys))
    destination = "%s:%d" % (host, port)
    if destination_db:
        destination += " db %d" % destination_db
    auth_note = ("; an AUTH password will be sent to that "
                 "destination" if auth is not None
                 or auth_user is not None else "")
    flags = []
    existed = 0
    for key in distinct:
        if client.command("EXISTS", key) == 0:
            continue
        ttl = client.command("TTL", key)
        if ttl == -2:
            continue
        try:
            kind, size_value, size, _sample = \
                _inspect_key(client, key)
        except ValueError:
            continue
        existed += 1
        if copy:
            continue
        large = (
            (kind == "string"
             and size_value >= HEALTH_BIG_STRING_BYTES)
            or (kind != "string"
                and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
        )
        if ttl == -1:
            flags.append(
                "%r moves a key that never expires out of "
                "this instance" % key)
        if large:
            flags.append("%r moves a large key (%s) out of "
                         "this instance" % (key, size))
        if kind != "string":
            flags.append("%r moves a %s of %s out of this "
                         "instance" % (key, kind, size))
    shown = _format_key_list(distinct)
    if existed == 0:
        return "safe", (
            "kv_migrate %s to %s — no-op, none of the keys "
            "exist (NOKEY, the destination is never contacted)"
            % (shown, destination))
    if replace:
        return "risky", (
            "kv_migrate %s to %s — REPLACE overwrites whatever "
            "the destination holds under %s, sight unseen, and "
            "%s%s"
            % (shown, destination,
               "those names" if existed > 1 else "that name",
               "the source keys stay here (COPY)" if copy
               else "the source keys are deleted here once "
                    "moved",
               auth_note))
    if flags:
        return "risky", "kv_migrate %s to %s — %s%s" % (
            shown, destination, "; ".join(flags), auth_note)
    if copy:
        return "caution", (
            "kv_migrate %s to %s — copies %d existing key(s) "
            "to the destination and keeps them here; a key the "
            "destination already holds fails BUSYKEY, and keys "
            "before it have already landed%s"
            % (shown, destination, existed, auth_note))
    return "caution", (
        "kv_migrate %s to %s — moves %d existing key(s) out "
        "of this instance and deletes them here once moved; a "
        "key the destination already holds fails BUSYKEY and "
        "stays, and keys before it have already moved%s"
        % (shown, destination, existed, auth_note))


def _audit_unlink(client, op):
    """Audit one multi-key kv_unlink op: every key in `keys` is
    probed live, because one UNLINK can delete several keys at
    once and each has its own type, size, and TTL. Cinder deletes
    synchronously, exactly like DEL, so the verdicts are DEL's:
    a key named twice is deleted once, so the audit probes each
    distinct key. Returns (verdict, line)."""
    keys = _del_exists_keys_args(op, "kv_unlink")
    distinct = sorted(set(keys))
    flags = []
    existed = 0
    for key in distinct:
        if client.command("EXISTS", key) == 0:
            continue
        existed += 1
        ttl = client.command("TTL", key)
        if ttl == -2:
            # The key expired while auditing; the unlink is a no-op.
            existed -= 1
            continue
        try:
            kind, size_value, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The key expired between the TTL read and the probe.
            existed -= 1
            continue
        large = (
            (kind == "string" and size_value >= HEALTH_BIG_STRING_BYTES)
            or (kind != "string" and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
        )
        if ttl == -1:
            flags.append("%r unlinks a key that never expires" % key)
        if large:
            flags.append("%r unlinks a large key (%s)" % (key, size))
        if kind != "string":
            flags.append("%r unlinks a %s of %s" % (key, kind, size))
    if flags:
        return "risky", "kv_unlink %s — %s" % (
            _format_key_list(distinct), "; ".join(flags))
    if existed == 0:
        return "safe", (
            "kv_unlink %s — no-op, none of the keys exist"
            % _format_key_list(distinct))
    if existed < len(distinct):
        return "caution", (
            "kv_unlink %s — unlinks %d existing key(s); %d of the "
            "keys do not exist"
            % (_format_key_list(distinct), existed,
               len(distinct) - existed)
        )
    return "caution", (
        "kv_unlink %s — unlinks %d existing key(s)"
        % (_format_key_list(distinct), existed)
    )


def _audit_bitop(client, op):
    """Audit one kv_bitop op: the destination and every source are
    probed live, because the op reads the sources, overwrites the
    destination wholesale and clears its TTL — or deletes the
    destination when every source is missing. Cinder fails with
    WRONGTYPE on a container anywhere, destination or source, and
    a missing source counts as empty. Returns (verdict, line)."""
    operation, destination, sources = _bitop_audit_args(op)
    # Sources first: a container source fails before the
    # destination is touched.
    live = 0
    for source in sources:
        if client.command("EXISTS", source) == 0:
            continue
        try:
            kind, _sv, size, _sample = _inspect_key(client, source)
        except ValueError:
            # The source expired while auditing; it counts as
            # missing now.
            continue
        if kind != "string":
            return "risky", (
                "kv_bitop %r — would fail with WRONGTYPE: source "
                "%r is a %s of %s"
                % (destination, source, kind, size)
            )
        live += 1
    if live == 0:
        # Every source is missing: the result is empty and the
        # destination is deleted, as in Redis.
        if client.command("EXISTS", destination) == 0:
            return "safe", (
                "kv_bitop %r — no-op, every source is missing and "
                "there is no destination to delete" % destination
            )
        ttl = client.command("TTL", destination)
        if ttl == -2:
            return "safe", (
                "kv_bitop %r — no-op, the destination expired while "
                "auditing" % destination
            )
        try:
            kind, size_value, size, _sample = _inspect_key(
                client, destination)
        except ValueError:
            return "safe", (
                "kv_bitop %r — no-op, the destination expired while "
                "auditing" % destination
            )
        if kind != "string":
            return "risky", (
                "kv_bitop %r — would fail with WRONGTYPE: the "
                "destination is a %s of %s"
                % (destination, kind, size)
            )
        large = size_value >= HEALTH_BIG_STRING_BYTES
        flags = []
        if ttl == -1:
            flags.append("deletes a key that never expires")
        if large:
            flags.append("deletes a large key (%s)" % size)
        if flags:
            return "risky", "kv_bitop %r — %s" % (
                destination, "; ".join(flags))
        return "caution", (
            "kv_bitop %r — deletes a string of %s that %s, since "
            "every source is missing"
            % (destination, size,
               "expires in %s" % _format_ttl(ttl))
        )
    # At least one source lives: the destination is overwritten
    # wholesale and its TTL is cleared.
    if client.command("EXISTS", destination) == 0:
        return "caution", (
            "kv_bitop %r — creates a new key with no expiry from "
            "the %s of %d source(s)"
            % (destination, operation, live)
        )
    ttl = client.command("TTL", destination)
    if ttl == -2:
        return "caution", (
            "kv_bitop %r — creates a new key with no expiry from "
            "the %s of %d source(s)"
            % (destination, operation, live)
        )
    try:
        kind, size_value, size, _sample = _inspect_key(
            client, destination)
    except ValueError:
        return "caution", (
            "kv_bitop %r — creates a new key with no expiry from "
            "the %s of %d source(s)"
            % (destination, operation, live)
        )
    if kind != "string":
        return "risky", (
            "kv_bitop %r — would fail with WRONGTYPE: the "
            "destination is a %s of %s"
            % (destination, kind, size)
        )
    large = size_value >= HEALTH_BIG_STRING_BYTES
    flags = []
    if ttl == -1:
        flags.append("overwrites a key that never expires")
    if large:
        flags.append("overwrites a large key (%s)" % size)
    if flags:
        return "risky", "kv_bitop %r — %s; its TTL is cleared too" % (
            destination, "; ".join(flags))
    return "caution", (
        "kv_bitop %r — overwrites a string of %s that %s with the "
        "%s of %d source(s), clearing its TTL"
        % (destination, size,
           "expires in %s" % _format_ttl(ttl), operation, live)
    )


def _hll_estimate(client, key):
    """The PFCOUNT estimate for a key, or None when the key is not
    a HyperLogLog. PFCOUNT is the probe: it answers for a
    HyperLogLog and fails with WRONGTYPE for a plain string or a
    container. GET alone cannot tell them apart — a HyperLogLog
    reads back as a string value with an HLL1 header — so the
    audit asks PFCOUNT instead of trusting the GET type."""
    try:
        return client.command("PFCOUNT", key)
    except RespError:
        return None


def _audit_pfmerge(client, op):
    """Audit one kv_pfmerge op: the destination and every source
    are probed live, because the merge reads the sources,
    overwrites the destination wholesale and clears its TTL — or
    creates it when it does not exist. Cinder checks the
    destination first, then the sources in order, and a failed
    merge leaves the destination and its TTL untouched, so the
    audit follows that order. A missing source counts as empty;
    the destination may itself be a source, in which case its
    own registers are unioned in instead of discarded. Returns
    (verdict, line)."""
    destination, sources = _pfmerge_audit_args(op)
    dest_exists = client.command("EXISTS", destination) != 0
    dest_estimate = None
    dest_ttl = None
    if dest_exists:
        dest_ttl = client.command("TTL", destination)
        if dest_ttl == -2:
            # The destination expired while auditing; the merge
            # creates it.
            dest_exists = False
        else:
            try:
                kind, _sv, size, _sample = _inspect_key(
                    client, destination)
            except ValueError:
                # The destination expired between the TTL read and
                # the probe; the merge creates it.
                dest_exists = False
            else:
                if kind != "string":
                    return "risky", (
                        "kv_pfmerge %r — would fail with WRONGTYPE: "
                        "the destination is a %s of %s"
                        % (destination, kind, size)
                    )
                dest_estimate = _hll_estimate(client, destination)
                if dest_estimate is None:
                    return "risky", (
                        "kv_pfmerge %r — would fail with WRONGTYPE: "
                        "the destination is a plain string, not a "
                        "HyperLogLog" % destination
                    )
    # Sources next, in order: a bad source fails the merge before
    # the destination is touched, and sources are never modified.
    live = 0
    for source in sources:
        if source == destination and dest_exists:
            # Already probed as the destination: it is a
            # HyperLogLog, and it counts as a live source.
            live += 1
            continue
        if client.command("EXISTS", source) == 0:
            continue
        try:
            kind, _sv, size, _sample = _inspect_key(client, source)
        except ValueError:
            # The source expired while auditing; it counts as
            # missing now.
            continue
        if kind != "string":
            return "risky", (
                "kv_pfmerge %r — would fail with WRONGTYPE: source "
                "%r is a %s of %s"
                % (destination, source, kind, size)
            )
        if _hll_estimate(client, source) is None:
            return "risky", (
                "kv_pfmerge %r — would fail with WRONGTYPE: source "
                "%r is a plain string, not a HyperLogLog"
                % (destination, source)
            )
        live += 1
    if not dest_exists:
        return "caution", (
            "kv_pfmerge %r — creates a new HyperLogLog with no "
            "expiry from the union of %d source(s)"
            % (destination, live)
        )
    if destination in sources:
        # The destination's own registers are unioned in, so the
        # merge can only keep or grow its estimate — but it
        # clears the destination's TTL.
        if dest_ttl == -1:
            return "safe", (
                "kv_pfmerge %r — merges %d source(s) including "
                "itself; its estimate of %d stays or grows"
                % (destination, live, dest_estimate)
            )
        return "caution", (
            "kv_pfmerge %r — merges %d source(s) including itself; "
            "its estimate of %d stays or grows, but its expiry "
            "(currently %s) is cleared"
            % (destination, live, dest_estimate,
               _format_ttl(dest_ttl))
        )
    if dest_estimate > 0:
        # The merge overwrites the destination wholesale: its own
        # registers are discarded, not unioned in.
        if dest_ttl == -1:
            return "risky", (
                "kv_pfmerge %r — would discard the destination's "
                "registers, currently counting %d distinct "
                "element(s), from a HyperLogLog that never expires"
                % (destination, dest_estimate)
            )
        return "caution", (
            "kv_pfmerge %r — discards the destination's registers, "
            "currently counting %d distinct element(s), replacing "
            "them with the union of %d source(s); its expiry is "
            "cleared too"
            % (destination, dest_estimate, live)
        )
    if dest_ttl == -1:
        return "safe", (
            "kv_pfmerge %r — merges the union of %d source(s) into "
            "an empty HyperLogLog" % (destination, live)
        )
    return "caution", (
        "kv_pfmerge %r — merges the union of %d source(s) into an "
        "empty HyperLogLog, clearing its expiry (currently %s)"
        % (destination, live, _format_ttl(dest_ttl))
    )


def _zstore_audit_args(op, name):
    """The (destination, keys, weights, aggregate) for a
    kv_zunionstore / kv_zinterstore / kv_zdiffstore op in a write
    plan, validated like the tool's own arguments: the
    destination a string and the keys a non-empty list of
    strings, at most 1000; weights, when given, a list of numbers,
    one per key, with no NaN; aggregate, when given, "sum", "min"
    or "max" in any case, returned lowercased. kv_zdiffstore takes
    neither option, so passing either raises ValueError here
    instead of being silently ignored. Anything else raises
    ValueError, so the caller reports the op as not audited
    instead of guessing."""
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string: %r"
            % (name, destination)
        )
    keys = op.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError(
            "%s keys must be a non-empty list: %r" % (name, keys)
        )
    if len(keys) > 1000:
        raise ValueError(
            "%s reads at most 1000 keys; narrow the list" % name
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError(
                "%s keys must be strings: %r" % (name, keys)
            )
    weights = op.get("weights")
    if weights is not None:
        if not isinstance(weights, list):
            raise ValueError(
                "%s weights must be a list: %r" % (name, weights)
            )
        if len(weights) != len(keys):
            raise ValueError(
                "%s weights must have one weight per key" % name
            )
        for weight in weights:
            if isinstance(weight, bool) or not isinstance(
                    weight, (int, float)):
                raise ValueError(
                    "%s weights must be numbers: %r"
                    % (name, weights)
                )
            if isinstance(weight, float) and weight != weight:
                raise ValueError(
                    "%s weights must not be NaN" % name
                )
    aggregate = op.get("aggregate")
    if aggregate is not None:
        if not isinstance(aggregate, str):
            raise ValueError(
                "%s aggregate must be a string: %r"
                % (name, aggregate)
            )
        if aggregate.lower() not in ("sum", "min", "max"):
            raise ValueError(
                "%s aggregate must be sum, min or max" % name
            )
        aggregate = aggregate.lower()
    if name == "kv_zdiffstore" and (weights is not None
                                    or aggregate is not None):
        raise ValueError(
            "%s takes no weights or aggregate: cinder's ZDIFFSTORE "
            "has no options" % name
        )
    return destination, keys, weights, aggregate


def _zstore_members(client, key):
    """The {member: score} of one sorted set, read live with
    ZRANGE WITHSCORES, for comparing a store's destination
    against the result it would hold."""
    flat = client.command("ZRANGE", key, 0, -1, "WITHSCORES") or []
    return {member: float(score)
            for member, score in zip(flat[0::2], flat[1::2])}


def _zstore_expected(client, name, keys, weights, aggregate):
    """The {member: score} a store would write, probed live with
    the matching read command (ZUNION / ZINTER / ZDIFF
    WITHSCORES, with the store's weights and aggregate where the
    read command takes them). ZUNION takes no WEIGHTS or
    AGGREGATE, so a weighted union is combined here in Python
    from each input's ZRANGE WITHSCORES instead, in the same
    order cinder combines them — keys in order, members in score
    order within a key — so the sums match exactly. Raises
    RespError when the probe fails, so the caller reports the op
    as would-fail rather than guessing."""
    if name == "kv_zunionstore" and (weights is not None
                                     or aggregate is not None):
        totals = {}
        for index, key in enumerate(keys):
            weight = weights[index] if weights is not None else 1.0
            for member, score in _zstore_members(client, key).items():
                value = weight * score
                if member in totals:
                    if aggregate == "min":
                        totals[member] = min(totals[member], value)
                    elif aggregate == "max":
                        totals[member] = max(totals[member], value)
                    else:
                        totals[member] += value
                else:
                    totals[member] = value
        return totals
    command = {"kv_zunionstore": "ZUNION",
               "kv_zinterstore": "ZINTER",
               "kv_zdiffstore": "ZDIFF"}[name]
    argv = [command, len(keys)] + list(keys)
    if weights is not None:
        argv.append("WEIGHTS")
        argv += [repr(weight) for weight in weights]
    if aggregate is not None:
        argv += ["AGGREGATE", aggregate.upper()]
    argv.append("WITHSCORES")
    flat = client.command(*argv) or []
    return {member: float(score)
            for member, score in zip(flat[0::2], flat[1::2])}


def _audit_zstore_empty(client, name, destination):
    """The verdicts when a store would store nothing — the result
    is empty, so the destination is deleted when it exists and
    nothing is written otherwise."""
    if client.command("EXISTS", destination) == 0:
        return "safe", (
            "%s %r — no-op: the result is empty and the "
            "destination is missing too" % (name, destination)
        )
    dest_ttl = client.command("TTL", destination)
    if dest_ttl == -2:
        return "safe", (
            "%s %r — no-op: the result is empty and the "
            "destination expired while auditing"
            % (name, destination)
        )
    try:
        kind, _sv, size, _sample = _inspect_key(
            client, destination)
    except ValueError:
        return "safe", (
            "%s %r — no-op: the result is empty and the "
            "destination expired while auditing"
            % (name, destination)
        )
    if dest_ttl == -1:
        return "risky", (
            "%s %r — stores nothing and deletes the destination, "
            "a %s of %s that never expires"
            % (name, destination, kind, size)
        )
    return "caution", (
        "%s %r — stores nothing and deletes the destination, a "
        "%s of %s that %s"
        % (name, destination, kind, size,
           "expires in %s" % _format_ttl(dest_ttl))
    )


def _audit_zstore(client, op):
    """Audit one kv_zunionstore / kv_zinterstore / kv_zdiffstore
    op: the inputs and the destination are probed live, because
    the store reads the inputs, overwrites the destination
    wholesale and clears its TTL — or creates it when it does
    not exist, or deletes it when the result is empty. Cinder
    checks every input key's type before any set is read, and a
    failed store leaves the destination and its TTL untouched, so
    the audit follows that order; a missing input counts as an
    empty set. The expected result is probed with the matching
    read command, so a store that would write exactly what the
    destination already holds is a safe no-op — cinder writes
    nothing then and keeps the TTL — and a store that only adds
    members to it loses nothing but the TTL. The destination may
    itself be an input key, in which case the result was computed
    from the pre-store sets and the members it leaves out are
    dropped. Returns (verdict, line)."""
    name = op.get("op")
    destination, keys, weights, aggregate = _zstore_audit_args(
        op, name)
    for key in keys:
        if client.command("EXISTS", key) == 0:
            continue
        try:
            kind, _sv, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The input expired while auditing; it counts as
            # missing now.
            continue
        if kind != "zset":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: input %r is "
                "a %s of %s"
                % (name, destination, key, kind, size)
            )
    try:
        expected = _zstore_expected(
            client, name, keys, weights, aggregate)
    except RespError as exc:
        return "risky", (
            "%s %r — would fail: %s" % (name, destination, exc))
    if not expected:
        return _audit_zstore_empty(client, name, destination)
    if client.command("EXISTS", destination) == 0:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %d member(s)"
            % (name, destination, len(expected))
        )
    dest_ttl = client.command("TTL", destination)
    if dest_ttl == -2:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %d member(s)"
            % (name, destination, len(expected))
        )
    try:
        dkind, _dsv, dsize, _ds = _inspect_key(client, destination)
    except ValueError:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %d member(s)"
            % (name, destination, len(expected))
        )
    if dkind == "zset":
        current = _zstore_members(client, destination)
        if current == expected:
            # Cinder writes nothing when the destination already
            # holds exactly the result, so its TTL is kept.
            return "safe", (
                "%s %r — no-op: the destination already holds the "
                "same %d member(s) with the same scores"
                % (name, destination, len(expected))
            )
        if set(current) <= set(expected) and all(
                current[member] == expected[member]
                for member in current):
            # Only additions: nothing is lost, only the TTL is
            # cleared by the rewrite.
            added = len(expected) - len(current)
            if dest_ttl == -1:
                return "safe", (
                    "%s %r — only adds %d member(s) to the "
                    "destination" % (name, destination, added)
                )
            return "caution", (
                "%s %r — only adds %d member(s) to the "
                "destination, but its expiry (currently %s) is "
                "cleared"
                % (name, destination, added,
                   _format_ttl(dest_ttl))
            )
        lost = [member for member in current
                if member not in expected]
        changed = [member for member in current
                   if member in expected
                   and current[member] != expected[member]]
        self_text = ""
        if destination in keys:
            self_text = (" (the destination is also an input key, "
                         "so the result was computed from the "
                         "pre-store sets)")
        if lost:
            if dest_ttl == -1:
                return "risky", (
                    "%s %r — would discard %d member(s) from the "
                    "destination, a sorted set of %s that never "
                    "expires, replacing it with %d member(s)%s"
                    % (name, destination, len(lost), dsize,
                       len(expected), self_text)
                )
            return "caution", (
                "%s %r — replaces the destination, a sorted set "
                "of %s that %s, with %d member(s), dropping %d "
                "member(s)%s; its expiry is cleared too"
                % (name, destination, dsize,
                   "expires in %s" % _format_ttl(dest_ttl),
                   len(expected), len(lost), self_text)
            )
        # No member is lost: only scores change (and members are
        # added), so the damage is bounded either way.
        if dest_ttl == -1:
            return "caution", (
                "%s %r — changes the scores of %d member(s) in "
                "the destination, a sorted set of %s that never "
                "expires, storing %d member(s)%s"
                % (name, destination, len(changed), dsize,
                   len(expected), self_text)
            )
        return "caution", (
            "%s %r — changes the scores of %d member(s) in the "
            "destination, a sorted set of %s that %s, storing %d "
            "member(s)%s; its expiry is cleared too"
            % (name, destination, len(changed), dsize,
               "expires in %s" % _format_ttl(dest_ttl),
               len(expected), self_text)
        )
    if dest_ttl == -1:
        return "risky", (
            "%s %r — would discard the destination, a %s of %s "
            "that never expires, replacing it with a sorted set "
            "of %d member(s)"
            % (name, destination, dkind, dsize, len(expected))
        )
    return "caution", (
        "%s %r — replaces the destination, a %s of %s that %s, "
        "with a sorted set of %d member(s); its expiry is "
        "cleared too"
        % (name, destination, dkind, dsize,
           "expires in %s" % _format_ttl(dest_ttl),
           len(expected))
    )


def _setstore_audit_args(op):
    """The (destination, keys) for a kv_sdiffstore /
    kv_sinterstore / kv_sunionstore op in a write plan,
    validated like the tool's own arguments: the destination a string and the keys a
    non-empty list of strings, at most 1000. Anything else
    raises ValueError, so the caller reports the op as not
    audited instead of guessing."""
    name = op.get("op")
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string: %r"
            % (name, destination,)
        )
    keys = op.get("keys")
    if not isinstance(keys, list) or not keys:
        raise ValueError(
            "%s keys must be a non-empty list: %r" % (name, keys,)
        )
    if len(keys) > 1000:
        raise ValueError(
            "%s reads at most 1000 keys; narrow the list" % name
        )
    for key in keys:
        if not isinstance(key, str):
            raise ValueError(
                "%s keys must be strings: %r" % (name, keys,)
            )
    return destination, list(keys)


def _audit_setstore(client, op):
    """Audit one kv_sdiffstore / kv_sinterstore /
    kv_sunionstore op: the inputs
    and the destination are probed live, because the store reads
    the inputs, overwrites the destination wholesale and clears
    its TTL — or creates it when it does not exist, or deletes
    it when the result is empty. Cinder checks every input key's
    type before any set is read, and a failed store leaves the
    destination and its TTL untouched, so the audit follows that
    order; a missing input counts as an empty set. The expected
    result is probed with the matching read (SDIFF / SINTER /
    SUNION), so
    a store that would write exactly what the destination
    already holds is a safe no-op — cinder writes nothing then
    and keeps the TTL — and a store that only adds members to it
    loses nothing but the TTL. The destination may itself be an
    input key, in which case the result was computed from the
    pre-store sets and the members it leaves out are dropped.
    Returns (verdict, line)."""
    name = op.get("op")
    destination, keys = _setstore_audit_args(op)
    for key in keys:
        if client.command("EXISTS", key) == 0:
            continue
        try:
            kind, _sv, size, _sample = _inspect_key(client, key)
        except ValueError:
            # The input expired while auditing; it counts as
            # missing now.
            continue
        if kind != "set":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: input %r is "
                "a %s of %s"
                % (name, destination, key, kind, size)
            )
    try:
        read_command = {"kv_sdiffstore": "SDIFF",
                        "kv_sinterstore": "SINTER",
                        "kv_sunionstore": "SUNION"}[name]
        expected = set(client.command(read_command, *keys) or [])
    except RespError as exc:
        return "risky", (
            "%s %r — would fail: %s" % (name, destination, exc))
    if not expected:
        return _audit_zstore_empty(client, name, destination)
    if client.command("EXISTS", destination) == 0:
        return "caution", (
            "%s %r — creates a new set with no expiry holding "
            "%d member(s)"
            % (name, destination, len(expected))
        )
    dest_ttl = client.command("TTL", destination)
    if dest_ttl == -2:
        return "caution", (
            "%s %r — creates a new set with no expiry holding "
            "%d member(s)"
            % (name, destination, len(expected))
        )
    try:
        dkind, _dsv, dsize, _ds = _inspect_key(client, destination)
    except ValueError:
        return "caution", (
            "%s %r — creates a new set with no expiry holding "
            "%d member(s)"
            % (name, destination, len(expected))
        )
    if dkind == "set":
        current = set(client.command("SMEMBERS", destination) or [])
        if current == expected:
            # Cinder writes nothing when the destination already
            # holds exactly the result, so its TTL is kept.
            return "safe", (
                "%s %r — no-op: the destination already holds the "
                "same %d member(s)"
                % (name, destination, len(expected))
            )
        if current <= expected:
            # Only additions: nothing is lost, only the TTL is
            # cleared by the rewrite.
            added = len(expected) - len(current)
            if dest_ttl == -1:
                return "safe", (
                    "%s %r — only adds %d member(s) to the "
                    "destination" % (name, destination, added)
                )
            return "caution", (
                "%s %r — only adds %d member(s) to the "
                "destination, but its expiry (currently %s) is "
                "cleared"
                % (name, destination, added,
                   _format_ttl(dest_ttl))
            )
        lost = [member for member in current
                if member not in expected]
        self_text = ""
        if destination in keys:
            self_text = (" (the destination is also an input key, "
                         "so the result was computed from the "
                         "pre-store sets)")
        if dest_ttl == -1:
            return "risky", (
                "%s %r — would discard %d member(s) from the "
                "destination, a set of %s that never expires, "
                "replacing it with %d member(s)%s"
                % (name, destination, len(lost), dsize,
                   len(expected), self_text)
            )
        return "caution", (
            "%s %r — replaces the destination, a set of %s that "
            "%s, with %d member(s), dropping %d member(s)%s; its "
            "expiry is cleared too"
            % (name, destination, dsize,
               "expires in %s" % _format_ttl(dest_ttl),
               len(expected), len(lost), self_text)
        )
    if dest_ttl == -1:
        return "risky", (
            "%s %r — would discard the destination, a %s of %s "
            "that never expires, replacing it with a set of "
            "%d member(s)"
            % (name, destination, dkind, dsize, len(expected))
        )
    return "caution", (
        "%s %r — replaces the destination, a %s of %s that %s, "
        "with a set of %d member(s); its expiry is cleared too"
        % (name, destination, dkind, dsize,
           "expires in %s" % _format_ttl(dest_ttl),
           len(expected))
    )


def _sort_slice_text(hits, exact, noun="element"):
    """The slice size of a storing kv_sort for an audit line: the
    exact count, or "at least 1001 elements" when the probe hit
    its bound. With get patterns the stored list holds values,
    one per pattern per element, so the noun says so."""
    if exact:
        return "%d %s(s)" % (hits, noun)
    return "at least %d %ss" % (MAX_SORT_ELEMENTS + 1, noun)


def _audit_sort(client, op):
    """Audit one kv_sort op: a plain sort writes nothing, so it
    is safe. A storing sort is probed live — the same SORT
    without STORE, bounded one past the tool's return cap, gives
    the values it would write (cinder checks every element — or
    every BY weight — parses as a number before LIMIT applies,
    so the bounded probe fails exactly when the store would; a
    null GET value is stored as an empty string, so the probe's
    nulls are read that way) — and the destination is judged:
    the slice overwrites it whatever it held and clears its TTL,
    an empty slice deletes it instead, and the destination may
    be the source key itself or a BY / GET key, since cinder
    copies every value out first. A store that reproduces the
    destination list exactly, with no TTL to clear, is a safe
    no-op — cinder writes nothing then — and one that only
    reorders the same values loses nothing but the TTL. Returns
    (verdict, line)."""
    key, desc, alpha, offset, count, by, get, store = \
        _sort_args(op)
    if store is None:
        return "safe", (
            "kv_sort %r — read-only: no store, nothing is written"
            % key
        )
    # The probe bounds elements so the values it answers stay
    # one step past the return cap: with get patterns each
    # element answers len(get) values, so one element more
    # than fits under the cap proves the slice is wider.
    per_element = max(1, len(get))
    bound = MAX_SORT_ELEMENTS // per_element + 1
    if count is not None and 0 <= count < bound:
        bound = count
    probe = ["SORT", key]
    if by is not None:
        probe += ["BY", by]
    probe += ["LIMIT", 0 if offset is None else offset, bound]
    for pattern in get:
        probe += ["GET", pattern]
    probe.append("DESC" if desc else "ASC")
    if alpha:
        probe.append("ALPHA")
    try:
        expected = ["" if value is None else value
                    for value in (client.command(*probe) or [])]
    except RespError as exc:
        return "risky", (
            "kv_sort %r — would fail: %s" % (key, exc))
    exact = len(expected) <= MAX_SORT_ELEMENTS
    noun = "value" if get else "element"
    if not expected:
        return _audit_zstore_empty(client, "kv_sort", store)
    self_text = ""
    if store == key:
        self_text = (" (the destination is the source key itself, "
                     "so the slice was computed from the pre-store "
                     "elements)")
    if client.command("EXISTS", store) == 0:
        return "caution", (
            "kv_sort %r — creates a new list with no expiry "
            "holding %s" % (store, _sort_slice_text(len(expected),
                                                    exact, noun))
        )
    dest_ttl = client.command("TTL", store)
    if dest_ttl == -2:
        return "caution", (
            "kv_sort %r — creates a new list with no expiry "
            "holding %s" % (store, _sort_slice_text(len(expected),
                                                    exact, noun))
        )
    try:
        dkind, dsize_value, dsize, _ds = _inspect_key(client, store)
    except ValueError:
        return "caution", (
            "kv_sort %r — creates a new list with no expiry "
            "holding %s" % (store, _sort_slice_text(len(expected),
                                                    exact, noun))
        )
    if exact and dkind == "list" and dsize_value == len(expected):
        current = list(client.command("LRANGE", store, 0, -1)
                       or [])
        if current == expected:
            if dest_ttl == -1:
                return "safe", (
                    "kv_sort %r — no-op: the destination already "
                    "holds the same %d %s(s) in order%s"
                    % (store, len(expected), noun, self_text)
                )
            return "caution", (
                "kv_sort %r — stores the same %d %s(s) the "
                "destination already holds, but its expiry "
                "(currently %s) is cleared%s"
                % (store, len(expected), noun,
                   _format_ttl(dest_ttl), self_text)
            )
        if sorted(current) == sorted(expected):
            # The same values in a new order: nothing is lost,
            # only the TTL is cleared by the rewrite.
            if dest_ttl == -1:
                return "caution", (
                    "kv_sort %r — only reorders the %d %s(s) "
                    "the destination already holds%s"
                    % (store, len(expected), noun, self_text)
                )
            return "caution", (
                "kv_sort %r — only reorders the %d %s(s) "
                "the destination already holds, but its expiry "
                "(currently %s) is cleared%s"
                % (store, len(expected), noun,
                   _format_ttl(dest_ttl), self_text)
            )
    if dest_ttl == -1:
        return "risky", (
            "kv_sort %r — would discard the destination %r, a %s "
            "of %s that never expires, replacing it with a list "
            "of %s%s"
            % (key, store, dkind, dsize,
               _sort_slice_text(len(expected), exact, noun), self_text)
        )
    return "caution", (
        "kv_sort %r — replaces the destination %r, a %s of %s "
        "that %s, with a list of %s; its expiry is cleared too%s"
        % (key, store, dkind, dsize,
           "expires in %s" % _format_ttl(dest_ttl),
           _sort_slice_text(len(expected), exact, noun), self_text)
    )


def _geo_audit_coordinate(value, axis, tool):
    """One GEORADIUS centre coordinate in a write plan: a finite
    number in the GEOADD range, not a boolean."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            "%s %s must be a number: %r" % (tool, axis, value))
    if not math.isfinite(value):
        raise ValueError(
            "%s %s must be finite: %r" % (tool, axis, value))
    low, high = (-180.0, 180.0) if axis == "longitude" \
        else (-85.05112878, 85.05112878)
    if value < low or value > high:
        raise ValueError(
            "%s %s must be between %s and %s: %r"
            % (tool, axis, low, high, value))
    return value


def _geo_audit_number(value, name, tool):
    """One GEORADIUS radius in a write plan: a finite number, 0 or
    more, and not a boolean."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(
            "%s %s must be a number: %r" % (tool, name, value))
    if not math.isfinite(value):
        raise ValueError(
            "%s %s must be finite: %r" % (tool, name, value))
    if value < 0:
        raise ValueError(
            "%s %s must be 0 or more: %r" % (tool, name, value))
    return value


def _geo_search_audit_options(op, tool):
    """The sort / count / any / with* options of a geo search op
    in a write plan, validated like the tool's own. Returns
    (sort_desc, count, count_any, withdist, withhash, withcoord)."""
    sort = op.get("sort", "asc")
    if not isinstance(sort, str) or sort.lower() not in ("asc", "desc"):
        raise ValueError(
            "%s sort must be \"asc\" or \"desc\": %r" % (tool, sort))
    count = op.get("count")
    if count is not None:
        if isinstance(count, bool) or not isinstance(count, int):
            raise ValueError(
                "%s count must be an integer: %r" % (tool, count))
        if count < 0:
            raise ValueError(
                "%s count must be 0 or more: %r" % (tool, count))
        if count > MAX_GEOSEARCH_MEMBERS:
            raise ValueError(
                "%s returns at most %d members; narrow the count"
                % (tool, MAX_GEOSEARCH_MEMBERS))
    any_ = op.get("any", False)
    if not isinstance(any_, bool):
        raise ValueError(
            "%s any must be true or false: %r" % (tool, any_))
    if any_ and count is None:
        raise ValueError("%s any needs a count" % tool)
    flags = []
    for flag in ("withdist", "withhash", "withcoord"):
        value = op.get(flag, False)
        if not isinstance(value, bool):
            raise ValueError(
                "%s %s must be true or false: %r" % (tool, flag, value))
        flags.append(value)
    return (sort.lower() == "desc", count, any_,
            flags[0], flags[1], flags[2])


def _georadius_audit_args(op):
    """The arguments of a kv_georadius / kv_georadiusbymember op
    in a write plan, validated like the tool's own: a key, a
    centre (longitude/latitude or a member name), a radius in a
    unit, the shared search options, and at most one of store /
    storedist. Returns (name, key, centre, radius, unit, options,
    store) where centre is ("lonlat", lon, lat) or ("member",
    name) and store is ("store", key), ("storedist", key) or
    None. A bad argument raises ValueError, so the op is skipped
    instead of being reported as a safe no-op."""
    name = op.get("op")
    tool = name
    key = op.get("key")
    if not isinstance(key, str):
        raise ValueError("%s key must be a string: %r" % (tool, key))
    if name == "kv_georadiusbymember":
        member = op.get("member")
        if not isinstance(member, str):
            raise ValueError(
                "%s member must be a string: %r" % (tool, member))
        centre = ("member", member)
    else:
        lon = op.get("longitude")
        lat = op.get("latitude")
        if lon is None or lat is None:
            raise ValueError(
                "%s needs both longitude and latitude: %r"
                % (tool, op))
        centre = ("lonlat",
                  _geo_audit_coordinate(lon, "longitude", tool),
                  _geo_audit_coordinate(lat, "latitude", tool))
    radius = op.get("radius")
    if radius is None:
        raise ValueError("%s needs a radius: %r" % (tool, op))
    radius = _geo_audit_number(radius, "radius", tool)
    unit = op.get("unit", "m")
    if not isinstance(unit, str) \
            or unit.lower() not in ("m", "km", "ft", "mi"):
        raise ValueError(
            "%s unit must be one of m, km, ft, mi: %r" % (tool, unit))
    options = _geo_search_audit_options(op, tool)
    _sort_desc, _count, _any, withdist, withhash, withcoord = options
    store = op.get("store")
    storedist = op.get("storedist")
    if store is not None and storedist is not None:
        raise ValueError(
            "%s takes either store or storedist, not both" % tool)
    dest = store if store is not None else storedist
    if dest is None:
        return name, key, centre, radius, unit.lower(), options, None
    if not isinstance(dest, str):
        raise ValueError(
            "%s store must be a string: %r" % (tool, dest))
    if withdist or withhash or withcoord:
        raise ValueError(
            "%s store cannot be combined with withdist, withhash "
            "or withcoord" % tool)
    return (name, key, centre, radius, unit.lower(), options,
            ("store" if store is not None else "storedist", dest))


def _georadius_audit_probe_argv(name, key, centre, radius, unit,
                                options):
    """The same search as the audited op, read-only: no STORE /
    STOREDIST, and a COUNT one past the tool's cap so the reply
    stays bounded however large the geo set is. The op's own
    COUNT still applies when it is smaller — the probe stores the
    same hits the op would."""
    sort_desc, count, count_any, _wd, _wh, _wc = options
    if name == "kv_georadiusbymember":
        argv = ["GEORADIUSBYMEMBER", key, centre[1],
                repr(radius), unit]
    else:
        argv = ["GEORADIUS", key, repr(centre[1]), repr(centre[2]),
                repr(radius), unit]
    argv.append("DESC" if sort_desc else "ASC")
    bound = MAX_GEOSEARCH_MEMBERS + 1
    if count is not None:
        bound = min(count, bound)
    argv += ["COUNT", bound]
    if count_any:
        argv.append("ANY")
    return argv


def _geo_hits_text(hits, exact):
    """The hit count of a storing GEORADIUS for an audit line:
    the exact count, or "at least 1001 members" when the probe
    hit its bound."""
    if exact:
        return "%d member(s)" % hits
    return "at least %d members" % (MAX_GEOSEARCH_MEMBERS + 1)


def _audit_georadius_empty(client, name, key, dest, why):
    """The verdicts when a storing GEORADIUS stores nothing — the
    source key does not exist, or no member is inside the shape:
    the destination is deleted when it exists, and nothing is
    written otherwise. `why` names the cause."""
    if client.command("EXISTS", dest) == 0:
        return "safe", (
            "%s %r — no-op: %s and the destination %r is missing "
            "too" % (name, key, why, dest)
        )
    dest_ttl = client.command("TTL", dest)
    if dest_ttl == -2:
        return "safe", (
            "%s %r — no-op: %s and the destination %r expired "
            "while auditing" % (name, key, why, dest)
        )
    try:
        kind, _sv, size, _sample = _inspect_key(client, dest)
    except ValueError:
        return "safe", (
            "%s %r — no-op: %s and the destination %r expired "
            "while auditing" % (name, key, why, dest)
        )
    if dest_ttl == -1:
        return "risky", (
            "%s %r — stores nothing and deletes the destination "
            "%r, a %s of %s that never expires"
            % (name, key, dest, kind, size)
        )
    return "caution", (
        "%s %r — stores nothing and deletes the destination %r, "
        "a %s of %s that %s"
        % (name, key, dest, kind, size,
           "expires in %s" % _format_ttl(dest_ttl))
    )


def _audit_georadius_self(name, key, source_ttl, size_value, size,
                          hits, exact, store_kind):
    """The verdicts when a storing GEORADIUS stores its hits back
    into the source key itself: the search ran first, so the hits
    are the members that survive — every member outside the shape
    is dropped — and the key's TTL is cleared with the overwrite.
    STOREDIST also replaces every member's geohash score with its
    distance, so the key stops being a geo set at all."""
    if store_kind == "storedist":
        dropped = ""
        if exact and hits < size_value:
            dropped = ("; %d member(s) outside the shape are dropped "
                       "too" % (size_value - hits))
        return "risky", (
            "%s %r — stores %s back into the source key itself "
            "with their distances as scores, so it stops being a "
            "geo set%s"
            % (name, key, _geo_hits_text(hits, exact), dropped)
        )
    if exact and hits == size_value:
        # Every member is inside the shape: the set is rewritten
        # with the same members and the same scores.
        if source_ttl == -1:
            return "safe", (
                "%s %r — stores its %s back into itself; every "
                "member is inside the shape, so nothing is dropped"
                % (name, key, _geo_hits_text(hits, exact))
            )
        return "caution", (
            "%s %r — stores its %s back into itself; every member "
            "is inside the shape, so nothing is dropped, but its "
            "expiry (currently %s) is cleared"
            % (name, key, _geo_hits_text(hits, exact),
               _format_ttl(source_ttl))
        )
    if not exact:
        if source_ttl == -1:
            return "caution", (
                "%s %r — stores %s back into itself; any member "
                "outside the shape is dropped"
                % (name, key, _geo_hits_text(hits, exact))
            )
        return "caution", (
            "%s %r — stores %s back into itself; any member "
            "outside the shape is dropped, and its expiry "
            "(currently %s) is cleared"
            % (name, key, _geo_hits_text(hits, exact),
               _format_ttl(source_ttl))
        )
    if source_ttl == -1:
        return "risky", (
            "%s %r — drops %d member(s) outside the shape from a "
            "geo set of %s that never expires"
            % (name, key, size_value - hits, size)
        )
    return "caution", (
        "%s %r — drops %d member(s) outside the shape from a geo "
        "set of %s that %s; its expiry is cleared too"
        % (name, key, size_value - hits, size,
           "expires in %s" % _format_ttl(source_ttl))
    )


def _audit_storing_geo_search(client, name, key, centre, probe_argv,
                              store_kind, dest, unit):
    """Audit one geo search that stores its hits: the source key
    and the destination are probed live. The search is run
    read-only first (`probe_argv`, the same centre and shape
    without STORE) to count the hits, then the destination is
    judged: the hits overwrite it whatever it held and clear its
    TTL, an empty result deletes it instead, and the destination
    may be the source key itself. Cinder checks the source
    first — a key that is not a sorted set fails before the
    destination is touched — and a FROMMEMBER / GEORADIUSBYMEMBER
    centre member with no position fails too, so the audit
    follows that order. `store_kind` is "store" (geohash scores)
    or "storedist" (distances in `unit` as scores). Returns
    (verdict, line)."""
    if client.command("EXISTS", key) == 0:
        return _audit_georadius_empty(
            client, name, key, dest, "the source key does not exist")
    source_ttl = client.command("TTL", key)
    if source_ttl == -2:
        return _audit_georadius_empty(
            client, name, key, dest, "the source key does not exist")
    try:
        kind, size_value, size, _sample = _inspect_key(client, key)
    except ValueError:
        return _audit_georadius_empty(
            client, name, key, dest, "the source key does not exist")
    if kind != "zset":
        return "risky", (
            "%s %r — would fail with WRONGTYPE: the key is a %s of "
            "%s" % (name, key, kind, size)
        )
    # The centre member of a FROMMEMBER / GEORADIUSBYMEMBER
    # search needs a position: a member that is not in the set,
    # or one whose score does not decode as a geohash, fails the
    # call.
    if centre[0] == "member":
        pos = client.command("GEOPOS", key, centre[1])
        if not pos or pos[0] is None:
            return "risky", (
                "%s %r — would fail: member %r has no position in "
                "the geo set" % (name, key, centre[1])
            )
    # Count the hits with a read-only run of the same search. A
    # probe failure is the op failing at runtime, so it is risky
    # rather than a skipped op.
    try:
        probe = client.command(*probe_argv)
    except RespError as exc:
        return "risky", (
            "%s %r — would fail: %s" % (name, key, exc))
    hits = len(probe or [])
    exact = hits <= MAX_GEOSEARCH_MEMBERS
    if store_kind == "storedist":
        score_text = "their distances in %s as scores" % unit
    else:
        score_text = "their geohash scores"
    if hits == 0:
        return _audit_georadius_empty(
            client, name, key, dest, "no member is inside the shape")
    if dest == key:
        return _audit_georadius_self(
            name, key, source_ttl, size_value, size, hits, exact,
            store_kind)
    if client.command("EXISTS", dest) == 0:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %s with %s"
            % (name, dest, _geo_hits_text(hits, exact), score_text)
        )
    dest_ttl = client.command("TTL", dest)
    if dest_ttl == -2:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %s with %s"
            % (name, dest, _geo_hits_text(hits, exact), score_text)
        )
    try:
        dkind, dsize_value, dsize, _ds = _inspect_key(client, dest)
    except ValueError:
        return "caution", (
            "%s %r — creates a new sorted set with no expiry "
            "holding %s with %s"
            % (name, dest, _geo_hits_text(hits, exact), score_text)
        )
    if dkind == "zset" and dsize_value == 0:
        # An empty destination: nothing is discarded, only its
        # expiry is cleared.
        if dest_ttl == -1:
            return "safe", (
                "%s %r — stores %s with %s into an empty sorted "
                "set" % (name, dest, _geo_hits_text(hits, exact),
                         score_text)
            )
        return "caution", (
            "%s %r — stores %s with %s into an empty sorted set, "
            "clearing its expiry (currently %s)"
            % (name, dest, _geo_hits_text(hits, exact), score_text,
               _format_ttl(dest_ttl))
        )
    if dest_ttl == -1:
        return "risky", (
            "%s %r — would discard the destination %r, a %s of %s "
            "that never expires, replacing it with %s with %s"
            % (name, key, dest, dkind, dsize,
               _geo_hits_text(hits, exact), score_text)
        )
    return "caution", (
        "%s %r — replaces the destination %r, a %s of %s that %s, "
        "with %s with %s; its expiry is cleared too"
        % (name, key, dest, dkind, dsize,
           "expires in %s" % _format_ttl(dest_ttl),
           _geo_hits_text(hits, exact), score_text)
    )


def _audit_georadius(client, op):
    """Audit one kv_georadius / kv_georadiusbymember op: the source
    key and, when the op stores its hits, the destination are
    probed live. A plain search writes nothing, so it is safe. A
    storing search is audited by _audit_storing_geo_search.
    Returns (verdict, line)."""
    name, key, centre, radius, unit, options, store = \
        _georadius_audit_args(op)
    if store is None:
        return "safe", (
            "%s %r — read-only: no STORE or STOREDIST, nothing is "
            "written" % (name, key)
        )
    store_kind, dest = store
    return _audit_storing_geo_search(
        client, name, key, centre,
        _georadius_audit_probe_argv(
            name, key, centre, radius, unit, options),
        store_kind, dest, unit)


def _geosearch_audit_args(op):
    """The arguments of a kv_geosearchstore op in a write plan,
    validated like the tool's own: a destination, a source key, a
    centre (a member name or longitude/latitude), a shape (a
    radius or a width/height) in a unit, the shared search
    options, and `storedist`. Returns (name, destination, key,
    centre, shape, options, storedist) where centre is
    ("member", name) or ("lonlat", lon, lat) and shape is
    ("radius", radius, unit) or ("box", width, height, unit). A
    bad argument raises ValueError, so the op is skipped instead
    of being reported as a safe no-op."""
    name = "kv_geosearchstore"
    destination = op.get("destination")
    if not isinstance(destination, str):
        raise ValueError(
            "%s destination must be a string: %r"
            % (name, destination))
    key = op.get("key")
    if not isinstance(key, str):
        raise ValueError("%s key must be a string: %r" % (name, key))
    member = op.get("member")
    has_lonlat = "longitude" in op or "latitude" in op
    if member is not None and has_lonlat:
        raise ValueError(
            "%s takes either member or longitude/latitude, not "
            "both" % name)
    if member is None and not has_lonlat:
        raise ValueError(
            "%s needs a centre: member or longitude/latitude"
            % name)
    if member is not None:
        if not isinstance(member, str):
            raise ValueError(
                "%s member must be a string: %r" % (name, member))
        centre = ("member", member)
    else:
        lon = op.get("longitude")
        lat = op.get("latitude")
        if lon is None or lat is None:
            raise ValueError(
                "%s needs both longitude and latitude: %r"
                % (name, op))
        centre = ("lonlat",
                  _geo_audit_coordinate(lon, "longitude", name),
                  _geo_audit_coordinate(lat, "latitude", name))
    radius = op.get("radius")
    has_box = "width" in op or "height" in op
    if radius is not None and has_box:
        raise ValueError(
            "%s takes either radius or width/height, not both"
            % name)
    if radius is None and not has_box:
        raise ValueError(
            "%s needs a shape: radius or width/height" % name)
    unit = op.get("unit", "m")
    if not isinstance(unit, str) \
            or unit.lower() not in ("m", "km", "ft", "mi"):
        raise ValueError(
            "%s unit must be one of m, km, ft, mi: %r"
            % (name, unit))
    unit = unit.lower()
    if radius is not None:
        shape = ("radius",
                 _geo_audit_number(radius, "radius", name), unit)
    else:
        width = op.get("width")
        height = op.get("height")
        if width is None or height is None:
            raise ValueError(
                "%s needs both width and height: %r" % (name, op))
        shape = ("box",
                 _geo_audit_number(width, "width", name),
                 _geo_audit_number(height, "height", name),
                 unit)
    options = _geo_search_audit_options(op, name)
    _sort_desc, _count, _any, withdist, withhash, withcoord = options
    if withdist or withhash or withcoord:
        raise ValueError(
            "%s cannot be combined with withdist, withhash or "
            "withcoord" % name)
    storedist = op.get("storedist", False)
    if not isinstance(storedist, bool):
        raise ValueError(
            "%s storedist must be true or false: %r"
            % (name, storedist))
    return (name, destination, key, centre, shape, options,
            storedist)


def _geosearch_audit_probe_argv(key, centre, shape, options):
    """The same search as the audited GEOSEARCHSTORE op, read-only:
    a GEOSEARCH with the same centre and shape, no STOREDIST,
    and a COUNT one past the tool's cap so the reply stays
    bounded however large the geo set is. The op's own COUNT
    still applies when it is smaller — the probe stores the same
    hits the op would."""
    sort_desc, count, count_any, _wd, _wh, _wc = options
    argv = ["GEOSEARCH", key]
    if centre[0] == "member":
        argv += ["FROMMEMBER", centre[1]]
    else:
        argv += ["FROMLONLAT", repr(centre[1]), repr(centre[2])]
    if shape[0] == "radius":
        argv += ["BYRADIUS", repr(shape[1]), shape[2]]
    else:
        argv += ["BYBOX", repr(shape[1]), repr(shape[2]), shape[3]]
    argv.append("DESC" if sort_desc else "ASC")
    bound = MAX_GEOSEARCH_MEMBERS + 1
    if count is not None:
        bound = min(count, bound)
    argv += ["COUNT", bound]
    if count_any:
        argv.append("ANY")
    return argv


def _audit_geosearchstore(client, op):
    """Audit one kv_geosearchstore op: GEOSEARCHSTORE always
    stores its hits, so it is always a write, audited by
    _audit_storing_geo_search with a read-only GEOSEARCH probe
    of the same centre and shape. Returns (verdict, line)."""
    name, destination, key, centre, shape, options, storedist = \
        _geosearch_audit_args(op)
    unit = shape[2] if shape[0] == "radius" else shape[3]
    return _audit_storing_geo_search(
        client, name, key, centre,
        _geosearch_audit_probe_argv(key, centre, shape, options),
        "storedist" if storedist else "store", destination, unit)


def _zremrangebyscore_audit_bounds(op):
    """The min/max bounds for a kv_zremrangebyscore op in a write
    plan, as RESP arguments, validated like the tool's own: numbers
    or strings with an optional leading '(' for exclusivity,
    -inf/+inf by default. NaN and anything unparsable raises
    ValueError, so a bad bound fails the audit instead of being
    reported as a safe no-op."""
    name = "kv_zremrangebyscore"
    bounds = []
    for arg, default in (("min", "-inf"), ("max", "+inf")):
        value = op.get(arg, default)
        if isinstance(value, bool):
            raise ValueError(
                "%s %s must be a number or a string: %r"
                % (name, arg, value)
            )
        if isinstance(value, (int, float)):
            if isinstance(value, float) and value != value:
                raise ValueError(
                    "%s bounds must not be NaN" % name
                )
            bounds.append(repr(value))
            continue
        if isinstance(value, str):
            text = value[1:] if value.startswith("(") else value
            if not text:
                raise ValueError(
                    "%s bound %r is not a valid score" % (name, value)
                )
            try:
                parsed = float(text)
            except ValueError:
                raise ValueError(
                    "%s bound %r is not a valid score" % (name, value)
                )
            if parsed != parsed:
                raise ValueError(
                    "%s bounds must not be NaN" % name
                )
            bounds.append(value)
            continue
        raise ValueError(
            "%s %s must be a number or a string: %r"
            % (name, arg, value)
        )
    return bounds[0], bounds[1]


def _zremrangebyrank_audit_ranks(op):
    """The start/stop ranks for a kv_zremrangebyrank op in a write
    plan, validated like the tool's own: integers, 0 and -1 by
    default. Anything else raises ValueError."""
    name = "kv_zremrangebyrank"
    ranks = []
    for arg, default in (("start", 0), ("stop", -1)):
        value = op.get(arg, default)
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(
                "%s %s must be an integer: %r" % (name, arg, value)
            )
        ranks.append(value)
    return ranks[0], ranks[1]


def _zremrangebylex_audit_bounds(op):
    """The min/max bounds for a kv_zremrangebylex op in a write
    plan, validated like the tool's own: "-" / "+" or "[x" / "(x",
    defaulting to "-" / "+". A bare member, the wrong infinity,
    an empty bracket, or anything that is not a string raises
    ValueError, so a bad bound fails the audit instead of being
    reported as a safe no-op."""
    name = "kv_zremrangebylex"
    bounds = []
    for arg, default in (("min", "-"), ("max", "+")):
        value = op.get(arg, default)
        if not isinstance(value, str):
            raise ValueError(
                "%s %s bound must be a string: %r" % (name, arg, value)
            )
        if value == "-":
            if arg != "min":
                raise ValueError(
                    "%s max bound must not be \"-\"" % name
                )
        elif value == "+":
            if arg != "max":
                raise ValueError(
                    "%s min bound must not be \"+\"" % name
                )
        elif not (value.startswith(("[", "(")) and len(value) > 1):
            raise ValueError(
                "%s %s bound %r is not a valid lex bound: use \"-\", "
                "\"+\", \"[member\" or \"(member\""
                % (name, arg, value)
            )
        bounds.append(value)
    return bounds[0], bounds[1]


def _zremrange_window(start, stop, length):
    """How many members a [start, stop] rank range covers in a
    sorted set of `length` members, resolving negative indices
    the way Redis does: -1 is the last member, out-of-range ends
    clamped. Returns 0 for an empty range."""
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


def _xtrim_ref_note(ref):
    """The pending-list half of a kv_xtrim audit message: nothing
    for the default KEEPREF, a note for DELREF (the trimmed entries
    leave the pending lists) and ACKED (the trim stops at the first
    entry still pending)."""
    if ref == "delref":
        return ("; DELREF drops the trimmed entries from every "
                "pending list")
    if ref == "acked":
        return ("; ACKED trims only entries no group still holds "
                "pending, stopping at the first pending one")
    return ""


def _audit_flush(client, op, name):
    """Audit a kv_flushdb / kv_flushall op: it deletes every key
    in the database (cinder has only one, so the twins wipe the
    same keyspace), so a non-empty database is risky with the
    live key count. An empty database deletes nothing, but the
    flush still counts as a mutation in cinder — it invalidates
    every WATCH, even on a key that never existed — so it is a
    caution, not a safe no-op. A bad mode would fail with a
    syntax error and flush nothing, which the audit reports as
    risky would-fail, like other bad arguments."""
    try:
        mode = _flush_mode(op, name)
    except ValueError:
        return "risky", (
            "%s — would fail: mode must be one of async, sync: %r "
            "(flushes nothing)" % (name, op.get("mode"))
        )
    count = client.command("DBSIZE")
    mode_text = " %s" % mode if mode is not None else ""
    if count == 0:
        return "caution", (
            "%s%s — the database is already empty, so it deletes "
            "nothing, but a flush still invalidates every WATCH"
            % (name, mode_text)
        )
    return "risky", (
        "%s%s — deletes every key in the database (%d key%s), "
        "with no undo"
        % (name, mode_text, count, "" if count == 1 else "s")
    )


def _audit_client_kill(client, op):
    """Audit one kv_client_kill op: it terminates connections,
    so the live connection list is probed and the selector
    matched against it the way cinder matches (filters ANDed;
    a connection's type read off its flags — M master, S
    replica, otherwise normal, pubsub matching nothing; age
    compared in whole seconds, so the MAXAGE edge is
    approximate). A selector matching nothing right now is a
    safe no-op; matching connections are risky — they close
    at once, dropping any MULTI queue, WATCH set, or parked
    blocking request, with no undo. The count is from this
    audit's own CLIENT LIST probe, whose short-lived
    connection is in it where it matches; SKIPME (the filter
    form's default) spares the eventual caller, and
    skip_me false — or the old address form naming the
    caller's own address — kills the caller too. Bad
    arguments would fail and kill nothing, reported as
    risky would-fail like other bad arguments."""
    try:
        (address, client_id, client_type, user, addr, laddr,
         skip_me, max_age) = _client_kill_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_client_kill — would fail: %s (kills nothing)"
            % exc)
    if address is not None:
        selector = "address %s" % address
    else:
        parts = []
        if client_id is not None:
            parts.append("id %d" % client_id)
        if client_type is not None:
            parts.append("type %s" % client_type)
        if user is not None:
            parts.append("user %s" % user)
        if addr is not None:
            parts.append("addr %s" % addr)
        if laddr is not None:
            parts.append("laddr %s" % laddr)
        if max_age is not None:
            parts.append("max_age_seconds %d" % max_age)
        if skip_me is not None:
            parts.append("skip_me %s"
                         % ("true" if skip_me else "false"))
        selector = ", ".join(parts)
    try:
        connections = _client_list_result(
            client.command("CLIENT", "LIST"))
    except ValueError:
        return "risky", (
            "kv_client_kill %s — more than 1000 connections "
            "are open, too many to audit one by one; matching "
            "ones would close at once, dropping any MULTI, "
            "WATCH, or blocked state" % selector)
    def matches(conn):
        if address is not None:
            return conn.get("addr") == address
        if client_id is not None \
                and conn.get("id") != client_id:
            return False
        if client_type is not None:
            flags = conn.get("flags") or ""
            kind = ("master" if "M" in flags else
                    "replica" if "S" in flags else "normal")
            wanted = ("replica" if client_type == "slave"
                      else client_type)
            if kind != wanted:
                return False
        if user is not None and conn.get("user") != user:
            return False
        if addr is not None and conn.get("addr") != addr:
            return False
        if laddr is not None and conn.get("laddr") != laddr:
            return False
        if max_age is not None \
                and (conn.get("age") or 0) < max_age:
            return False
        return True
    matched = sum(1 for conn in connections if matches(conn))
    if matched == 0:
        return "safe", (
            "kv_client_kill %s — no-op, no connection "
            "currently matches" % selector)
    self_note = ""
    if address is not None:
        self_note = ("; if that is the caller's own address "
                     "the caller dies too, after its count "
                     "is flushed")
    elif skip_me is False:
        self_note = ("; skip_me is false, so the caller is "
                     "included and dies too, after its count "
                     "(or EXEC array) is flushed")
    else:
        self_note = ("; SKIPME spares the caller itself "
                     "(this audit's probe connection is in "
                     "the count where it matches)")
    return "risky", (
        "kv_client_kill %s — terminates %d connection(s) "
        "currently matching, closing them at once and "
        "dropping any MULTI queue, WATCH set, or parked "
        "blocking request they hold, with no undo%s"
        % (selector, matched, self_note))


def _audit_client_pause(client, op):
    """Audit one kv_client_pause op: it suspends command
    execution server-wide, so the live connection list is
    probed (CLIENT is exempt from a pause, so the probe
    itself always gets through — and this audit never sends
    the PAUSE it is judging). A timeout of 0 changes nothing
    either way — it neither pauses an unpaused server nor
    shortens a pause already running — so it is a safe
    no-op. Any longer pause is risky: every normal client's
    commands (ALL, the default) or writes (WRITE) stop
    executing for that long, this bridge's own later
    non-CLIENT calls included, and held commands then run
    as if they had arrived at the end; a second pause never
    shortens one already running and WRITE never downgrades
    ALL, and no command reports a pause already in effect,
    so the line states the requested hold, not a measured
    one. Bad arguments would fail and pause nothing,
    reported as risky would-fail like other bad
    arguments."""
    try:
        timeout_ms, mode = _client_pause_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_client_pause — would fail: %s (pauses "
            "nothing)" % exc)
    label = "timeout_ms %d" % timeout_ms
    if mode is not None:
        label += ", mode %s" % mode.lower()
    if timeout_ms == 0:
        return "safe", (
            "kv_client_pause %s — no-op, a 0ms pause "
            "neither pauses nor shortens a pause already "
            "running" % label)
    try:
        connections = _client_list_result(
            client.command("CLIENT", "LIST"))
    except ValueError:
        connections = None
    if connections is None:
        count = "more than 1000 connections are open"
    else:
        normal = sum(
            1 for conn in connections
            if "M" not in (conn.get("flags") or "")
            and "S" not in (conn.get("flags") or ""))
        count = ("%d normal connection(s) currently open, "
                 "this audit's probe included" % normal)
    held = ("every command" if mode != "WRITE"
            else "write commands only, reads keep answering")
    return "risky", (
        "kv_client_pause %s — holds %s from normal clients "
        "unexecuted for %dms server-wide (%s); held "
        "commands run as if they had arrived when it ends, "
        "CLIENT / AUTH / HELLO / QUIT / RESET and the "
        "replication link are exempt, and it never "
        "shortens a pause already running"
        % (label, held, timeout_ms, count))


def _audit_client_unpause(client, op):
    """Audit one kv_client_unpause op: it only resumes
    commands a pause is holding — commands their clients
    already sent — and is still OK when nothing is paused,
    so it is safe; the line says what resumes. It takes no
    arguments, so there is nothing to would-fail on. No
    command reports whether a pause is in effect, so the
    audit does not probe for one."""
    return "safe", (
        "kv_client_unpause — resumes any commands a "
        "CLIENT PAUSE is holding, in the order each client "
        "sent them; a no-op when nothing is paused")


def _audit_client_tracking(client, op):
    """Audit one kv_client_tracking op: tracking itself is
    per-connection state that dies with the caller's
    connection, so turning it off, or on with invalidations
    delivered to the caller itself, is safe — this bridge
    never reads the invalidate arrays, and they stop when
    the connection closes. A redirect_id is the outside
    effect: while the caller's connection lives, every
    invalidation is injected as a plain array into that
    other connection's reply stream, which desyncs a client
    not expecting it, so the live connection list is probed
    (the audit never sends the TRACKING it judges): a
    target that exists right now is caution, one that does
    not would fail with cinder's does-not-exist error and
    change nothing, reported risky would-fail like other
    bad arguments. Bad arguments likewise."""
    try:
        (enabled, redirect_id, bcast, prefixes, optin,
         optout, noloop) = _client_tracking_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_client_tracking — would fail: %s (changes "
            "nothing)" % exc)
    if not enabled:
        return "safe", (
            "kv_client_tracking enabled false — turns "
            "tracking off on the caller's own connection; "
            "nothing else changes")
    parts = []
    if bcast:
        parts.append(
            "bcast prefixes %s" % (", ".join(prefixes)
                                   if prefixes else "(all)"))
    if optin:
        parts.append("optin")
    if optout:
        parts.append("optout")
    if noloop:
        parts.append("noloop")
    label = ", ".join(parts) if parts else "default mode"
    if redirect_id is None:
        return "safe", (
            "kv_client_tracking %s — records the caller's "
            "own reads and delivers invalidate arrays to "
            "the caller itself; the state dies with its "
            "connection and no key changes" % label)
    try:
        connections = _client_list_result(
            client.command("CLIENT", "LIST"))
    except ValueError:
        connections = None
    if connections is not None and not any(
            conn.get("id") == redirect_id
            for conn in connections):
        return "risky", (
            "kv_client_tracking %s, redirect_id %d — would "
            "fail: no connection with that id exists right "
            "now, so cinder refuses it and changes nothing"
            % (label, redirect_id))
    return "caution", (
        "kv_client_tracking %s, redirect_id %d — while the "
        "caller's connection lives, invalidate arrays are "
        "injected into connection %d's reply stream; a "
        "client not expecting them desyncs"
        % (label, redirect_id, redirect_id))


def _audit_client_caching(client, op):
    """Audit one kv_client_caching op: it only gates whether
    the next read command on the caller's own connection is
    recorded for tracking, so a well-formed one is safe; it
    still fails at run time unless that connection is in
    OPTIN or OPTOUT tracking, which no probe can see (the
    audit's own connection is not the caller's), so the
    line says so. Bad arguments would fail and change
    nothing, reported risky would-fail."""
    try:
        enabled = _client_enabled_args(op, "kv_client_caching")
    except ValueError as exc:
        return "risky", (
            "kv_client_caching — would fail: %s (changes "
            "nothing)" % exc)
    return "safe", (
        "kv_client_caching enabled %s — gates recording of "
        "the next read on the caller's own connection; "
        "cinder refuses it unless that connection is in "
        "OPTIN or OPTOUT tracking"
        % ("true" if enabled else "false"))


def _audit_client_no_evict(client, op):
    """Audit one kv_client_no_evict op: cinder evicts no
    clients, so the flag exempts the caller's connection
    from nothing; it records the `e` flag and dies with the
    connection. Safe; bad arguments risky would-fail."""
    try:
        enabled = _client_enabled_args(
            op, "kv_client_no_evict")
    except ValueError as exc:
        return "risky", (
            "kv_client_no_evict — would fail: %s (changes "
            "nothing)" % exc)
    return "safe", (
        "kv_client_no_evict enabled %s — records the "
        "exemption flag on the caller's own connection; "
        "cinder evicts no clients, so nothing is exempted "
        "from anything" % ("true" if enabled else "false"))


def _audit_client_no_touch(client, op):
    """Audit one kv_client_no_touch op: it only keeps the
    caller's own accesses from moving keys' LRU/idle
    stamps, which protects cold keys from looking hot; no
    key or value changes. Safe; bad arguments risky
    would-fail."""
    try:
        enabled = _client_enabled_args(
            op, "kv_client_no_touch")
    except ValueError as exc:
        return "risky", (
            "kv_client_no_touch — would fail: %s (changes "
            "nothing)" % exc)
    return "safe", (
        "kv_client_no_touch enabled %s — the caller's own "
        "accesses %s keys' LRU/idle stamps; no key or "
        "value changes"
        % ("true" if enabled else "false",
           "stop moving" if enabled else "move again"))


def _audit_client_reply(client, op):
    """Audit one kv_client_reply op: reply suppression is
    per-connection state on the caller's own connection, so
    it silences nobody else and no key changes. On this
    bridge it cannot even silence the caller for long: a
    standalone or plain-batch off/skip is verified with a
    pipelined REPLY ON marker and dies with the short-lived
    connection, and inside an atomic batch each queued
    REPLY answers OK as an EXEC element, so the batch's
    results are never swallowed. Safe in every mode; bad
    arguments would fail and change nothing, reported risky
    would-fail. The one caveat the line states: run raw on a
    lasting connection outside this bridge, OFF would
    suppress that connection's replies (errors too) until
    ON — the plan being audited is kv_batch-shaped, so that
    is not what runs."""
    try:
        mode = _client_reply_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_client_reply — would fail: %s (changes "
            "nothing)" % exc)
    if mode == "ON":
        return "safe", (
            "kv_client_reply mode on — answers every command "
            "on the caller's own connection again; nothing "
            "else changes")
    return "safe", (
        "kv_client_reply mode %s — suppresses replies on "
        "the caller's own connection only (%s); on this "
        "bridge the state dies with the short-lived "
        "connection (standalone it is verified with a REPLY "
        "ON marker, in an atomic batch it answers OK as an "
        "EXEC element), and no key or other connection is "
        "touched"
        % (mode.lower(),
           "everything until REPLY ON" if mode == "OFF"
           else "exactly the next command's reply"))


def _audit_client_unblock(client, op):
    """Audit one kv_client_unblock op: it ends another
    connection's blocking command early, so the live
    connection list is probed (the audit never sends the
    UNBLOCK it judges): a target currently parked (flags
    carry B) is caution — it answers as its own timeout
    would, or -UNBLOCKED with reason error, and commands
    pipelined behind its block then run, but nothing it
    waited for is consumed and no key changes; an id
    naming no blocked client right now is a safe no-op
    (cinder answers 0). Bad arguments would fail and
    unblock nothing, reported risky would-fail. The probe
    is a snapshot: a client can park or finish between the
    audit and the run."""
    try:
        client_id, reason = _client_unblock_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_client_unblock — would fail: %s (unblocks "
            "nothing)" % exc)
    label = "id %d" % client_id
    if reason is not None:
        label += ", reason %s" % reason.lower()
    try:
        connections = _client_list_result(
            client.command("CLIENT", "LIST"))
    except ValueError:
        return "caution", (
            "kv_client_unblock %s — more than 1000 "
            "connections are open, too many to audit one by "
            "one; if connection %d is parked on a blocking "
            "command it ends early, answering %s, with "
            "commands pipelined behind it then running"
            % (label, client_id,
               "-UNBLOCKED" if reason == "ERROR"
               else "as its own timeout would"))
    target = next(
        (conn for conn in connections
         if conn.get("id") == client_id), None)
    if target is None or "B" not in (target.get("flags")
                                     or ""):
        return "safe", (
            "kv_client_unblock %s — no-op, no blocked "
            "client with that id right now (cinder answers "
            "0)" % label)
    return "caution", (
        "kv_client_unblock %s — connection %d is parked "
        "on a blocking command (cmd %s); it ends early, "
        "answering %s, and commands pipelined behind its "
        "block then run in order; nothing it waited for "
        "is consumed and no key changes"
        % (label, client_id, target.get("cmd") or "?",
           "-UNBLOCKED" if reason == "ERROR"
           else "as its own timeout would"))


# The parameters cinder knows (latency-tracking-info-
# percentiles by 0.155.0), split by whether
# CONFIG SET can move them at runtime. The audit judges a
# kv_config_set against these and the live values, mirroring
# cinder's own validation, without ever sending the SET.
_CONFIG_SETTABLE = ("appendfsync", "requirepass", "masterauth",
                    "max-entries", "slowlog-log-slower-than",
                    "slowlog-max-len",
                    "latency-monitor-threshold",
                    "latency-tracking",
                    "latency-tracking-info-percentiles")
_CONFIG_FIXED = ("port", "dir", "databases", "appendonly",
                 "repl-backlog-size", "threads")


def _percentiles_value(value):
    """Canonical latency-tracking-info-percentiles value, or
    None when cinder would refuse it: 1 to 16
    space-separated percentiles, each above 0 and at most
    100, with at most 6 decimal places (live cinder
    0.155.0). Canonical form drops trailing zeros and a
    bare leading dot gains its zero (50.0 -> 50, .5 ->
    0.5), order and duplicates kept, as cinder reads it
    back."""
    parts = str(value).split()
    if not 1 <= len(parts) <= 16:
        return None
    out = []
    for part in parts:
        if not re.fullmatch(r"(\d+(\.\d*)?|\.\d+)", part):
            return None
        if "." in part and len(part.split(".")[1]) > 6:
            return None
        number = float(part)
        if not 0 < number <= 100:
            return None
        out.append(("%.6f" % number).rstrip("0").rstrip("."))
    return " ".join(out)


def _audit_config_set(client, op):
    """Audit one kv_config_set op: it moves server-wide admin
    state, so the live configuration is probed with a
    read-only CONFIG GET * (and DBSIZE when max-entries is
    in play) — the audit never sends the SET it judges, and
    never prints a requirepass / masterauth value, current
    or proposed. Each pair is judged on its own and the op
    takes the worst verdict: a parameter fixed at startup,
    an unknown parameter, or a value cinder refuses is
    risky would-fail, and because cinder validates every
    pair before applying any, one such pair means the whole
    SET changes nothing. Setting requirepass (gating new
    connections, this bridge's later calls included unless
    its CINDER_PASSWORD matches), changing it, or clearing
    it (removing the password gate) is risky; a max-entries
    lowered below the live key count is risky — eviction
    starts at the next write. Weakening appendfsync from
    always to everysec, moving masterauth, or lowering
    max-entries while it still covers the keyspace is
    caution. Disabling the slow log (a negative
    slowlog-log-slower-than), logging every command (0),
    lowering the threshold, recording nothing
    (slowlog-max-len 0, which also drops the entries held
    now), or lowering the capacity — dropping the oldest
    entries at once when it falls below the live length,
    probed with SLOWLOG LEN — is caution: observability
    is lost, and a lower threshold records more command
    arguments, values included, in plain text. Raising a
    limit or the threshold, removing a limit, re-enabling
    the slow log, strengthening appendfsync, or setting a
    parameter to the value it already holds is safe.
    Disabling latency monitoring (latency-monitor-threshold
    0 from a positive value) or raising its threshold —
    spikes between the old and new values stop being
    sampled — is caution: the samples hold no arguments,
    so unlike the slow log the loss is observability only.
    Enabling it or lowering the threshold samples more and
    is safe. Turning latency-tracking off is caution the
    same way: per-command histograms stop recording (the
    counts already gathered stay, and kv_latency_reset
    never clears them); turning it on or a no-op is safe,
    and a value other than yes/no is risky would-fail.
    Moving latency-tracking-info-percentiles only changes
    which percentiles kv_info latencystats reports (the
    histograms keep recording either way), so a valid
    list is safe and an invalid one risky would-fail,
    judged by cinder's own rule: 1 to 16 space-separated
    percentiles, each above 0 and at most 100, with at
    most 6 decimal places.
    The probe is a snapshot: the
    configuration and the key count can move between the
    audit and the run."""
    try:
        pairs = _config_set_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_config_set — would fail: %s (changes "
            "nothing)" % exc)
    current = _config_result(client.command("CONFIG", "GET", "*"))
    dbsize = None
    if any(param.lower() == "max-entries"
           for param, _value in pairs):
        dbsize = client.command("DBSIZE")
    slowlog_len = None
    if any(param.lower() == "slowlog-max-len"
           for param, _value in pairs):
        slowlog_len = client.command("SLOWLOG", "LEN")
    rank = {"safe": 0, "caution": 1, "risky": 2}
    verdict = "safe"
    fragments = []
    would_fail = False
    for param, value in pairs:
        name = param.lower()
        now = current.get(name, "")
        if name in _CONFIG_FIXED:
            verdict = "risky"
            would_fail = True
            fragments.append(
                "%s is fixed at startup, cinder refuses to "
                "set it at runtime" % name)
            continue
        if name not in _CONFIG_SETTABLE:
            verdict = "risky"
            would_fail = True
            fragments.append(
                "%s is not a parameter cinder has" % name)
            continue
        if name == "appendfsync":
            wanted = value.lower()
            if wanted not in ("always", "everysec"):
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "appendfsync %r is refused: cinder "
                    "supports always and everysec, not no"
                    % value)
            elif wanted == now:
                fragments.append(
                    "appendfsync already %s, no-op" % now)
            elif wanted == "everysec":
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "appendfsync always -> everysec weakens "
                    "AOF durability: up to a second of "
                    "writes can be lost in a crash")
            else:
                fragments.append(
                    "appendfsync everysec -> always "
                    "strengthens AOF durability")
            continue
        if name == "max-entries":
            digits = value[1:] if value.startswith("+") \
                else value
            if not digits.isdigit() or int(digits) > \
                    9223372036854775807:
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "max-entries %r is refused: want a "
                    "non-negative integer (0 = unlimited)"
                    % value)
                continue
            wanted = int(digits)
            held = int(now) if now.isdigit() else 0
            if wanted == held:
                fragments.append(
                    "max-entries already %d, no-op" % held)
            elif wanted == 0:
                fragments.append(
                    "max-entries %d -> 0 removes the "
                    "key-count limit" % held)
            elif held and wanted > held:
                fragments.append(
                    "max-entries %d -> %d raises the "
                    "key-count limit" % (held, wanted))
            elif dbsize is not None and wanted < dbsize:
                verdict = "risky"
                fragments.append(
                    "max-entries %s -> %d is below the "
                    "%d keys held now: eviction starts at "
                    "the next write"
                    % (held or "unlimited", wanted, dbsize))
            else:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "max-entries %s -> %d lowers the "
                    "key-count limit (the %d keys held now "
                    "still fit; writes past the limit evict)"
                    % (held or "unlimited", wanted, dbsize))
            continue
        if name == "slowlog-log-slower-than":
            digits = value[1:] if value[:1] in ("+", "-") \
                else value
            if not digits.isdigit() or int(digits) > \
                    9223372036854775807:
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "slowlog-log-slower-than %r is refused: "
                    "want an integer number of microseconds "
                    "(0 = log everything, negative = "
                    "disabled)" % value)
                continue
            wanted = int(value)
            held = int(now) if now.lstrip("-").isdigit() \
                else 10000
            if wanted == held:
                fragments.append(
                    "slowlog-log-slower-than already %d, "
                    "no-op" % held)
            elif wanted < 0:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-log-slower-than %d -> %d "
                    "disables the slow log: slow commands "
                    "stop being recorded" % (held, wanted))
            elif wanted == 0:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-log-slower-than %d -> 0 logs "
                    "every command, arguments and values "
                    "included, until the log fills" % held)
            elif held < 0:
                fragments.append(
                    "slowlog-log-slower-than %d -> %d "
                    "re-enables the slow log"
                    % (held, wanted))
            elif wanted < held:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-log-slower-than %d -> %d "
                    "lowers the threshold: more commands "
                    "are recorded, arguments and values "
                    "included" % (held, wanted))
            else:
                fragments.append(
                    "slowlog-log-slower-than %d -> %d "
                    "raises the threshold: fewer commands "
                    "are recorded" % (held, wanted))
            continue
        if name == "slowlog-max-len":
            digits = value[1:] if value.startswith("+") \
                else value
            if not digits.isdigit() or int(digits) > \
                    9223372036854775807:
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "slowlog-max-len %r is refused: want a "
                    "non-negative integer (0 = record "
                    "nothing)" % value)
                continue
            wanted = int(digits)
            held = int(now) if now.isdigit() else 128
            if wanted == held:
                fragments.append(
                    "slowlog-max-len already %d, no-op"
                    % held)
            elif wanted == 0:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-max-len %d -> 0 records "
                    "nothing and drops the %d entries held "
                    "now" % (held, slowlog_len or 0))
            elif wanted > held:
                fragments.append(
                    "slowlog-max-len %d -> %d raises the "
                    "slow log capacity" % (held, wanted))
            elif slowlog_len is not None and \
                    wanted < slowlog_len:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-max-len %d -> %d is below the "
                    "%d entries held now: the oldest %d "
                    "drop at once"
                    % (held, wanted, slowlog_len,
                       slowlog_len - wanted))
            else:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "slowlog-max-len %d -> %d lowers the "
                    "slow log capacity (the %d entries "
                    "held now still fit)"
                    % (held, wanted, slowlog_len or 0))
            continue
        if name == "latency-monitor-threshold":
            digits = value[1:] if value.startswith("+") \
                else value
            if not digits.isdigit() or int(digits) > \
                    9223372036854775807:
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "latency-monitor-threshold %r is "
                    "refused: want a non-negative integer "
                    "number of milliseconds (0 = disabled)"
                    % value)
                continue
            wanted = int(digits)
            held = int(now) if now.isdigit() else 0
            if wanted == held:
                fragments.append(
                    "latency-monitor-threshold already "
                    "%d, no-op" % held)
            elif wanted == 0:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "latency-monitor-threshold %d -> 0 "
                    "disables latency monitoring: slow "
                    "commands stop being sampled" % held)
            elif held == 0:
                fragments.append(
                    "latency-monitor-threshold 0 -> %d "
                    "enables latency monitoring: commands "
                    "taking at least %d ms are sampled"
                    % (wanted, wanted))
            elif wanted < held:
                fragments.append(
                    "latency-monitor-threshold %d -> %d "
                    "lowers the threshold: more commands "
                    "are sampled" % (held, wanted))
            else:
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "latency-monitor-threshold %d -> %d "
                    "raises the threshold: spikes between "
                    "%d and %d ms stop being sampled"
                    % (held, wanted, held, wanted))
            continue
        if name == "latency-tracking":
            wanted = value.lower()
            held = now.lower() if now.lower() in ("yes", "no") \
                else "yes"
            if wanted not in ("yes", "no"):
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "latency-tracking %r is refused: want "
                    "yes or no" % value)
            elif wanted == held:
                fragments.append(
                    "latency-tracking already %s, no-op"
                    % held)
            elif wanted == "no":
                if rank[verdict] < rank["caution"]:
                    verdict = "caution"
                fragments.append(
                    "latency-tracking yes -> no stops "
                    "per-command latency histograms "
                    "recording: kv_latency_histogram "
                    "counts and kv_info latencystats "
                    "percentiles freeze where they are "
                    "(the counts already gathered stay)")
            else:
                fragments.append(
                    "latency-tracking no -> yes resumes "
                    "per-command latency histogram "
                    "recording")
            continue
        if name == "latency-tracking-info-percentiles":
            wanted = _percentiles_value(value)
            if wanted is None:
                verdict = "risky"
                would_fail = True
                fragments.append(
                    "latency-tracking-info-percentiles %r "
                    "is refused: want 1 to 16 "
                    "space-separated percentiles, each "
                    "above 0 and at most 100, with at "
                    "most 6 decimal places" % value)
            elif wanted == _percentiles_value(now):
                fragments.append(
                    "latency-tracking-info-percentiles "
                    "already %s, no-op" % wanted)
            else:
                fragments.append(
                    "latency-tracking-info-percentiles "
                    "%s -> %s changes which percentiles "
                    "kv_info latencystats reports; the "
                    "histograms keep recording either way"
                    % (_percentiles_value(now) or now,
                       wanted))
            continue
        # requirepass / masterauth: judge the move, never
        # print either value.
        if value == now:
            fragments.append(
                "%s already holds that value, no-op" % name)
        elif name == "requirepass":
            verdict = "risky"
            if not value:
                fragments.append(
                    "requirepass cleared: the password gate "
                    "comes off and new connections need no "
                    "AUTH")
            elif not now:
                fragments.append(
                    "requirepass set: new connections (and "
                    "RESET) are gated at once, so later "
                    "tool calls through this bridge fail "
                    "NOAUTH unless its CINDER_PASSWORD "
                    "matches the new password")
            else:
                fragments.append(
                    "requirepass changed: new connections "
                    "must AUTH with the new password, so "
                    "later tool calls through this bridge "
                    "fail NOAUTH unless its CINDER_PASSWORD "
                    "is updated to match")
        else:
            if rank[verdict] < rank["caution"]:
                verdict = "caution"
            fragments.append(
                "masterauth %s: it is the password this "
                "node presents to its primary, so a wrong "
                "or cleared value breaks replication sync "
                "from a protected primary at the next "
                "reconnect"
                % ("cleared" if not value else
                   "set" if not now else "changed"))
    line = "kv_config_set — " + "; ".join(fragments)
    if would_fail and len(pairs) > 1:
        line += ("; cinder validates every pair before "
                 "applying any, so the whole SET changes "
                 "nothing")
    return verdict, line


def _audit_config_resetstat(client, op):
    """Audit one kv_config_resetstat op: it zeroes the
    statistics cinder keeps, so the live counters are
    probed read-only with INFO and LATENCY HISTOGRAM — the
    audit never sends the RESETSTAT it judges. The probes
    count themselves (INFO in total_commands_processed
    and in its own histogram, plus an AUTH first on a
    credentialed bridge), so those are subtracted back
    out: what remains is the history that predates the
    audit. The keyspace counters (keyspace_hits/misses,
    expired_keys, evicted_keys; cinder 0.144.0) need no
    such subtraction: the INFO / HISTOGRAM probes look up
    no key, so every count they show predates the audit.
    The commandstats lines (cinder 0.147.0) need none
    either: the recorder runs after dispatch, so the INFO
    probe's own cmdstat_info line is not in its reply and
    every line shown predates the audit; the errorstats
    lines (cinder 0.148.0) need none either, the probes
    succeeding and so adding no error of their own; the
    failed_calls each commandstats line carries (cinder
    0.149.0) are named with the calls, an older cinder's
    line without the field counting none; rejected_calls
    (cinder 0.150.0) likewise, named only when cinder
    reports the field — an older line without it gets no
    invented zero in the audit line either — and a
    rejected-only line (calls 0, refused at the NOAUTH
    gate) counts as a held command with its rejections,
    so a reset that would zero only rejections is still
    caution, never a safe no-op —
    unlike the
    histograms, they also count while latency-tracking is
    off, so they are named from the INFO probe itself, not
    inferred from the HISTOGRAM probe. The latencystats
    lines (cinder 0.151.0) are named from the same probe:
    one latency_percentiles_usec_<command> line per
    command with recorded latency, cleared with the
    histograms they derive from — an older cinder
    reports no such lines and gets no invented count,
    and the probe's own INFO line is not in its reply. The
    clients counts (connected_clients/blocked_clients,
    cinder 0.153.0, tracking_clients since 0.154.0,
    watching_clients since 0.155.0,
    total_watching_keys since 0.156.0,
    total_blocking_keys since 0.157.0,
    total_blocking_keys_on_nokey since 0.158.0,
    live-verified, clients_in_timeout_table since
    0.159.0, live-verified,
    client_recent_max_input_buffer since 0.160.0, live-verified,
    client_recent_max_output_buffer since 0.161.0, live-verified) are
    live state, not statistics, so the reset leaves them
    alone; when the probe reports them the audit names
    them as standing (the probe's own connection
    subtracted from connected, as with the connection
    counter; the probe neither tracks nor watches, so
    those need no subtraction; the probe's own INFO
    request is already consumed when it runs, so the
    recent max input buffer it reports is other
    clients' pending input and is named as reported,
    not subtracted; the probe's own INFO reply is not
    yet queued when it runs, so the recent max output
    buffer likewise is other clients' pending output,
    named as reported), and an older
    cinder that reports no such field gets no invented
    count for it
    — a missing or malformed tracking_clients /
    watching_clients / total_watching_keys /
    total_blocking_keys /
    total_blocking_keys_on_nokey /
    clients_in_timeout_table /
    client_recent_max_input_buffer /
    client_recent_max_output_buffer is omitted, not
    zeroed.
    The
    connection/network counters
    (total_connections_received, total_net_input_bytes,
    total_net_output_bytes; cinder 0.145.0) do: the INFO
    probe is one fresh connection whose request bytes
    (plus an AUTH exchange first on a credentialed
    bridge) are already counted when the reply is
    composed, while the reply itself is not — a reply is
    counted when written — so exactly that connection,
    those input bytes, and the AUTH reply's output bytes
    are subtracted back out.
    The stats read/write event counters
    (total_reads_processed / total_writes_processed;
    cinder 0.162.0, live-verified) are zeroed too, and
    named only when cinder reports them cleanly — an
    older cinder (0.161.0 and older) reports no stats
    section and gets no invented zero, and a malformed
    value is omitted, not zeroed. The INFO probe's own
    request read is already counted and its reply write
    is not (a reply counts when written), while an AUTH
    ahead of it on a credentialed bridge adds one read
    and one write, so exactly those probe events are
    subtracted back out.
    The stats replication-sync counters (sync_full /
    sync_partial_ok / sync_partial_err; cinder
    0.163.0, live-verified) are zeroed too, named
    only when reported cleanly — absent on cinder
    0.162.0 and older, malformed omitted, never an
    invented zero; the INFO probe serves no sync,
    so nothing is subtracted.
    The stats instantaneous ops rate
    (instantaneous_ops_per_sec; cinder 0.165.0,
    live-verified) and input/output kbps rates
    (instantaneous_input_kbps /
    instantaneous_output_kbps; cinder 0.166.0,
    live-verified) have their shared sample window
    cleared too, named only when reported cleanly —
    absent on cinder 0.164.0 / 0.165.0 and older
    respectively, malformed omitted, never an
    invented zero; the INFO probe is one counted
    command and its request bytes are in the input
    rate's endpoint (its reply not yet written, so
    not in the output rate's), as any command's
    are, so nothing is subtracted.
    The stats error-reply counter
    (total_error_replies; cinder 0.164.0,
    live-verified) is zeroed too, named only when
    reported cleanly — absent on cinder 0.163.0
    and older, malformed omitted, never an
    invented zero; the succeeding INFO probe is
    not an error, so nothing is subtracted.
    The stats eventloop cycle counter
    (eventloop_cycles; cinder 0.167.0,
    live-verified) is zeroed too, named only when
    reported cleanly — absent on cinder 0.166.0
    and older, malformed omitted, never an
    invented zero. The INFO probe's own connection
    is two of its cycles (the accept turn and the
    turn that delivered the INFO request; an AUTH
    ahead of it on a credentialed bridge one more),
    so exactly those probe cycles are subtracted
    back out; idle timeout turns the loop took
    before the probe are held statistics and stay
    named. The stats eventloop duration sum
    (eventloop_duration_sum; cinder 0.168.0,
    live-verified) is zeroed too, named only when
    reported cleanly — absent on cinder 0.167.0
    and older, malformed omitted, never an
    invented zero. It is named as reported: the
    probe's INFO cycle is still in progress, so
    its duration is not in the sum yet, and only
    the probe connection's accept turn (an AUTH
    ahead of it likewise) has closed into it, a
    few microseconds that cannot be separated
    back out. The stats eventloop command
    duration sum (eventloop_duration_cmd_sum;
    cinder 0.169.0, live-verified) is zeroed too,
    named only when reported cleanly — absent on
    cinder 0.168.0 and older, malformed omitted,
    never an invented zero. It is named exactly
    as reported: the recorder runs after dispatch,
    so the probe's INFO is not in its own reply's
    sum yet, and an AUTH ahead of it is answered
    outside dispatch and adds nothing either. The
    stats instantaneous eventloop cycle rate
    (instantaneous_eventloop_cycles_per_sec;
    cinder 0.170.0, live-verified) has its sample
    ring cleared too, named only when reported
    cleanly — absent on cinder 0.169.0 and older,
    malformed omitted, never an invented zero. It
    is named exactly as reported: the probe's own
    cycles are in the rate's endpoint, as any
    turn's are, so nothing is subtracted. The
    stats instantaneous eventloop duration
    average (instantaneous_eventloop_duration_usec;
    cinder 0.171.0, live-verified) reads the same
    ring, cleared too, named only when reported
    cleanly — absent on cinder 0.170.0 and older,
    malformed omitted, never an invented zero, and
    named exactly as reported. The stats tracking
    totals (tracking_total_keys /
    tracking_total_items, cinder 0.172.0,
    live-verified; tracking_total_prefixes,
    cinder 0.173.0, live-verified) are live state,
    not statistics, so the reset leaves them
    standing, as it leaves tracking_clients; when
    the probe reports them cleanly the audit names
    them as standing (the probe neither tracks nor
    broadcasts, so nothing is subtracted), and an
    absent (tracking_total_prefixes on 0.172.0,
    the keys/items pair on 0.171.0 and older) or
    malformed field is omitted, never zeroed.
    The stats unexpected error-reply counter
    (unexpected_error_replies; cinder 0.174.0,
    live-verified), the subset of
    total_error_replies streamed from a primary,
    is zeroed too, named only when reported
    cleanly — absent on cinder 0.173.0 and older,
    malformed omitted, never an invented zero;
    the succeeding INFO probe is not an error,
    so nothing is subtracted. The stats dump
    payload sanitization counter
    (dump_payload_sanitizations; cinder 0.175.0,
    live-verified), client RESTORE payloads put
    through deep whole-payload validation, is
    zeroed too, named only when reported
    cleanly — absent on cinder 0.174.0 and older,
    malformed omitted, never an invented zero;
    the INFO probe restores nothing, so nothing
    is subtracted. The stats replication
    network byte counters
    (total_net_repl_input_bytes /
    total_net_repl_output_bytes; cinder 0.176.0,
    live-verified), the replication share of
    the server net byte counters, are zeroed
    too, named only when reported cleanly —
    absent on cinder 0.175.0 and older,
    malformed omitted, never an invented zero;
    the INFO probe is a normal client, so its
    bytes count in the totals only and nothing
    is subtracted. The stats instantaneous
    replication kbps rates
    (instantaneous_input_repl_kbps /
    instantaneous_output_repl_kbps; cinder
    0.177.0, live-verified), those counters'
    rates off the same sample window, have
    their window cleared too, named only when
    reported cleanly — absent on cinder
    0.176.0 and older, malformed or non-finite
    omitted, never an invented zero; the INFO
    probe is a normal client, so it moves
    neither endpoint and nothing is subtracted.
    The stats concurrent connections peak
    (concurrent_connections_peak; cinder
    0.178.0, live-verified), the high-water
    mark of connected_clients, is not zeroed:
    the reset resets it to the
    connected-client count at the reset, and
    the audit names it as held only when
    reported cleanly — absent on cinder
    0.177.0 and older, malformed omitted,
    never an invented zero. The INFO probe is
    a normal client whose own connection may
    have raised the peak, which cannot be
    separated back out, so it is named
    exactly as reported. The stats completed
    snapshot saves counter (rdb_saves; cinder
    0.179.0, live-verified) — a SAVE that wrote
    dump.rdb or a BGSAVE whose worker landed
    it, a failed or refused save and a
    snapshot received over the replication
    link counting nothing — is zeroed too,
    named only when reported cleanly — absent
    on cinder 0.178.0 and older, malformed
    omitted, never an invented zero; the INFO
    probe saves nothing, so nothing is
    subtracted, and last-save state stands.
    The stats changes since last save
    (rdb_changes_since_last_save; cinder
    0.180.0, live-verified), mutating commands
    propagated since the last snapshot that
    landed, is persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only when
    reported cleanly — absent on cinder
    0.179.0 and older, malformed omitted,
    never an invented zero; the INFO probe
    mutates nothing, so nothing is
    subtracted. The stats last bgsave time
    (rdb_last_bgsave_time_sec; cinder
    0.181.0, live-verified), how long the
    last BGSAVE took in whole seconds, -1
    until one finishes in this process, is
    persistence state, not a statistic, so
    the reset leaves it standing; named as
    standing only when reported cleanly —
    absent on cinder 0.180.0 and older,
    malformed or below -1 omitted, never an
    invented zero, and -1 named as -1, not
    clamped; the INFO probe saves nothing,
    so nothing is subtracted. The stats
    current bgsave time
    (rdb_current_bgsave_time_sec; cinder
    0.182.0), how long the BGSAVE now in
    progress has been running in whole
    seconds, -1 when none is in progress,
    is persistence state, not a statistic,
    so the reset leaves it standing — an
    in-flight BGSAVE's clock keeps running
    through the reset; named as standing
    only when reported cleanly — absent on
    cinder 0.181.0 and older, malformed or
    below -1 omitted, never an invented
    zero, and -1 named as -1, not clamped;
    the INFO probe saves nothing, so
    nothing is subtracted, and the value
    is named exactly as reported, since an
    in-flight clock ticks on and may have
    finished since the probe. The stats
    last cow size (rdb_last_cow_size;
    cinder 0.183.0), the byte size of the
    last BGSAVE's serialized snapshot
    buffer — cinder does not fork, so that
    buffer is its copy-on-write
    counterpart — 0 until a BGSAVE
    finishes in this process, is
    persistence state, not a statistic,
    so the reset leaves it standing;
    named as standing only when reported
    cleanly — absent on cinder 0.182.0
    and older, malformed or negative
    omitted, never an invented zero; the
    INFO probe saves nothing, so nothing
    is subtracted. The stats last load
    keys expired
    (rdb_last_load_keys_expired; cinder
    0.184.0), how many keys the snapshot
    load at startup dropped as already
    expired — 0 when there was no
    snapshot to load, set once by that
    load and never moved again in this
    process — is persistence state, not
    a statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly — absent on
    cinder 0.183.0 and older, malformed
    or negative omitted, never an
    invented zero; the INFO probe loads
    nothing, so nothing is subtracted.
    The stats last load keys loaded
    (rdb_last_load_keys_loaded; cinder
    0.185.0), how many keys that same
    startup snapshot load actually
    restored — a key dropped as already
    expired counts in
    rdb_last_load_keys_expired, never
    here — 0 when there was no snapshot
    to load, set once by that load and
    never moved again in this process,
    is persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly — absent on
    cinder 0.184.0 and older, malformed
    or negative omitted, never an
    invented zero; the INFO probe loads
    nothing, so nothing is subtracted.
    The stats aof enabled (aof_enabled;
    cinder 0.186.0), whether the
    append-only file is on — always 1
    in cinder, the AOF opened at
    startup and CONFIG SET appendonly
    refused, so nothing turns it off —
    is persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly as 0 or 1 —
    absent on cinder 0.185.0 and older,
    malformed or out of range omitted,
    never an invented zero; the INFO
    probe changes nothing, so nothing
    is subtracted.
    The stats aof rewrite in progress
    (aof_rewrite_in_progress;
    cinder 0.187.0), whether an AOF
    rewrite is running — always 0
    in cinder, which has no AOF
    rewrite (no BGREWRITEAOF; the
    AOF is only appended to and
    replayed), so none is ever in
    flight, SAVE/BGSAVE included —
    is persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly as 0 or 1 —
    absent on cinder 0.186.0 and older,
    malformed or out of range omitted,
    never an invented zero; the INFO
    probe changes nothing, so nothing
    is subtracted.
    The stats aof rewrite scheduled
    (aof_rewrite_scheduled;
    cinder 0.188.0), whether an AOF
    rewrite is scheduled to run —
    always 0 in cinder, which has no
    AOF rewrite to schedule (in Redis
    a rewrite asked for during a
    BGSAVE waits; cinder's SAVE/BGSAVE
    schedule no rewrite either) — is
    persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly as 0 or 1 —
    absent on cinder 0.187.0 and older,
    malformed or out of range omitted,
    never an invented zero; the INFO
    probe changes nothing, so nothing
    is subtracted.
    The stats aof last rewrite time
    (aof_last_rewrite_time_sec;
    cinder 0.189.0), how long the
    last AOF rewrite took in whole
    seconds — always -1 in cinder,
    which has no AOF rewrite, so
    none has ever finished (in Redis
    -1 stands until the first
    rewrite completes; a SAVE or
    BGSAVE is a snapshot, not a
    rewrite, and does not move it)
    — is persistence state, not a
    statistic, so the reset leaves it
    standing; named as standing only
    when reported cleanly — absent on
    cinder 0.188.0 and older,
    malformed or below -1 omitted,
    never an invented zero, and -1
    named as -1, not clamped; the
    INFO probe changes nothing, so
    nothing is subtracted.
    The stats aof current rewrite
    time (aof_current_rewrite_time_sec;
    cinder 0.190.0), how long the
    in-flight AOF rewrite has been
    running in whole seconds —
    always -1 in cinder, which has
    no AOF rewrite, so none is ever
    in flight (in Redis -1 stands
    when no rewrite is running; a
    SAVE or BGSAVE is a snapshot,
    not a rewrite, and does not
    move it) — is persistence state,
    not a statistic, so the reset
    leaves it standing; named as
    standing only when reported
    cleanly — absent on cinder
    0.189.0 and older, malformed or
    below -1 omitted, never an
    invented zero, and -1 named as
    -1, not clamped; the INFO probe
    changes nothing, so nothing is
    subtracted.
    The stats aof last bgrewrite
    status (aof_last_bgrewrite_status;
    cinder 0.191.0), whether the
    last AOF rewrite succeeded —
    always ok in cinder, which has
    no AOF rewrite, so none has
    ever run, let alone failed (in
    Redis ok stands until a rewrite
    fails, when it reads err; a
    SAVE or BGSAVE is a snapshot,
    not a rewrite, and does not
    move it) — is persistence state,
    not a statistic, so the reset
    leaves it standing; named as
    standing only when reported
    cleanly as ok or err — absent
    on cinder 0.190.0 and older or
    malformed omitted, never an
    invented status, and named
    exactly as reported; the INFO
    probe changes nothing, so
    nothing is subtracted.
    None of it is a safe no-op; any of it is
    caution, not risky: no key changes, the slow log and
    latency samples keep their own RESETs and stand, but
    the counters and histograms are gone for good, nothing
    being persisted. The probe is a snapshot: commands
    can land between the audit and the run."""
    info = client.command("INFO") or ""
    fields = {}
    for line in info.splitlines():
        if ":" in line and not line.startswith("#"):
            key, _sep, value = line.partition(":")
            fields[key.strip()] = value.strip()
    def counter(name):
        try:
            return int(fields.get(name, "0"))
        except ValueError:
            return 0
    probe_commands = 2 if getattr(
        client, "password", None) else 1
    commands = max(
        0, counter("total_commands_processed")
        - probe_commands)
    jobs = counter("threadpool_jobs_completed")
    flushes = counter("aof_flushes_completed")
    hits = counter("keyspace_hits")
    misses = counter("keyspace_misses")
    expired = counter("expired_keys")
    evicted = counter("evicted_keys")
    # The INFO probe's own connection and bytes, subtracted
    # like its command count: one connection received, its
    # request (and any AUTH ahead of it) in, and only the
    # AUTH reply out — the INFO reply is not written yet
    # when its counters are composed.
    password = getattr(client, "password", None)
    probe_input = len(encode_command("INFO"))
    probe_output = 0
    if password:
        probe_input += len(encode_command(
            "AUTH", getattr(client, "user", None) or "default",
            password))
        probe_output = len("+OK\r\n")
    connections = max(
        0, counter("total_connections_received") - 1)
    net_input = max(
        0, counter("total_net_input_bytes") - probe_input)
    net_output = max(
        0, counter("total_net_output_bytes") - probe_output)
    # Stats read/write events held before the audit, from
    # the same probe (cinder 0.162.0, live-verified):
    # total_reads_processed / total_writes_processed,
    # zeroed by the reset. Named only when reported
    # cleanly — absent (0.161.0 and older) or malformed
    # gets no invented zero. The probe's own INFO request
    # read is counted and its reply write is not; an AUTH
    # ahead of it adds one read and one write.
    stats_reads = None
    stats_writes = None
    if "total_reads_processed" in fields:
        try:
            stats_reads = max(
                0, int(fields["total_reads_processed"])
                - (2 if password else 1))
        except ValueError:
            stats_reads = None
    if "total_writes_processed" in fields:
        try:
            stats_writes = max(
                0, int(fields["total_writes_processed"])
                - (1 if password else 0))
        except ValueError:
            stats_writes = None
    # Stats replication-sync counters held before the
    # audit, from the same probe (cinder 0.163.0,
    # live-verified): sync_full / sync_partial_ok /
    # sync_partial_err, zeroed by the reset. Named
    # only when reported cleanly — absent (0.162.0
    # and older) or malformed gets no invented zero.
    # The probe serves no sync, so no subtraction.
    sync_counts = {}
    for field in ("sync_full", "sync_partial_ok",
                  "sync_partial_err"):
        if field in fields:
            try:
                sync_counts[field] = max(
                    0, int(fields[field]))
            except ValueError:
                pass
    # Stats error-reply counter held before the
    # audit, from the same probe (cinder 0.164.0,
    # live-verified): total_error_replies, zeroed
    # by the reset. Named only when reported
    # cleanly — absent (0.163.0 and older) or
    # malformed gets no invented zero. The INFO
    # probe succeeds, so no subtraction.
    error_replies = None
    if "total_error_replies" in fields:
        try:
            error_replies = max(
                0, int(fields["total_error_replies"]))
        except ValueError:
            error_replies = None
    # Stats instantaneous ops rate from the same
    # probe (cinder 0.165.0, live-verified):
    # instantaneous_ops_per_sec, its sample window
    # cleared by the reset. Named only when
    # reported cleanly — absent (0.164.0 and older)
    # or malformed gets no invented zero. The INFO
    # probe is one counted command in the rate's
    # endpoint, so no subtraction.
    ops_rate = None
    if "instantaneous_ops_per_sec" in fields:
        try:
            ops_rate = max(
                0, int(fields["instantaneous_ops_per_sec"]))
        except ValueError:
            ops_rate = None
    # Stats instantaneous input/output kbps from the
    # same probe (cinder 0.166.0, live-verified):
    # instantaneous_input_kbps /
    # instantaneous_output_kbps, two-decimal floats
    # off the same sample window, cleared by the
    # reset. Named only when reported cleanly —
    # absent (0.165.0 and older), malformed or
    # non-finite gets no invented zero. The probe's
    # request bytes are in the input endpoint and
    # its unwritten reply not in the output one, so
    # no subtraction.
    kbps_rates = {}
    for field in ("instantaneous_input_kbps",
                  "instantaneous_output_kbps"):
        if field in fields and "_" not in fields[field]:
            try:
                rate = float(fields[field])
            except ValueError:
                continue
            if rate == rate and abs(rate) != float("inf"):
                kbps_rates[field] = max(0.0, rate)
    # Stats eventloop cycles held before the audit,
    # from the same probe (cinder 0.167.0,
    # live-verified): eventloop_cycles, turns of the
    # epoll loop, zeroed by the reset. Named only
    # when reported cleanly — absent (0.166.0 and
    # older) or malformed gets no invented zero. The
    # probe's own connection is the accept turn plus
    # the turn that delivered its INFO request (an
    # AUTH ahead of it one more turn), subtracted
    # like its read event.
    eventloop_cycles = None
    if "eventloop_cycles" in fields:
        try:
            eventloop_cycles = max(
                0, int(fields["eventloop_cycles"])
                - (3 if password else 2))
        except ValueError:
            eventloop_cycles = None
    # Stats eventloop duration held before the audit,
    # from the same probe (cinder 0.168.0,
    # live-verified): eventloop_duration_sum, the
    # processing time of completed cycles in
    # microseconds, zeroed by the reset. Named only
    # when reported cleanly — absent (0.167.0 and
    # older) or malformed gets no invented zero.
    # Named as reported: the probe's INFO cycle is
    # still in progress and not in the sum; only
    # its accept turn has closed into it.
    eventloop_duration = None
    if "eventloop_duration_sum" in fields:
        try:
            eventloop_duration = max(
                0, int(fields["eventloop_duration_sum"]))
        except ValueError:
            eventloop_duration = None
    # Stats eventloop command duration held before
    # the audit, from the same probe (cinder
    # 0.169.0, live-verified):
    # eventloop_duration_cmd_sum, the
    # command-execution share of the loop's
    # processing time in microseconds, zeroed by
    # the reset. Named only when reported cleanly
    # — absent (0.168.0 and older) or malformed
    # gets no invented zero. Named exactly as
    # reported: the probe's INFO lands in the sum
    # only after its reply is composed, and an
    # AUTH ahead of it adds nothing.
    eventloop_cmd_duration = None
    if "eventloop_duration_cmd_sum" in fields:
        try:
            eventloop_cmd_duration = max(
                0, int(
                    fields["eventloop_duration_cmd_sum"]))
        except ValueError:
            eventloop_cmd_duration = None
    # Stats instantaneous eventloop cycle rate
    # from the same probe (cinder 0.170.0,
    # live-verified):
    # instantaneous_eventloop_cycles_per_sec, its
    # sample ring cleared by the reset. Named only
    # when reported cleanly — absent (0.169.0 and
    # older) or malformed gets no invented zero.
    # Named exactly as reported: the probe's own
    # cycles are in the rate's endpoint, so no
    # subtraction.
    eventloop_cycles_rate = None
    if "instantaneous_eventloop_cycles_per_sec" \
            in fields:
        try:
            eventloop_cycles_rate = max(
                0, int(fields[
                    "instantaneous_eventloop_"
                    "cycles_per_sec"]))
        except ValueError:
            eventloop_cycles_rate = None
    # Stats instantaneous eventloop duration
    # average from the same probe (cinder 0.171.0,
    # live-verified):
    # instantaneous_eventloop_duration_usec, read
    # off the same sample ring the reset clears.
    # Named only when reported cleanly — absent
    # (0.170.0 and older) or malformed gets no
    # invented zero; named exactly as reported.
    eventloop_duration_avg = None
    if "instantaneous_eventloop_duration_usec" \
            in fields:
        try:
            eventloop_duration_avg = max(
                0, int(fields[
                    "instantaneous_eventloop_"
                    "duration_usec"]))
        except ValueError:
            eventloop_duration_avg = None
    # Stats unexpected error-reply counter from
    # the same probe (cinder 0.174.0,
    # live-verified): unexpected_error_replies,
    # the subset of total_error_replies streamed
    # from a primary, zeroed
    # by the reset. Named only when reported
    # cleanly — absent (0.173.0 and older) or
    # malformed gets no invented zero. The INFO
    # probe succeeds, so no subtraction.
    unexpected_error_replies = None
    if "unexpected_error_replies" in fields:
        try:
            unexpected_error_replies = max(
                0, int(fields[
                    "unexpected_error_replies"]))
        except ValueError:
            unexpected_error_replies = None
    # Stats dump payload sanitization counter
    # from the same probe (cinder 0.175.0,
    # live-verified): dump_payload_sanitizations,
    # client RESTORE payloads put through deep
    # whole-payload validation, zeroed by the
    # reset. Named only when
    # reported cleanly — absent (0.174.0 and
    # older) or malformed gets no invented
    # zero. The INFO probe restores nothing, so
    # no subtraction.
    dump_payload_sanitizations = None
    if "dump_payload_sanitizations" in fields:
        try:
            dump_payload_sanitizations = max(
                0, int(fields[
                    "dump_payload_sanitizations"]))
        except ValueError:
            dump_payload_sanitizations = None
    # Stats replication network byte counters
    # from the same probe (cinder 0.176.0,
    # live-verified): total_net_repl_input_bytes
    # / total_net_repl_output_bytes, the
    # replication share of the server net byte
    # counters, zeroed by the
    # reset. Named only when reported cleanly
    # — absent (0.175.0 and older) or malformed
    # gets no invented zero. The INFO probe is
    # a normal client, so no subtraction.
    repl_input_bytes = None
    if "total_net_repl_input_bytes" in fields:
        try:
            repl_input_bytes = max(
                0, int(fields[
                    "total_net_repl_input_bytes"]))
        except ValueError:
            repl_input_bytes = None
    repl_output_bytes = None
    if "total_net_repl_output_bytes" in fields:
        try:
            repl_output_bytes = max(
                0, int(fields[
                    "total_net_repl_output_bytes"]))
        except ValueError:
            repl_output_bytes = None
    # Stats instantaneous replication kbps rates
    # from the same probe (cinder 0.177.0,
    # live-verified): instantaneous_input_repl_kbps
    # / instantaneous_output_repl_kbps, the
    # replication counters' two-decimal rates off
    # the same sample window, last in stats and
    # cleared by the reset. Named only when
    # reported cleanly — absent (0.176.0 and
    # older), malformed or non-finite gets no
    # invented zero. The INFO probe is a normal
    # client, so no subtraction.
    repl_kbps_rates = {}
    for field in ("instantaneous_input_repl_kbps",
                  "instantaneous_output_repl_kbps"):
        if field in fields and "_" not in fields[field]:
            try:
                rate = float(fields[field])
            except ValueError:
                continue
            if rate == rate and abs(rate) != float("inf"):
                repl_kbps_rates[field] = max(0.0, rate)
    # Stats concurrent connections peak from the
    # same probe (cinder 0.178.0, live-verified):
    # concurrent_connections_peak, the
    # high-water mark of connected_clients, last
    # in stats. The reset does not zero it; it
    # resets it to the connected-client count at
    # the reset, so it is named apart from the
    # zeroed statistics below, only when
    # reported cleanly — absent (0.177.0 and
    # older) or malformed gets no invented zero.
    # The INFO probe is a normal client and may
    # have raised the peak itself, so it is
    # named exactly as reported.
    concurrent_peak = None
    if "concurrent_connections_peak" in fields:
        try:
            concurrent_peak = max(
                0, int(fields[
                    "concurrent_connections_peak"]))
        except ValueError:
            concurrent_peak = None
    # Stats completed snapshot saves from the
    # same probe (cinder 0.179.0, live-verified):
    # rdb_saves, last in stats after the peak —
    # a SAVE that wrote dump.rdb or a BGSAVE
    # whose worker landed it; a failed or
    # refused save and a snapshot received over
    # the replication link count nothing. Zeroed
    # by the reset (last-save state stands),
    # named only when reported cleanly — absent
    # (0.178.0 and older) or malformed gets no
    # invented zero. The INFO probe saves
    # nothing, so nothing is subtracted.
    rdb_saves = None
    if "rdb_saves" in fields:
        try:
            rdb_saves = max(
                0, int(fields["rdb_saves"]))
        except ValueError:
            rdb_saves = None
    # Stats changes since last save from the
    # same probe (cinder 0.180.0,
    # live-verified):
    # rdb_changes_since_last_save, last in
    # stats after rdb_saves — mutating
    # commands propagated since the last
    # snapshot that landed. Persistence
    # state, not a statistic: the reset
    # leaves it standing (only a landed
    # SAVE/BGSAVE clears it), so it is named
    # apart from the zeroed statistics
    # below, only when reported cleanly —
    # absent (0.179.0 and older) or
    # malformed gets no invented zero. The
    # INFO probe mutates nothing, so no
    # subtraction.
    rdb_changes = None
    if "rdb_changes_since_last_save" in fields:
        try:
            rdb_changes = max(0, int(fields[
                "rdb_changes_since_last_save"]))
        except ValueError:
            rdb_changes = None
    # Stats last bgsave time from the same
    # probe (cinder 0.181.0, live-verified):
    # rdb_last_bgsave_time_sec, last in
    # stats after rdb_changes_since_last_save
    # — how long the last BGSAVE took in
    # whole seconds, -1 until one finishes
    # in this process (a SAVE does not move
    # it; a BGSAVE that finishes either way
    # records its duration). Persistence
    # state, not a statistic: the reset
    # leaves it standing, so it is named
    # apart from the zeroed statistics
    # below, only when reported cleanly —
    # absent (0.180.0 and older), malformed
    # or below -1 gets no invented zero,
    # and -1 is named as -1, never clamped
    # to 0. The INFO probe saves nothing,
    # so no subtraction.
    rdb_last_bgsave_time = None
    if "rdb_last_bgsave_time_sec" in fields:
        try:
            rdb_last_bgsave_time = int(fields[
                "rdb_last_bgsave_time_sec"])
            if rdb_last_bgsave_time < -1:
                rdb_last_bgsave_time = None
        except ValueError:
            rdb_last_bgsave_time = None
    # Stats current bgsave time from the
    # same probe (cinder 0.182.0):
    # rdb_current_bgsave_time_sec, last in
    # stats after rdb_last_bgsave_time_sec
    # — how long the BGSAVE now in
    # progress has been running in whole
    # seconds, -1 when none is in progress
    # (0 through its first second; a SAVE
    # does not start it; a finished BGSAVE,
    # landed or failed, returns it to -1).
    # Persistence state, not a statistic:
    # the reset leaves it standing and an
    # in-flight clock keeps running through
    # it, so it is named apart from the
    # zeroed statistics below, only when
    # reported cleanly — absent (0.181.0
    # and older), malformed or below -1
    # gets no invented zero, and -1 is
    # named as -1, never clamped to 0. The
    # INFO probe saves nothing, so no
    # subtraction; named exactly as
    # reported, since the clock ticks on.
    rdb_current_bgsave_time = None
    if "rdb_current_bgsave_time_sec" in fields:
        try:
            rdb_current_bgsave_time = int(fields[
                "rdb_current_bgsave_time_sec"])
            if rdb_current_bgsave_time < -1:
                rdb_current_bgsave_time = None
        except ValueError:
            rdb_current_bgsave_time = None
    # Stats last cow size from the same
    # probe (cinder 0.183.0):
    # rdb_last_cow_size, last in stats
    # after rdb_current_bgsave_time_sec
    # — the byte size of the last
    # BGSAVE's serialized snapshot
    # buffer, cinder's copy-on-write
    # counterpart since it does not fork
    # (exactly the landed dump.rdb size),
    # 0 until a BGSAVE finishes in this
    # process (a SAVE does not move it; a
    # BGSAVE finishing either way installs
    # its buffer's size). Persistence
    # state, not a statistic: the reset
    # leaves it standing, so it is named
    # apart from the zeroed statistics
    # below, only when reported cleanly
    # — absent (0.182.0 and older),
    # malformed or negative gets no
    # invented zero. The INFO probe saves
    # nothing, so no subtraction.
    rdb_last_cow_size = None
    if "rdb_last_cow_size" in fields:
        try:
            rdb_last_cow_size = int(fields[
                "rdb_last_cow_size"])
            if rdb_last_cow_size < 0:
                rdb_last_cow_size = None
        except ValueError:
            rdb_last_cow_size = None
    # Stats last load keys expired from
    # the same probe (cinder 0.184.0):
    # rdb_last_load_keys_expired, last in
    # stats after rdb_last_cow_size —
    # how many keys the snapshot load at
    # startup dropped as already expired
    # (their TTL had passed while the
    # snapshot sat on disk, or a hash
    # left with no field once its
    # fields' expiries had all passed),
    # 0 when there was no snapshot to
    # load, set once by that load and
    # never moved again in this process
    # (a SAVE or BGSAVE is not a load).
    # Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics below,
    # only when reported cleanly —
    # absent (0.183.0 and older),
    # malformed or negative gets no
    # invented zero. The INFO probe
    # loads nothing, so no subtraction.
    rdb_last_load_keys_expired = None
    if "rdb_last_load_keys_expired" in fields:
        try:
            rdb_last_load_keys_expired = int(
                fields[
                    "rdb_last_load_keys_expired"])
            if rdb_last_load_keys_expired < 0:
                rdb_last_load_keys_expired = None
        except ValueError:
            rdb_last_load_keys_expired = None
    # Stats last load keys loaded from
    # the same probe (cinder 0.185.0):
    # rdb_last_load_keys_loaded, last in
    # stats after
    # rdb_last_load_keys_expired — how
    # many keys that same startup
    # snapshot load actually restored
    # (a key dropped as already expired
    # counts in rdb_last_load_keys_expired,
    # never here; on a malformed snapshot
    # it is the keys restored before the
    # bad record), 0 when there was no
    # snapshot to load, set once by that
    # load and never moved again in this
    # process (a SAVE or BGSAVE is not a
    # load, and neither is the AOF replay
    # that follows it). Persistence
    # state, not a statistic: the reset
    # leaves it standing, so it is named
    # apart from the zeroed statistics
    # below, only when reported cleanly
    # — absent (0.184.0 and older),
    # malformed or negative gets no
    # invented zero. The INFO probe
    # loads nothing, so no subtraction.
    rdb_last_load_keys_loaded = None
    if "rdb_last_load_keys_loaded" in fields:
        try:
            rdb_last_load_keys_loaded = int(
                fields[
                    "rdb_last_load_keys_loaded"])
            if rdb_last_load_keys_loaded < 0:
                rdb_last_load_keys_loaded = None
        except ValueError:
            rdb_last_load_keys_loaded = None
    # Stats aof enabled from the same
    # probe (cinder 0.186.0):
    # aof_enabled, last in stats after
    # rdb_last_load_keys_loaded —
    # whether the append-only file is
    # on, always 1 in cinder (the AOF
    # is opened at startup, CONFIG GET
    # appendonly answers yes and CONFIG
    # SET appendonly is refused, so
    # nothing turns it off).
    # Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics below,
    # only when reported cleanly as 0
    # or 1 — absent (0.185.0 and
    # older), malformed or out of
    # range gets no invented zero.
    aof_enabled = None
    if "aof_enabled" in fields:
        try:
            aof_enabled = int(
                fields["aof_enabled"])
            if aof_enabled not in (0, 1):
                aof_enabled = None
        except ValueError:
            aof_enabled = None
    # Stats aof rewrite in progress
    # from the same probe (cinder
    # 0.187.0): aof_rewrite_in_progress,
    # last in stats after aof_enabled —
    # whether an AOF rewrite is
    # running, always 0 in cinder (it
    # has no AOF rewrite, no
    # BGREWRITEAOF; the AOF is only
    # appended to and replayed, so
    # none is ever in flight,
    # SAVE/BGSAVE included).
    # Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics below,
    # only when reported cleanly as 0
    # or 1 — absent (0.186.0 and
    # older), malformed or out of
    # range gets no invented zero.
    aof_rewrite_in_progress = None
    if "aof_rewrite_in_progress" in fields:
        try:
            aof_rewrite_in_progress = int(
                fields["aof_rewrite_in_progress"])
            if aof_rewrite_in_progress not in (0, 1):
                aof_rewrite_in_progress = None
        except ValueError:
            aof_rewrite_in_progress = None
    # Stats aof rewrite scheduled
    # from the same probe (cinder
    # 0.188.0): aof_rewrite_scheduled,
    # last in stats after
    # aof_rewrite_in_progress —
    # whether an AOF rewrite is
    # scheduled to run, always 0 in
    # cinder (it has no AOF rewrite to
    # schedule; SAVE/BGSAVE schedule
    # none either).
    # Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics below,
    # only when reported cleanly as 0
    # or 1 — absent (0.187.0 and
    # older), malformed or out of
    # range gets no invented zero.
    aof_rewrite_scheduled = None
    if "aof_rewrite_scheduled" in fields:
        try:
            aof_rewrite_scheduled = int(
                fields["aof_rewrite_scheduled"])
            if aof_rewrite_scheduled not in (0, 1):
                aof_rewrite_scheduled = None
        except ValueError:
            aof_rewrite_scheduled = None
    # Stats aof last rewrite time
    # from the same probe (cinder
    # 0.189.0): aof_last_rewrite_time_sec,
    # last in stats after
    # aof_rewrite_scheduled — how
    # long the last AOF rewrite took
    # in whole seconds, always -1 in
    # cinder (it has no AOF rewrite,
    # so none has ever finished;
    # SAVE/BGSAVE are snapshots, not
    # rewrites, and do not move it).
    # Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics below,
    # only when reported cleanly —
    # absent (0.188.0 and older),
    # malformed or below -1 gets no
    # invented zero, and -1 is named
    # as -1, never clamped to 0.
    aof_last_rewrite_time = None
    if "aof_last_rewrite_time_sec" in fields:
        try:
            aof_last_rewrite_time = int(
                fields["aof_last_rewrite_time_sec"])
            if aof_last_rewrite_time < -1:
                aof_last_rewrite_time = None
        except ValueError:
            aof_last_rewrite_time = None
    # Stats aof current rewrite time
    # from the same probe (cinder
    # 0.190.0):
    # aof_current_rewrite_time_sec,
    # last in stats after
    # aof_last_rewrite_time_sec — how
    # long the in-flight AOF rewrite
    # has been running in whole
    # seconds, always -1 in cinder
    # (it has no AOF rewrite, so none
    # is ever in flight; SAVE/BGSAVE
    # are snapshots, not rewrites, and
    # do not move it). Persistence
    # state, not a statistic: the
    # reset leaves it standing, so it
    # is named apart from the zeroed
    # statistics below, only when
    # reported cleanly — absent
    # (0.189.0 and older), malformed
    # or below -1 gets no invented
    # zero, and -1 is named as -1,
    # never clamped to 0.
    aof_current_rewrite_time = None
    if "aof_current_rewrite_time_sec" in fields:
        try:
            aof_current_rewrite_time = int(
                fields[
                    "aof_current_rewrite_time_sec"])
            if aof_current_rewrite_time < -1:
                aof_current_rewrite_time = None
        except ValueError:
            aof_current_rewrite_time = None
    # Stats aof last bgrewrite status
    # from the same probe (cinder
    # 0.191.0):
    # aof_last_bgrewrite_status, last
    # in stats after
    # aof_current_rewrite_time_sec —
    # whether the last AOF rewrite
    # succeeded, always ok in cinder
    # (it has no AOF rewrite, so none
    # has ever run, let alone failed;
    # in Redis ok stands until a
    # rewrite fails, when it reads
    # err; SAVE/BGSAVE are snapshots,
    # not rewrites, and do not move
    # it). Persistence state, not a
    # statistic: the reset leaves it
    # standing, so it is named apart
    # from the zeroed statistics
    # below, only when reported
    # cleanly as ok or err — absent
    # (0.190.0 and older) or malformed
    # gets no invented status, and it
    # is named exactly as reported.
    aof_last_bgrewrite_status = None
    if fields.get(
            "aof_last_bgrewrite_status") in (
            "ok", "err"):
        aof_last_bgrewrite_status = fields[
            "aof_last_bgrewrite_status"]
    stats_part = ""
    if (stats_reads is not None
            or stats_writes is not None
            or sync_counts
            or error_replies is not None
            or ops_rate is not None
            or kbps_rates
            or eventloop_cycles is not None
            or eventloop_duration is not None
            or eventloop_cmd_duration is not None
            or eventloop_cycles_rate is not None
            or eventloop_duration_avg is not None
            or unexpected_error_replies is not None
            or dump_payload_sanitizations
            is not None
            or repl_input_bytes is not None
            or repl_output_bytes is not None
            or repl_kbps_rates
            or rdb_saves is not None):
        bits = []
        if ops_rate is not None:
            bits.append(
                "%d instantaneous ops per sec" % ops_rate)
        if "instantaneous_input_kbps" in kbps_rates:
            bits.append(
                "%.2f instantaneous input kbps"
                % kbps_rates["instantaneous_input_kbps"])
        if "instantaneous_output_kbps" in kbps_rates:
            bits.append(
                "%.2f instantaneous output kbps"
                % kbps_rates["instantaneous_output_kbps"])
        if "sync_full" in sync_counts:
            bits.append("%d full sync%s" % (
                sync_counts["sync_full"],
                "" if sync_counts["sync_full"] == 1
                else "s"))
        if "sync_partial_ok" in sync_counts:
            bits.append("%d partial resync%s ok" % (
                sync_counts["sync_partial_ok"],
                "" if sync_counts["sync_partial_ok"] == 1
                else "s"))
        if "sync_partial_err" in sync_counts:
            bits.append("%d partial resync%s refused" % (
                sync_counts["sync_partial_err"],
                "" if sync_counts["sync_partial_err"] == 1
                else "s"))
        if error_replies is not None:
            bits.append("%d error repl%s" % (
                error_replies,
                "y" if error_replies == 1 else "ies"))
        if stats_reads is not None:
            bits.append("%d read event%s" % (
                stats_reads,
                "" if stats_reads == 1 else "s"))
        if stats_writes is not None:
            bits.append("%d write event%s" % (
                stats_writes,
                "" if stats_writes == 1 else "s"))
        if eventloop_cycles is not None:
            bits.append("%d eventloop cycle%s" % (
                eventloop_cycles,
                "" if eventloop_cycles == 1 else "s"))
        if eventloop_duration is not None:
            bits.append(
                "%d usec of eventloop processing"
                % eventloop_duration)
        if eventloop_cmd_duration is not None:
            bits.append(
                "%d usec of eventloop command "
                "processing" % eventloop_cmd_duration)
        if eventloop_cycles_rate is not None:
            bits.append(
                "%d instantaneous eventloop cycles "
                "per sec" % eventloop_cycles_rate)
        if eventloop_duration_avg is not None:
            bits.append(
                "%d usec instantaneous eventloop "
                "duration" % eventloop_duration_avg)
        if unexpected_error_replies is not None:
            bits.append(
                "%d unexpected error repl%s" % (
                    unexpected_error_replies,
                    "y" if unexpected_error_replies == 1
                    else "ies"))
        if dump_payload_sanitizations is not None:
            bits.append(
                "%d dump payload sanitization%s" % (
                    dump_payload_sanitizations,
                    "" if dump_payload_sanitizations == 1
                    else "s"))
        if repl_input_bytes is not None:
            bits.append(
                "%d replication input byte%s" % (
                    repl_input_bytes,
                    "" if repl_input_bytes == 1
                    else "s"))
        if repl_output_bytes is not None:
            bits.append(
                "%d replication output byte%s" % (
                    repl_output_bytes,
                    "" if repl_output_bytes == 1
                    else "s"))
        if "instantaneous_input_repl_kbps" \
                in repl_kbps_rates:
            bits.append(
                "%.2f instantaneous replication "
                "input kbps"
                % repl_kbps_rates[
                    "instantaneous_input_repl_kbps"])
        if "instantaneous_output_repl_kbps" \
                in repl_kbps_rates:
            bits.append(
                "%.2f instantaneous replication "
                "output kbps"
                % repl_kbps_rates[
                    "instantaneous_output_repl_kbps"])
        if rdb_saves is not None:
            bits.append(
                "%d completed snapshot save%s" % (
                    rdb_saves,
                    "" if rdb_saves == 1 else "s"))
        stats_part = ", " + (
            ", ".join(bits[:-1])
            + (" and " if len(bits) > 1 else "")
            + bits[-1])
    # Commandstats held before the audit, from the INFO
    # probe's own reply: cmdstat_<command>:calls=<n>,...
    # lines, the probe's own INFO not among them (the
    # recorder runs after dispatch, cinder 0.147.0).
    stat_commands = 0
    stat_calls = 0
    stat_failed = 0
    stat_rejected = 0
    stat_rejected_seen = False
    for key, value in fields.items():
        if not key.startswith("cmdstat_"):
            continue
        calls = 0
        failed = 0
        rejected = 0
        rejected_seen = False
        for pair in value.split(","):
            name, _sep, raw = pair.partition("=")
            if name.strip() in ("calls", "failed_calls",
                                "rejected_calls"):
                try:
                    count = int(raw)
                except ValueError:
                    count = 0
                if name.strip() == "calls":
                    calls = count
                elif name.strip() == "failed_calls":
                    failed = count
                else:
                    rejected = count
                    rejected_seen = True
        if calls or rejected:
            stat_commands += 1
            stat_calls += calls
            stat_failed += failed
            stat_rejected += rejected
            stat_rejected_seen = (stat_rejected_seen
                                  or rejected_seen)
    # Errorstats held before the audit, from the same
    # probe: errorstat_<CODE>:count=<n> lines (0.148.0);
    # the succeeding probes add none of their own.
    error_codes = 0
    error_count = 0
    for key, value in fields.items():
        if not key.startswith("errorstat_"):
            continue
        for pair in value.split(","):
            name, _sep, raw = pair.partition("=")
            if name.strip() == "count":
                try:
                    count = int(raw)
                except ValueError:
                    count = 0
                if count:
                    error_codes += 1
                    error_count += count
    # Latencystats held before the audit, from the same
    # probe: latency_percentiles_usec_<command> lines
    # (0.151.0), one per command with recorded latency;
    # absent on an older cinder, never an invented zero.
    latency_commands = sum(
        1 for key in fields
        if key.startswith("latency_percentiles_usec_"))
    # Clients state held before the audit, from the same
    # probe (cinder 0.153.0; tracking_clients 0.154.0,
    # watching_clients 0.155.0, total_watching_keys
    # 0.156.0, total_blocking_keys 0.157.0,
    # total_blocking_keys_on_nokey 0.158.0,
    # clients_in_timeout_table 0.159.0,
    # client_recent_max_input_buffer 0.160.0,
    # client_recent_max_output_buffer 0.161.0):
    # connected/blocked/tracking/watching normal
    # clients, the total keys they watch and are
    # blocked on (and the subset of those on missing
    # keys), how many blocked clients sit in the
    # timeout table, the biggest pending input
    # buffer (qbuf) and the biggest pending output
    # buffer (obl) among current clients, state the reset
    # does not zero. The probe's own connection is one of
    # the connected; it is not blocked, tracking or
    # watching. Absent or malformed fields (older cinder)
    # name nothing for that field — never an invented
    # zero; each is named only when reported cleanly.
    clients_part = ""
    if ("connected_clients" in fields
            and "blocked_clients" in fields):
        try:
            connected = int(fields["connected_clients"])
            blocked = int(fields["blocked_clients"])
        except ValueError:
            connected = blocked = -1
        tracking_part = ""
        for field, one, many in (
                ("tracking_clients", "tracking", "tracking"),
                ("watching_clients", "watching", "watching"),
                ("total_watching_keys", "watching key",
                 "watching keys"),
                ("total_blocking_keys", "blocking key",
                 "blocking keys"),
                ("total_blocking_keys_on_nokey",
                 "blocking key on a missing key",
                 "blocking keys on missing keys"),
                ("clients_in_timeout_table",
                 "client in timeout table",
                 "clients in timeout table"),
                ("client_recent_max_input_buffer",
                 "byte recent max input buffer",
                 "bytes recent max input buffer"),
                ("client_recent_max_output_buffer",
                 "byte recent max output buffer",
                 "bytes recent max output buffer")):
            if field in fields:
                try:
                    count = int(fields[field])
                except ValueError:
                    count = -1
                if count >= 0:
                    tracking_part += ", %d %s" % (
                        count, one if count == 1 else many)
        if connected >= 0 and blocked >= 0:
            clients_part = (
                "; INFO clients state stands (resetstat "
                "does not zero it): %d connected "
                "client%s, %d blocked%s, this audit's own "
                "probe connection excluded "
                "from the connected count"
                % (max(0, connected - 1),
                   "" if max(0, connected - 1) == 1 else "s",
                   blocked, tracking_part))
    # Stats tracking totals held before the audit,
    # from the same probe (tracking_total_keys /
    # tracking_total_items cinder 0.172.0,
    # tracking_total_prefixes 0.173.0, both
    # live-verified): the CLIENT TRACKING table's
    # size, live state the reset does not zero, as
    # with tracking_clients. Named as standing only
    # when reported cleanly — absent
    # (tracking_total_prefixes on 0.172.0, the
    # keys/items pair on 0.171.0 and older) or
    # malformed gets no invented zero. The probe
    # neither tracks nor broadcasts, so no
    # subtraction.
    tracking_totals_part = ""
    tracking_bits = []
    for field, one, many in (
            ("tracking_total_keys",
             "tracking total key",
             "tracking total keys"),
            ("tracking_total_items",
             "tracking total item",
             "tracking total items"),
            ("tracking_total_prefixes",
             "tracking total prefix",
             "tracking total prefixes")):
        if field in fields:
            try:
                count = int(fields[field])
            except ValueError:
                count = -1
            if count >= 0:
                tracking_bits.append("%d %s" % (
                    count, one if count == 1 else many))
    if tracking_bits:
        tracking_totals_part = (
            "; INFO stats tracking state stands "
            "(resetstat does not zero it): "
            + ", ".join(tracking_bits))
    rdb_changes_part = ""
    if rdb_changes is not None:
        rdb_changes_part = (
            "; INFO stats rdb changes since "
            "last save stand (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): %d change%s "
            "since the last snapshot that "
            "landed" % (
                rdb_changes,
                "" if rdb_changes == 1 else "s"))
    rdb_last_bgsave_part = ""
    if rdb_last_bgsave_time is not None:
        if rdb_last_bgsave_time == -1:
            held = ("-1 (no BGSAVE has "
                    "finished in this process)")
        else:
            held = ("%d second%s for the last "
                    "BGSAVE that finished" % (
                        rdb_last_bgsave_time,
                        "" if rdb_last_bgsave_time == 1
                        else "s"))
        rdb_last_bgsave_part = (
            "; INFO stats rdb last bgsave time "
            "stands (resetstat does not zero "
            "it; persistence state, not a "
            "statistic): " + held)
    rdb_current_bgsave_part = ""
    if rdb_current_bgsave_time is not None:
        if rdb_current_bgsave_time == -1:
            held = ("-1 (no BGSAVE is in "
                    "progress)")
        else:
            held = ("%d second%s elapsed on "
                    "the BGSAVE in progress" % (
                        rdb_current_bgsave_time,
                        "" if rdb_current_bgsave_time == 1
                        else "s"))
        rdb_current_bgsave_part = (
            "; INFO stats rdb current bgsave "
            "time stands (resetstat does not "
            "zero it; persistence state, not "
            "a statistic): " + held)
    rdb_last_cow_part = ""
    if rdb_last_cow_size is not None:
        held = ("%d byte%s (the last "
                "BGSAVE's serialized snapshot "
                "buffer)" % (
                    rdb_last_cow_size,
                    "" if rdb_last_cow_size == 1
                    else "s"))
        rdb_last_cow_part = (
            "; INFO stats rdb last cow size "
            "stands (resetstat does not zero "
            "it; persistence state, not a "
            "statistic): " + held)
    rdb_last_load_expired_part = ""
    if rdb_last_load_keys_expired is not None:
        held = ("%d key%s dropped as "
                "already expired by the "
                "startup snapshot load" % (
                    rdb_last_load_keys_expired,
                    "" if
                    rdb_last_load_keys_expired == 1
                    else "s"))
        rdb_last_load_expired_part = (
            "; INFO stats rdb last load keys "
            "expired stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    rdb_last_load_loaded_part = ""
    if rdb_last_load_keys_loaded is not None:
        held = ("%d key%s restored by the "
                "startup snapshot load" % (
                    rdb_last_load_keys_loaded,
                    "" if
                    rdb_last_load_keys_loaded == 1
                    else "s"))
        rdb_last_load_loaded_part = (
            "; INFO stats rdb last load keys "
            "loaded stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    aof_enabled_part = ""
    if aof_enabled is not None:
        held = ("%d (append-only file %s)"
                % (aof_enabled,
                   "on" if aof_enabled else "off"))
        aof_enabled_part = (
            "; INFO stats aof enabled "
            "stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    aof_rewrite_in_progress_part = ""
    if aof_rewrite_in_progress is not None:
        held = ("%d (%s)"
                % (aof_rewrite_in_progress,
                   "AOF rewrite running"
                   if aof_rewrite_in_progress
                   else "no AOF rewrite running"))
        aof_rewrite_in_progress_part = (
            "; INFO stats aof rewrite in "
            "progress stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    aof_rewrite_scheduled_part = ""
    if aof_rewrite_scheduled is not None:
        held = ("%d (%s)"
                % (aof_rewrite_scheduled,
                   "AOF rewrite scheduled"
                   if aof_rewrite_scheduled
                   else "no AOF rewrite scheduled"))
        aof_rewrite_scheduled_part = (
            "; INFO stats aof rewrite "
            "scheduled stands (resetstat "
            "does not zero it; persistence "
            "state, not a statistic): " + held)
    aof_last_rewrite_time_part = ""
    if aof_last_rewrite_time is not None:
        if aof_last_rewrite_time == -1:
            held = ("-1 (no AOF rewrite has "
                    "finished in this process)")
        else:
            held = ("%d second%s for the last "
                    "AOF rewrite that finished" % (
                        aof_last_rewrite_time,
                        "" if aof_last_rewrite_time == 1
                        else "s"))
        aof_last_rewrite_time_part = (
            "; INFO stats aof last rewrite "
            "time stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    aof_current_rewrite_time_part = ""
    if aof_current_rewrite_time is not None:
        if aof_current_rewrite_time == -1:
            held = ("-1 (no AOF rewrite is "
                    "running in this process)")
        else:
            held = ("%d second%s for the AOF "
                    "rewrite now running" % (
                        aof_current_rewrite_time,
                        "" if
                        aof_current_rewrite_time == 1
                        else "s"))
        aof_current_rewrite_time_part = (
            "; INFO stats aof current rewrite "
            "time stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    aof_last_bgrewrite_status_part = ""
    if aof_last_bgrewrite_status is not None:
        if aof_last_bgrewrite_status == "ok":
            held = ("ok (no AOF rewrite has "
                    "failed in this process)")
        else:
            held = ("err (the last AOF rewrite "
                    "failed)")
        aof_last_bgrewrite_status_part = (
            "; INFO stats aof last bgrewrite "
            "status stands (resetstat does "
            "not zero it; persistence state, "
            "not a statistic): " + held)
    concurrent_peak_part = ""
    if concurrent_peak is not None:
        concurrent_peak_part = (
            "; INFO stats concurrent connections "
            "peak resets to the connected-client "
            "count at the reset, not zeroed: %d "
            "(this audit's own probe connection "
            "is a normal client and may have "
            "raised it)" % concurrent_peak)
    histogram = client.command("LATENCY", "HISTOGRAM") or []
    hist_commands = 0
    hist_calls = 0
    for i in range(0, len(histogram) - 1, 2):
        entry = histogram[i + 1] or []
        calls = 0
        for j in range(0, len(entry) - 1, 2):
            if entry[j] == "calls":
                calls = entry[j + 1]
        if str(histogram[i]).lower() == "info":
            calls = max(0, calls - 1)
        if calls:
            hist_commands += 1
            hist_calls += calls
    if not (commands or jobs or flushes or hist_calls
            or stat_calls or stat_rejected or error_count
            or latency_commands
            or hits or misses or expired or evicted
            or connections or net_input or net_output
            or stats_reads or stats_writes
            or any(sync_counts.values())
            or error_replies or ops_rate
            or any(kbps_rates.values())
            or eventloop_cycles
            or eventloop_duration
            or eventloop_cmd_duration
            or eventloop_cycles_rate
            or eventloop_duration_avg
            or unexpected_error_replies
            or dump_payload_sanitizations
            or repl_input_bytes
            or repl_output_bytes
            or rdb_saves):
        return "safe", (
            "kv_config_resetstat — no-op, no statistics "
            "are held now beyond this audit's own probes")
    rejected_part = (", %d rejected" % stat_rejected
                     if stat_rejected_seen else "")
    return "caution", ((
        "kv_config_resetstat — zeroes the statistics held "
        "now for good (nothing is persisted): %d commands "
        "processed, latency histograms for %d command%s "
        "(%d call%s), commandstats for %d command%s "
        "(%d call%s, %d failed" + rejected_part
        + "), errorstats for %d error code%s "
        "(%d error%s), latencystats for %d command%s, "
        "%d finished thread-pool job%s and "
        "%d completed AOF sync%s, %d keyspace hit%s, "
        "%d keyspace miss%s, %d expired key%s, "
        "%d evicted key%s, %d connection%s received, "
        "%d network input byte%s and "
        "%d network output byte%s" + stats_part
        + ", this audit's own probes "
        "excluded; no key changes, and the slow log and "
        "latency samples stand (they have their own "
        "RESETs)" + clients_part
        + tracking_totals_part
        + concurrent_peak_part
        + rdb_changes_part
        + rdb_last_bgsave_part
        + rdb_current_bgsave_part
        + rdb_last_cow_part
        + rdb_last_load_expired_part
        + rdb_last_load_loaded_part
        + aof_enabled_part
        + aof_rewrite_in_progress_part
        + aof_rewrite_scheduled_part
        + aof_last_rewrite_time_part
        + aof_current_rewrite_time_part
        + aof_last_bgrewrite_status_part)
        % (commands, hist_commands,
           "" if hist_commands == 1 else "s", hist_calls,
           "" if hist_calls == 1 else "s", stat_commands,
           "" if stat_commands == 1 else "s", stat_calls,
           "" if stat_calls == 1 else "s", stat_failed,
           error_codes,
           "" if error_codes == 1 else "s", error_count,
           "" if error_count == 1 else "s",
           latency_commands,
           "" if latency_commands == 1 else "s", jobs,
           "" if jobs == 1 else "s", flushes,
           "" if flushes == 1 else "s", hits,
           "" if hits == 1 else "s", misses,
           "" if misses == 1 else "es", expired,
           "" if expired == 1 else "s", evicted,
           "" if evicted == 1 else "s", connections,
           "" if connections == 1 else "s", net_input,
           "" if net_input == 1 else "s", net_output,
           "" if net_output == 1 else "s"))


def _audit_slowlog_reset(client, op):
    """Audit one kv_slowlog_reset op: it drops the slow
    log's entries, so the live length is probed read-only
    with SLOWLOG LEN — the audit never sends the RESET it
    judges. An empty log is a safe no-op; dropping entries
    is caution, not risky: no key changes and the ids keep
    increasing, but the diagnostic history is gone for
    good, nothing being persisted. The probe is a
    snapshot: entries can arrive between the audit and
    the run."""
    held = client.command("SLOWLOG", "LEN")
    if not held:
        return "safe", (
            "kv_slowlog_reset — no-op, the slow log is "
            "already empty")
    return "caution", (
        "kv_slowlog_reset — drops the %d slow log "
        "entr%s held now for good (nothing is persisted); "
        "no key changes and entry ids keep increasing"
        % (held, "y" if held == 1 else "ies"))


def _audit_latency_reset(client, op):
    """Audit one kv_latency_reset op: it drops latency
    samples, so the live samples are probed read-only with
    LATENCY LATEST (and HISTORY per targeted event for the
    count) — the audit never sends the RESET it judges. A
    malformed events list is risky would-fail, as in the
    config audit. No samples in the targeted events is a
    safe no-op (an event that sampled before still counts
    in cinder's answer, but nothing is dropped); dropping
    samples is caution, not risky: no key changes and the
    threshold is untouched, but the diagnostic history is
    gone for good, nothing being persisted. Unknown names
    count for nothing and a repeated name counts each time
    in the answer while dropping once, both said plainly.
    The probe is a snapshot: samples can arrive between
    the audit and the run."""
    try:
        events = _latency_reset_args(op)
    except ValueError as exc:
        return "risky", (
            "kv_latency_reset — would fail: %s (drops "
            "nothing)" % exc)
    latest = client.command("LATENCY", "LATEST") or []
    held = {row[0].lower(): row[0] for row in latest}
    if events:
        targeted = []
        unknown = []
        for event in events:
            if event.lower() in held:
                if event.lower() not in targeted:
                    targeted.append(event.lower())
            elif event not in unknown:
                unknown.append(event)
    else:
        targeted = list(held)
        unknown = []
    if not targeted:
        if events and unknown:
            return "safe", (
                "kv_latency_reset — no-op, no samples "
                "held for %s (cinder measures only "
                "'command', and an unknown event counts "
                "for nothing)"
                % ", ".join(repr(name) for name in unknown))
        return "safe", (
            "kv_latency_reset — no-op, no latency "
            "samples are held now")
    samples = 0
    for event in targeted:
        samples += len(
            client.command("LATENCY", "HISTORY", event)
            or [])
    names = ", ".join(repr(held[event])
                      for event in targeted)
    line = (
        "kv_latency_reset — drops the %d latency "
        "sample%s held now for %s for good (nothing is "
        "persisted); no key changes and the "
        "latency-monitor-threshold and the "
        "kv_latency_histogram counts are untouched "
        "(kv_config_resetstat clears those)"
        % (samples, "" if samples == 1 else "s", names))
    if unknown:
        line += ("; %s count%s for nothing"
                 % (", ".join(repr(name)
                              for name in unknown),
                    "s" if len(unknown) == 1 else ""))
    if events and len(events) != len(set(
            event.lower() for event in events)):
        line += ("; a repeated name counts each time in "
                 "cinder's answer, though its samples "
                 "drop once")
    return "caution", line


def _audit_write_op(client, op):
    """Audit one write op from a write plan against the live
    keyspace. Returns (verdict, line) where verdict is "safe",
    "caution", or "risky", and line is the one-line rendering for
    the prompt text. Raises ValueError when the op is not a write
    op at all, is missing its key, or has a malformed argument, so
    the caller can report it as not audited instead of guessing.
    The op's value is never printed: values can be large or hold
    secrets, and the audit is about the key, not its new value.
    Verdicts: "risky" destroys data that is hard to get back or
    would fail outright — a FLUSHDB or FLUSHALL on a non-empty
    database (it deletes every key; cinder has only one
    database, so the twins are the same wipe), or one with a bad
    mode, which would fail and flush nothing, overwriting or
    deleting a key that never expires, overwriting or deleting a large key, a SET, MSET,
    SETEX or GETSET that would replace a list, set, or hash with a
    string, a GETDEL on a container, an INCR or DECR on
    a non-integer or a container, a HINCRBY on a non-integer field
    or a container, a HINCRBYFLOAT on a non-float field or a
    container, a HSETNX on a container, a SADD, HSET, ZADD,
    HDEL, SREM, ZREM, ZINCRBY, LPUSH, RPUSH, LPOP or RPOP on a
    container, an APPEND or SETRANGE on a
    container, a SETRANGE with a negative offset, a SETBIT on a
    container or with an offset out of range, a BITOP on a
    container source or destination, a BITFIELD on a container or
    with a bad offset or a bad value, a GETEX or ZPOP
    on a container, an LSET or LINSERT
    on a container, an LSET on a missing key or with an index out
    of range, an LPUSHX or RPUSHX on a container, an LTRIM that
    would delete a never-expiring or large list outright, an XTRIM
    that would delete a never-expiring or large stream outright, an
    LMOVE out of a container, into a container, or that would
    delete a never-expiring source by taking its only element,
    a RENAME that would overwrite a destination that never expires,
    is large, or is a container,
    a ZPOP that would drain a never-expiring or large
    sorted set, an HDEL, SREM or ZREM that would remove every
    field or member of a never-expiring or large container, an
    LPOP or RPOP that would drain a never-expiring or
    large list, a PFMERGE that would discard a never-expiring
    destination's registers, an XADD with a MAXLEN that would trim
    entries off a never-expiring stream, or a MAXLEN 0 that would
    delete a stream outright, an XREADGROUP on a missing key or a
    missing group, an XGROUP CREATE on a missing key or a group
    that already exists, an XACK on a missing key or group, or an
    XCLAIM on a missing key or group, an XDEL that would delete
    every entry of a never-expiring stream, an XAUTOCLAIM on a
    missing key or group, or an EXPIRE,
    SETEX or GETEX with a bad timeout. "caution" changes
    something but the damage is bounded — an overwrite or delete
    of a key that expires soon anyway, a SET, MSET, SETNX, APPEND,
    SETRANGE or GETSET that creates a key with no expiry, a PFADD
    or PFMERGE that creates a HyperLogLog with no expiry, a SADD
    that creates a set with no expiry or adds members to one that
    never expires, an HSET that creates a hash with no expiry or
    adds fields to one that never expires, a ZADD that creates a
    sorted set with no expiry or moves members of one that never
    expires, a ZINCRBY that creates a sorted set with no expiry,
    adds a member to one that never expires, or moves a member's
    score in one that never expires, an LPUSH or RPUSH that
    creates a list with no expiry or adds elements to one that
    never expires, a PFMERGE that discards an expiring destination's registers or
    clears its expiry, an XADD that creates a stream with no
    expiry, appends to a stream that never expires, or trims
    entries off a stream that expires soon, an XREADGROUP that
    delivers new entries into a group's pending list, an XGROUP
    CREATE that creates a group on a stream that never expires or
    a new stream with no expiry, an XACK whose pending list is
    wider than the audit can read, an XCLAIM that moves pending
    entries to another consumer on a stream that never expires, or
    whose pending list is wider than the audit can read, an XDEL
    that deletes entries of a stream that never expires, an
    XAUTOCLAIM that moves pending entries to another consumer on
    a stream that never expires, or whose pending list is wider
    than the audit can read, a HSETNX
    that creates a hash with no expiry or adds a field to a hash
    that never expires, a GETEX that gives a never-expiring key
    an expiry or removes one, a PERSIST that strips a key's
    expiry so it never expires, a ZPOP that takes some but not all
    members, an HDEL, SREM or ZREM that removes some but not all
    fields or members, an LPOP or RPOP that takes some but not
    all elements of a list, a ZREMRANGEBYSCORE, ZREMRANGEBYRANK or ZREMRANGEBYLEX that removes
    some but not all members, an LSET that replaces one element
    of a list, or an
    LINSERT that adds one element to a list, an LPUSHX or RPUSHX
    that adds elements to a list that never expires, an LTRIM
    that shortens a list that never expires or deletes a list
    that expires soon, an XTRIM that shortens a stream that never
    expires or deletes a stream that expires soon, a SETRANGE that
    overwrites part of a large
    string, or an LMOVE that moves one element out of a list with
    more to spare or empties a source that expires soon, a RENAME
    that renames a key that never expires or overwrites a
    destination that expires, a GEOADD
    that creates a geo set with no expiry or moves members of an
    existing one (NX never moves a member, so it only adds; XX
    never creates a key or adds a member, so it is a no-op on a
    missing key or when none of its members are already in the
    set). SETNX on
    a key that
    already exists writes nothing, so it is safe, and so is HSETNX
    on a field that already exists, an LSET that writes the value
    the element already holds, and an LINSERT whose pivot is not
    in the list. Everything else is "safe": creating an expiring key,
    INCR or DECR on a missing key, HINCRBY on a missing key or a
    missing field, HINCRBYFLOAT on a missing key or a missing
    field, an EXPIRE on an existing key, a GETEX that
    only reads a value, an HDEL, SREM, ZREM, LPOP, RPOP,
    LPUSHX, RPUSHX, or LTRIM on a missing key, an LMOVE out of a missing key or within one key, a
    RENAME out of a missing key or onto itself, a RENAMENX onto an
    existing destination, a
    SETRANGE that overwrites part of a string or writes an empty
    value, a SETBIT that flips one bit of a string or finds the
    bit already set, a BITFIELD that changes fields of a string
    in place or reads fields and changes nothing, a BITOP over missing sources with no
    destination to delete, or a no-op on a missing key.
    kv_mset has no single key — it writes several at once — so it
    is audited by _audit_mset instead of the single-key flow below.
    kv_lmove, kv_blmove, kv_rpoplpush, kv_brpoplpush and
    kv_smove have two keys — a
    source and a destination — so they are audited by
    _audit_lmove and
    _audit_smove instead. kv_rename and kv_renamenx
    have two keys too — a source and a destination — so they are
    audited by _audit_rename instead. kv_copy has two keys too —
    a source and a destination — so it is audited by _audit_copy
    instead. kv_unlink deletes several keys at once like kv_del,
    so a multi-key unlink is audited by _audit_unlink instead; a
    single-key unlink falls through to the single-key flow below,
    next to kv_del. kv_bitop writes a destination
    from several sources, so it is audited by _audit_bitop
    instead. kv_pfmerge writes a destination from several sources,
    so it is audited by _audit_pfmerge instead. kv_zunionstore,
    kv_zinterstore and kv_zdiffstore write a destination from
    several sources, so they are audited by _audit_zstore instead.
    kv_sdiffstore, kv_sinterstore and kv_sunionstore write a
    destination from several sets, so they are audited by
    _audit_setstore instead.
    """
    name = op.get("op")
    if name not in WRITE_SAFETY_WRITE_OPS:
        raise ValueError("not a write op: %s" % name)
    if name in ("kv_flushdb", "kv_flushall"):
        # A flush has no key at all — it deletes every key in
        # the (only) database — so it is audited on its own.
        return _audit_flush(client, op, name)
    if name == "kv_client_kill":
        # CLIENT KILL has no key either — it terminates
        # connections — so it is audited on its own, against
        # the live connection list.
        return _audit_client_kill(client, op)
    if name == "kv_client_pause":
        # CLIENT PAUSE has no key either — it suspends
        # command execution server-wide — so it is audited
        # on its own, against the live connection list.
        return _audit_client_pause(client, op)
    if name == "kv_client_unpause":
        # CLIENT UNPAUSE likewise: it only resumes held
        # commands, audited on its own.
        return _audit_client_unpause(client, op)
    if name == "kv_client_tracking":
        # CLIENT TRACKING has no key either — per-connection
        # caching state, with a redirect as its one outside
        # effect — so it is audited on its own, against the
        # live connection list.
        return _audit_client_tracking(client, op)
    if name == "kv_client_caching":
        return _audit_client_caching(client, op)
    if name == "kv_client_no_evict":
        return _audit_client_no_evict(client, op)
    if name == "kv_client_no_touch":
        return _audit_client_no_touch(client, op)
    if name == "kv_client_reply":
        # CLIENT REPLY has no key either — per-connection
        # reply suppression on the caller's own connection.
        return _audit_client_reply(client, op)
    if name == "kv_client_unblock":
        # CLIENT UNBLOCK ends another connection's blocking
        # command, audited against the live connection list.
        return _audit_client_unblock(client, op)
    if name == "kv_config_set":
        # CONFIG SET moves server-wide admin state, audited
        # against the live configuration (never printing a
        # password value).
        return _audit_config_set(client, op)
    if name == "kv_config_resetstat":
        # CONFIG RESETSTAT zeroes the cumulative
        # statistics, audited against the live INFO
        # counters and latency histograms.
        return _audit_config_resetstat(client, op)
    if name == "kv_slowlog_reset":
        # SLOWLOG RESET drops the slow log's entries,
        # audited against its live length.
        return _audit_slowlog_reset(client, op)
    if name == "kv_latency_reset":
        # LATENCY RESET drops latency samples, audited
        # against the live LATEST / HISTORY.
        return _audit_latency_reset(client, op)
    if name == "kv_mset":
        # MSET writes several keys at once and has no single key.
        return _audit_mset(client, op)
    if name == "kv_del" and op.get("keys") is not None:
        # A multi-key DEL deletes several keys at once, so it is
        # audited on its own; a single-key DEL falls through to
        # the single-key flow below.
        return _audit_del(client, op)
    if name in ("kv_lmove", "kv_blmove", "kv_rpoplpush",
                "kv_brpoplpush"):
        # LMOVE/BLMOVE/RPOPLPUSH/BRPOPLPUSH write two keys
        # at once — a source and
        # a destination — so they are audited on their own.
        return _audit_lmove(client, op, name)
    if name == "kv_smove":
        # SMOVE writes two keys at once — a source and a
        # destination — so it is audited on its own.
        return _audit_smove(client, op)
    if name in ("kv_zmpop", "kv_bzmpop",
                "kv_bzpopmin", "kv_bzpopmax"):
        # ZMPOP/BZMPOP/BZPOPMIN/BZPOPMAX pop from the first
        # non-empty sorted
        # set in a key list, so they are audited on their own.
        return _audit_zmpop(client, op, name)
    if name in ("kv_lmpop", "kv_blmpop", "kv_blpop", "kv_brpop"):
        # LMPOP/BLMPOP/BLPOP/BRPOP pop from the first
        # non-empty list in
        # a key list, so they are audited on their own.
        return _audit_lmpop(client, op, name)
    if name in ("kv_rename", "kv_renamenx"):
        # RENAME / RENAMENX move a value between two keys — a
        # source and a destination — so they are audited on their
        # own.
        return _audit_rename(client, op)
    if name == "kv_copy":
        # COPY duplicates a value between two keys — a source and
        # a destination — so it is audited on its own.
        return _audit_copy(client, op)
    if name == "kv_restore":
        # RESTORE recreates a value from a payload at one key,
        # overwriting it only with REPLACE, so it is audited on
        # its own.
        return _audit_restore(client, op)
    if name == "kv_migrate":
        # MIGRATE moves keys out to another instance, deleting
        # them here without COPY and overwriting the
        # destination with REPLACE, so it is audited on its
        # own; the destination is never probed.
        return _audit_migrate(client, op)
    if name == "kv_unlink" and op.get("keys") is not None:
        # A multi-key UNLINK deletes several keys at once, so it
        # is audited on its own; a single-key UNLINK falls
        # through to the single-key flow below.
        return _audit_unlink(client, op)
    if name == "kv_bitop":
        # BITOP writes a destination from several sources, so it
        # is audited on its own.
        return _audit_bitop(client, op)
    if name == "kv_pfmerge":
        # PFMERGE writes a destination from several sources, so it
        # is audited on its own.
        return _audit_pfmerge(client, op)
    if name in ("kv_georadius", "kv_georadiusbymember"):
        # GEORADIUS writes a destination from a source search, so
        # it is audited on its own — a plain search with no STORE
        # / STOREDIST is a read, and _audit_georadius says so.
        return _audit_georadius(client, op)
    if name == "kv_sort":
        # SORT writes a destination only with STORE, so it is
        # audited on its own — a plain sort is a read, and
        # _audit_sort says so.
        return _audit_sort(client, op)
    if name == "kv_geosearchstore":
        # GEOSEARCHSTORE always stores its hits at a destination,
        # so it is audited on its own too.
        return _audit_geosearchstore(client, op)
    if name in ("kv_zunionstore", "kv_zinterstore", "kv_zdiffstore"):
        # A sorted-set store writes a destination from several
        # sources, so it is audited on its own.
        return _audit_zstore(client, op)
    if name in ("kv_sdiffstore", "kv_sinterstore",
                "kv_sunionstore"):
        # An SDIFFSTORE / SINTERSTORE / SUNIONSTORE writes a
        # destination from several sets, so it is audited on its own.
        return _audit_setstore(client, op)
    if name == "kv_xreadgroup":
        # XREADGROUP reads several streams at once — a group and a
        # consumer per call, not one key — so it is audited on its
        # own.
        return _audit_xreadgroup(client, op)
    if name == "kv_xgroup_create":
        # XGROUP CREATE makes a group on one stream, and may
        # create the stream itself with MKSTREAM, so it is audited
        # on its own.
        return _audit_xgroup_create(client, op)
    if name == "kv_xack":
        # XACK drops entries from one group's pending list, so it
        # is audited on its own.
        return _audit_xack(client, op)
    if name == "kv_xclaim":
        # XCLAIM moves pending entries of one group's pending list
        # to another consumer, so it is audited on its own.
        return _audit_xclaim(client, op)
    if name == "kv_xdel":
        # XDEL deletes entries from one stream, so it is audited
        # on its own.
        return _audit_xdel(client, op)
    if name == "kv_xautoclaim":
        # XAUTOCLAIM sweeps one group's pending list, claiming
        # idle entries for another consumer and dropping deleted
        # ones, so it is audited on its own.
        return _audit_xautoclaim(client, op)
    if name == "kv_xgroup_setid":
        # XGROUP SETID moves one group's last-delivered ID, so it
        # is audited on its own.
        return _audit_xgroup_setid(client, op)
    if name == "kv_xgroup_destroy":
        # XGROUP DESTROY drops a whole group, so it is audited
        # on its own.
        return _audit_xgroup_destroy(client, op)
    if name == "kv_xgroup_delconsumer":
        # XGROUP DELCONSUMER drops one consumer and its pending
        # entries, so it is audited on its own.
        return _audit_xgroup_delconsumer(client, op)
    if name == "kv_xgroup_createconsumer":
        # XGROUP CREATECONSUMER creates a consumer on a group
        # before it ever reads, so it is audited on its own.
        return _audit_xgroup_createconsumer(client, op)
    key = op.get("key")
    if not key:
        raise ValueError("op is missing a key: %r" % (op,))
    if client.command("EXISTS", key) == 0:
        if name == "kv_set":
            nx, xx = _set_audit_flags(op)
            if xx:
                return "safe", (
                    "kv_set %r — no-op, xx only sets a key that "
                    "already exists" % key
                )
            ttl_arg = op.get("ex", op.get("px"))
            if ttl_arg is not None and not _is_int(ttl_arg):
                return "risky", (
                    "kv_set %r — would fail: bad TTL %r (not an integer)"
                    % (key, ttl_arg)
                )
            if op.get("ex") is not None or op.get("px") is not None:
                return "safe", (
                    "kv_set %r — creates a new key expiring in %s"
                    % (key, _format_ttl(int(op["ex"])) if op.get("ex") is not None
                       else "%dms" % int(op["px"]))
                )
            return "caution", (
                "kv_set %r — creates a new key with no expiry"
                % key
            )
        if name in ("kv_del", "kv_unlink"):
            return "safe", "%s %r — no-op, the key does not exist" % (name, key)
        if name == "kv_incr":
            by = op.get("by", 1)
            if not _is_int(by):
                raise ValueError("kv_incr by is not an integer: %r" % (by,))
            return "safe", (
                "kv_incr %r — creates a counter starting at %s"
                % (key, by)
            )
        if name == "kv_append":
            if not isinstance(op.get("value"), str):
                raise ValueError(
                    "kv_append value must be a string: %r"
                    % (op.get("value"),)
                )
            return "caution", (
                "kv_append %r — creates a new string key with no expiry"
                % key
            )
        if name == "kv_pfadd":
            _pfadd_audit_elements(op)
            return "caution", (
                "kv_pfadd %r — creates a new HyperLogLog with no "
                "expiry" % key
            )
        if name == "kv_sadd":
            _sadd_audit_members(op)
            return "caution", (
                "kv_sadd %r — creates a new set with no expiry" % key
            )
        if name in ("kv_hset", "kv_hmset"):
            _hset_audit_fields(op, name)
            return "caution", (
                "%s %r — creates a new hash with no expiry"
                % (name, key)
            )
        if name == "kv_zadd":
            _zadd_audit_members(op)
            nx, xx, _gt, _lt, _ch, _incr = _zadd_audit_options(op)
            if xx:
                # ZADD XX on a missing key adds nothing and
                # creates nothing: only members already in the
                # set are updated, and there is no set.
                return "safe", (
                    "kv_zadd %r — no-op, xx only updates members "
                    "already in the set and the key does not exist"
                    % key
                )
            return "caution", (
                "kv_zadd %r — creates a new sorted set with no "
                "expiry" % key
            )
        if name == "kv_geoadd":
            _geoadd_audit_members(op)
            nx, xx, _ch = _geoadd_audit_options(op)
            if xx:
                # GEOADD XX on a missing key adds nothing and
                # creates nothing: only members already in the
                # set are updated, and there is no set.
                return "safe", (
                    "kv_geoadd %r — no-op, xx only updates members "
                    "already in the set and the key does not exist"
                    % key
                )
            return "caution", (
                "kv_geoadd %r — creates a new geo sorted set with no "
                "expiry" % key
            )
        if name == "kv_xadd":
            # XADD on a missing key creates a stream — unless
            # MAXLEN 0 trims the entry at once, in which case
            # nothing persists and no key is left behind.
            _key, _id, _fields, maxlen, _approx, _ref = _xadd_args(op)
            if maxlen == 0:
                return "safe", (
                    "kv_xadd %r — no-op, MAXLEN 0 trims the entry "
                    "at once" % key
                )
            return "caution", (
                "kv_xadd %r — creates a new stream with no expiry"
                % key
            )
        if name in ("kv_decr", "kv_decrby"):
            if name == "kv_decrby" and "by" not in op:
                raise ValueError("kv_decrby is missing by: %r" % (op,))
            by = op.get("by", 1)
            if not _is_int(by):
                raise ValueError(
                    "%s by is not an integer: %r" % (name, by)
                )
            return "safe", (
                "%s %r — creates a counter starting at %d"
                % (name, key, -int(by))
            )
        if name == "kv_getex":
            ex, px, _persist = _getex_option(op)
            ttl_arg = ex if ex is not None else px
            if ttl_arg is not None and (
                not _is_int(ttl_arg) or int(ttl_arg) <= 0
            ):
                return "risky", (
                    "kv_getex %r — would fail: invalid expire time %r"
                    % (key, ttl_arg)
                )
            return "safe", (
                "kv_getex %r — no-op, the key does not exist" % key
            )
        if name == "kv_setnx":
            if not isinstance(op.get("value"), str):
                raise ValueError(
                    "kv_setnx value must be a string: %r"
                    % (op.get("value"),)
                )
            return "caution", (
                "kv_setnx %r — creates a new key with no expiry" % key
            )
        if name == "kv_setex":
            seconds = op.get("seconds")
            if seconds is None:
                raise ValueError("kv_setex is missing seconds: %r" % (op,))
            if not isinstance(op.get("value"), str):
                raise ValueError(
                    "kv_setex value must be a string: %r"
                    % (op.get("value"),)
                )
            if not _is_int(seconds) or int(seconds) <= 0:
                return "risky", (
                    "kv_setex %r — would fail: invalid expire time %r"
                    % (key, seconds)
                )
            return "safe", (
                "kv_setex %r — creates a new key expiring in %s"
                % (key, _format_ttl(int(seconds)))
            )
        if name == "kv_getset":
            if not isinstance(op.get("value"), str):
                raise ValueError(
                    "kv_getset value must be a string: %r"
                    % (op.get("value"),)
                )
            return "caution", (
                "kv_getset %r — creates a new key with no expiry" % key
            )
        if name == "kv_setrange":
            # SETRANGE on a missing key creates it zero-padded to
            # the offset, as in Redis — unless the value is empty,
            # which changes nothing and creates nothing.
            offset, value = _setrange_audit_args(op)
            if offset < 0:
                return "risky", (
                    "kv_setrange %r — would fail: offset is out of "
                    "range" % key
                )
            if value == "":
                return "safe", (
                    "kv_setrange %r — no-op, an empty value creates "
                    "nothing" % key
                )
            if offset > 0:
                return "caution", (
                    "kv_setrange %r — creates a new string key with "
                    "no expiry, zero-padded to offset %d"
                    % (key, offset)
                )
            return "caution", (
                "kv_setrange %r — creates a new string key with no "
                "expiry" % key
            )
        if name == "kv_setbit":
            # SETBIT on a missing key creates it zero-padded to
            # the byte holding the offset, as in Redis — even
            # when the bit being set is 0, the key comes into
            # being.
            offset, bit = _setbit_audit_args(op)
            if offset < 0 or offset > 4294967295:
                return "risky", (
                    "kv_setbit %r — would fail: offset is out of "
                    "range" % key
                )
            if bit not in (0, 1):
                return "risky", (
                    "kv_setbit %r — would fail: bit must be 0 or 1"
                    % key
                )
            return "caution", (
                "kv_setbit %r — creates a new string key with no "
                "expiry, zero-padded to %d byte(s)"
                % (key, offset // 8 + 1)
            )
        if name == "kv_bitfield":
            # BITFIELD on a missing key: a GET-only call reads 0
            # and creates nothing, as in Redis — any SET / INCRBY
            # creates the key zero-padded to the farthest field,
            # even one that then answers nil under OVERFLOW FAIL.
            parsed = _bitfield_audit_args(op)
            problem = _bitfield_audit_problem(parsed)
            if problem:
                return "risky", (
                    "kv_bitfield %r — would fail: %s" % (key, problem)
                )
            writes = [p for p in parsed if p[0] in ("set", "incrby")]
            if not writes:
                return "safe", (
                    "kv_bitfield %r — no-op, a GET-only call reads 0 "
                    "and creates nothing" % key
                )
            end = max(p[2] + p[1] for p in writes)
            return "caution", (
                "kv_bitfield %r — creates a new string key with no "
                "expiry, zero-padded to %d byte(s)"
                % (key, (end + 7) // 8)
            )
        if name == "kv_getdel":
            return "safe", (
                "kv_getdel %r — no-op, the key does not exist" % key
            )
        if name == "kv_hsetnx":
            if not isinstance(op.get("field"), str):
                raise ValueError(
                    "kv_hsetnx field must be a string: %r"
                    % (op.get("field"),)
                )
            if not isinstance(op.get("value"), str):
                raise ValueError(
                    "kv_hsetnx value must be a string: %r"
                    % (op.get("value"),)
                )
            return "caution", (
                "kv_hsetnx %r — creates a new hash with no expiry"
                % key
            )
        if name == "kv_hincrby":
            increment = _hincrby_audit_increment(op)
            if not isinstance(op.get("field"), str):
                raise ValueError(
                    "kv_hincrby field must be a string: %r"
                    % (op.get("field"),)
                )
            return "safe", (
                "kv_hincrby %r — creates a counter field starting at %d"
                % (key, int(increment))
            )
        if name == "kv_hincrbyfloat":
            increment = _hincrbyfloat_audit_increment(op)
            if not isinstance(op.get("field"), str):
                raise ValueError(
                    "kv_hincrbyfloat field must be a string: %r"
                    % (op.get("field"),)
                )
            return "safe", (
                "kv_hincrbyfloat %r — creates a float field starting "
                "at %r" % (key, increment)
            )
        if name in ("kv_zpopmin", "kv_zpopmax"):
            count = op.get("count", 1)
            if not _is_int(count) or int(count) < 1:
                raise ValueError(
                    "%s count is not a positive integer: %r" % (name, count)
                )
            return "safe", (
                "%s %r — no-op, the key does not exist" % (name, key)
            )
        if name == "kv_spop":
            # SPOP on a missing key answers nil for a bare call
            # and an empty list for a count call, and changes
            # nothing, as in Redis — but the arguments still have
            # to parse. A count of 0 pops nothing, and a negative
            # count is out of range in cinder.
            count = op.get("count")
            if count is not None and (not _is_int(count) or int(count) < 0):
                raise ValueError(
                    "kv_spop count is not a non-negative integer: %r"
                    % (count,)
                )
            return "safe", (
                "kv_spop %r — no-op, the key does not exist" % key
            )
        if name == "kv_zremrangebyscore":
            # A bad bound fails the audit instead of being
            # reported as a safe no-op on a missing key.
            _zremrangebyscore_audit_bounds(op)
            return "safe", (
                "kv_zremrangebyscore %r — no-op, the key does not exist"
                % key
            )
        if name == "kv_zremrangebyrank":
            _zremrangebyrank_audit_ranks(op)
            return "safe", (
                "kv_zremrangebyrank %r — no-op, the key does not exist"
                % key
            )
        if name == "kv_zremrangebylex":
            # A bad bound fails the audit instead of being
            # reported as a safe no-op on a missing key.
            _zremrangebylex_audit_bounds(op)
            return "safe", (
                "kv_zremrangebylex %r — no-op, the key does not exist"
                % key
            )
        if name == "kv_lset":
            # LSET on a missing key fails outright in cinder.
            _lset_audit_args(op)
            return "risky", (
                "kv_lset %r — would fail: no such key" % key
            )
        if name == "kv_linsert":
            # LINSERT on a missing key answers -1 and changes
            # nothing, as in Redis.
            _linsert_audit_args(op)
            return "safe", (
                "kv_linsert %r — no-op, the key does not exist" % key
            )
        if name in ("kv_lpushx", "kv_rpushx"):
            # LPUSHX/RPUSHX on a missing key answers 0 and never
            # creates the list, as in Redis.
            _lpushx_audit_elements(op)
            return "safe", (
                "%s %r — no-op, the key does not exist" % (name, key)
            )
        if name == "kv_hdel":
            # HDEL on a missing key answers 0 and changes
            # nothing, as in Redis — but the arguments still
            # have to parse.
            _hdel_audit_fields(op)
            return "safe", (
                "kv_hdel %r — no-op, the key does not exist" % key
            )
        if name == "kv_srem":
            # SREM on a missing key answers 0 and changes
            # nothing, as in Redis — but the arguments still
            # have to parse.
            _srem_audit_members(op)
            return "safe", (
                "kv_srem %r — no-op, the key does not exist" % key
            )
        if name == "kv_zrem":
            # ZREM on a missing key answers 0 and changes
            # nothing, as in Redis — but the arguments still
            # have to parse.
            _zrem_audit_members(op)
            return "safe", (
                "kv_zrem %r — no-op, the key does not exist" % key
            )
        if name in ("kv_lpop", "kv_rpop"):
            # LPOP/RPOP on a missing key answers nil and changes
            # nothing, as in Redis — but the count still has to
            # parse: a negative or over-cap count fails in the
            # tool, so the audit reports it as not audited.
            count = op.get("count")
            if count is not None and (
                    isinstance(count, bool)
                    or not isinstance(count, int)
                    or count < 0 or count > 1000):
                raise ValueError(
                    "%s count is not an integer between 0 and "
                    "1000: %r" % (name, count)
                )
            return "safe", (
                "%s %r — no-op, the key does not exist" % (name, key)
            )
        if name in ("kv_lpush", "kv_rpush"):
            # LPUSH/RPUSH on a missing key creates the list, as
            # in Redis — unlike LPUSHX/RPUSHX.
            _lpushx_audit_elements(op)
            return "caution", (
                "%s %r — creates a new list with no expiry"
                % (name, key)
            )
        if name == "kv_zincrby":
            # ZINCRBY on a missing key creates the sorted set
            # with the member at the increment as its score, as
            # in Redis — even an increment of 0 creates the
            # member, so there is no no-op here.
            _zincrby_audit_args(op)
            return "caution", (
                "kv_zincrby %r — creates a new sorted set with no "
                "expiry" % key
            )
        if name == "kv_ltrim":
            # LTRIM on a missing key answers OK and changes
            # nothing, as in Redis.
            _ltrim_audit_args(op)
            return "safe", (
                "kv_ltrim %r — no-op, the key does not exist" % key
            )
        if name == "kv_lrem":
            # LREM on a missing key answers 0 and changes
            # nothing, as in Redis — but the arguments still
            # have to parse.
            _lrem_audit_args(op)
            return "safe", (
                "kv_lrem %r — no-op, the key does not exist" % key
            )
        if name == "kv_xtrim":
            # XTRIM on a missing key answers 0 and changes
            # nothing, as in Redis.
            _xtrim_args(op)
            return "safe", (
                "kv_xtrim %r — no-op, the key does not exist" % key
            )
        if name in ("kv_hexpire", "kv_hpexpire", "kv_hexpireat",
                    "kv_hpexpireat", "kv_hpersist"):
            # A hash-field TTL op on a missing key answers -2 per
            # field and changes nothing, as in Redis — but the
            # arguments still have to parse.
            _hexpire_audit_args(op)
            return "safe", (
                "%s %r — no-op, the key does not exist" % (name, key)
            )
        if name in ("kv_pexpire", "kv_expireat", "kv_pexpireat"):
            # A key-level expire op on a missing key answers 0
            # and changes nothing, as in Redis — but the
            # arguments still have to parse.
            _expire_audit_args(op)
            return "safe", (
                "%s %r — no-op, the key does not exist" % (name, key)
            )
        if name == "kv_persist":
            # PERSIST on a missing key answers 0 and changes
            # nothing, as in Redis.
            return "safe", (
                "kv_persist %r — no-op, the key does not exist"
                % key
            )
        # kv_expire on a missing key.
        seconds = op.get("seconds")
        if seconds is None:
            raise ValueError("kv_expire is missing seconds: %r" % (op,))
        if not _is_int(seconds) or int(seconds) < 0:
            return "risky", (
                "kv_expire %r — would fail: invalid expire time %r"
                % (key, seconds)
            )
        condition = op.get("condition")
        if condition is not None:
            if not isinstance(condition, str) \
                    or condition.lower() not in ("nx", "xx", "gt", "lt"):
                raise ValueError(
                    "kv_expire condition must be one of nx, xx, gt, lt: %r"
                    % (condition,)
                )
        return "safe", "kv_expire %r — no-op, the key does not exist" % key
    ttl = client.command("TTL", key)
    if ttl == -2:
        return "safe", (
            "%s %r — no-op, the key expired while auditing"
            % (name, key)
        )
    try:
        kind, size_value, size, sample = _inspect_key(client, key)
    except ValueError:
        return "safe", (
            "%s %r — no-op, the key expired while auditing"
            % (name, key)
        )
    if ttl == -1:
        ttl_text = "no expiry"
    else:
        ttl_text = "expires in %s" % _format_ttl(ttl)
    large = (
        (kind == "string" and size_value >= HEALTH_BIG_STRING_BYTES)
        or (kind != "string" and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
    )
    if name == "kv_set":
        nx, xx = _set_audit_flags(op)
        if nx:
            return "safe", (
                "kv_set %r — no-op, nx only sets a key that does "
                "not exist yet" % key
            )
        ttl_arg = op.get("ex", op.get("px"))
        if ttl_arg is not None and not _is_int(ttl_arg):
            return "risky", (
                "kv_set %r — would fail: bad TTL %r (not an integer); "
                "the key is a %s of %s with %s"
                % (key, ttl_arg, kind, size, ttl_text)
            )
        flags = []
        if kind != "string":
            flags.append(
                "would replace a %s of %s with a string, destroying "
                "its contents" % (kind, size)
            )
        if ttl == -1:
            flags.append("overwrites a key that never expires")
        if large:
            flags.append("overwrites a large key (%s)" % size)
        if flags:
            if xx:
                flags.append("xx only, so the write goes ahead")
            return "risky", "kv_set %r — %s" % (key, "; ".join(flags))
        if xx:
            return "caution", (
                "kv_set %r — overwrites a %s of %s that %s (xx only)"
                % (key, kind, size, ttl_text)
            )
        return "caution", (
            "kv_set %r — overwrites a %s of %s that %s"
            % (key, kind, size, ttl_text)
        )
    if name in ("kv_del", "kv_unlink"):
        flags = []
        if ttl == -1:
            flags.append("deletes a key that never expires")
        if large:
            flags.append("deletes a large key (%s)" % size)
        if kind != "string":
            flags.append("deletes a %s of %s" % (kind, size))
        if flags:
            return "risky", "%s %r — %s" % (name, key, "; ".join(flags))
        return "caution", (
            "%s %r — deletes a %s of %s that %s"
            % (name, key, kind, size, ttl_text)
        )
    if name == "kv_incr":
        by = op.get("by", 1)
        if not _is_int(by):
            raise ValueError("kv_incr by is not an integer: %r" % (by,))
        if kind != "string":
            return "risky", (
                "kv_incr %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        if not _is_int(sample):
            return "risky", (
                "kv_incr %r — would fail: the current value is not "
                "an integer" % key
            )
        return "safe", (
            "kv_incr %r — increments a counter currently at %s"
            % (key, sample)
        )
    if name == "kv_append":
        if not isinstance(op.get("value"), str):
            raise ValueError(
                "kv_append value must be a string: %r" % (op.get("value"),)
            )
        if kind != "string":
            return "risky", (
                "kv_append %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        if large:
            return "caution", (
                "kv_append %r — appends to a large string of %s that %s"
                % (key, size, ttl_text)
            )
        return "safe", (
            "kv_append %r — appends to a string of %s that %s"
            % (key, size, ttl_text)
        )
    if name == "kv_pfadd":
        # PFADD grows the registers in place and never destroys
        # data, so a HyperLogLog's size is no risk on its own —
        # only a key that is not a HyperLogLog at all can fail.
        # The register blob reads back as a 16KB string, so the
        # `large` flag above does not apply here.
        elements = _pfadd_audit_elements(op)
        if kind != "string":
            return "risky", (
                "kv_pfadd %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        estimate = _hll_estimate(client, key)
        if estimate is None:
            return "risky", (
                "kv_pfadd %r — would fail with WRONGTYPE: the key is "
                "a plain string, not a HyperLogLog" % key
            )
        return "safe", (
            "kv_pfadd %r — adds %d element(s) to a HyperLogLog "
            "currently counting %d distinct element(s) that %s"
            % (key, len(elements), estimate, ttl_text)
        )
    if name == "kv_sadd":
        # SADD only grows a set: members already in it change
        # nothing, and new members only add — the set's size is
        # no risk on its own, since nothing is removed. A
        # SISMEMBER probe per member tells which are new; the
        # op's own member list bounds the probes.
        members = _sadd_audit_members(op)
        if kind != "set":
            return "risky", (
                "kv_sadd %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        present = set()
        for member in members:
            if client.command("SISMEMBER", key, member) == 1:
                present.add(member)
        new = len(set(members) - present)
        if new == 0:
            return "safe", (
                "kv_sadd %r — no-op, every member is already in the "
                "set" % key
            )
        if ttl == -1:
            return "caution", (
                "kv_sadd %r — adds %d new member(s) to a set of %s "
                "that never expires" % (key, new, size)
            )
        return "safe", (
            "kv_sadd %r — adds %d new member(s) to a set of %s that "
            "%s" % (key, new, size, ttl_text)
        )
    if name == "kv_srem":
        # SREM only shrinks a set: members not in it change
        # nothing, and removing the last member deletes the key
        # outright. A SISMEMBER probe per member tells which
        # are present; the op's own member list bounds the
        # probes.
        members = _srem_audit_members(op)
        if kind != "set":
            return "risky", (
                "kv_srem %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        present = set()
        for member in members:
            if client.command("SISMEMBER", key, member) == 1:
                present.add(member)
        removed = len(set(members) & present)
        if removed == 0:
            return "safe", (
                "kv_srem %r — no-op, none of the members are in the "
                "set" % key
            )
        if removed >= size_value:
            # Removing every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every member, deleting a set that "
                    "never expires"
                )
            if large:
                flags.append(
                    "removes every member of a large set (%s)" % size
                )
            if flags:
                return "risky", "kv_srem %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_srem %r — removes every member of a set of %s "
                "that %s" % (key, size, ttl_text)
            )
        return "caution", (
            "kv_srem %r — removes %d of %d members"
            % (key, removed, size_value)
        )
    if name in ("kv_hset", "kv_hmset"):
        # HSET/HMSET add new fields and overwrite the ones already
        # there: new fields only grow the hash, while an
        # overwritten field loses its old value — bounded damage,
        # since the hash itself survives. An HMGET probe,
        # chunked at 1000, tells which fields are new.
        fields = _hset_audit_fields(op, name)
        if kind != "hash":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        names = list(fields)
        current = []
        for i in range(0, len(names), 1000):
            current += client.command("HMGET", key, *names[i:i + 1000]) or []
        new = sum(1 for value in current if value is None)
        updated = len(names) - new
        if new == 0:
            if ttl == -1:
                return "caution", (
                    "%s %r — updates %d field(s) of a hash that "
                    "never expires" % (name, key, updated)
                )
            return "safe", (
                "%s %r — updates %d field(s) of a hash of %s "
                "that %s" % (name, key, updated, size, ttl_text)
            )
        if updated:
            what = ("adds %d new field(s) and updates %d field(s)"
                    % (new, updated))
        else:
            what = "adds %d new field(s)" % new
        if ttl == -1:
            return "caution", (
                "%s %r — %s in a hash that never expires"
                % (name, key, what)
            )
        return "safe", (
            "%s %r — %s in a hash of %s that %s"
            % (name, key, what, size, ttl_text)
        )
    if name == "kv_hdel":
        # HDEL only shrinks a hash: fields not in it change
        # nothing, and removing the last field deletes the key
        # outright. An HMGET probe, chunked at 1000, tells
        # which fields are present.
        fields = _hdel_audit_fields(op)
        if kind != "hash":
            return "risky", (
                "kv_hdel %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        names = list(set(fields))
        current = []
        for i in range(0, len(names), 1000):
            current += client.command("HMGET", key, *names[i:i + 1000]) or []
        removed = sum(1 for value in current if value is not None)
        if removed == 0:
            return "safe", (
                "kv_hdel %r — no-op, none of the fields are in the "
                "hash" % key
            )
        if removed >= size_value:
            # Removing every field deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every field, deleting a hash that "
                    "never expires"
                )
            if large:
                flags.append(
                    "removes every field of a large hash (%s)" % size
                )
            if flags:
                return "risky", "kv_hdel %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_hdel %r — removes every field of a hash of %s "
                "that %s" % (key, size, ttl_text)
            )
        return "caution", (
            "kv_hdel %r — removes %d of %d fields"
            % (key, removed, size_value)
        )
    if name == "kv_zadd":
        # ZADD adds new members and moves the ones already
        # there to new scores: a member re-added at the same
        # score changes nothing. A ZMSCORE probe, chunked at
        # 1000, tells which members exist and at what score, so
        # each member is judged against the flags — NX only
        # adds, XX only updates, GT only moves a score up, LT
        # only down, INCR adds the increment to the current
        # score. CH only changes what the reply counts, not
        # what is written. The set's size is no risk on its
        # own, since nothing is removed.
        members = _zadd_audit_members(op)
        nx, xx, gt, lt, _ch, incr = _zadd_audit_options(op)
        if kind != "zset":
            return "risky", (
                "kv_zadd %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        names = list(members)
        current = []
        for i in range(0, len(names), 1000):
            current += client.command(
                "ZMSCORE", key, *names[i:i + 1000]) or []
        new = 0
        moved = 0
        for member, score in zip(names, current):
            given = float(members[member])
            if score is None:
                if not xx:
                    new += 1
                continue
            held = float(score)
            if nx:
                continue
            if incr:
                if given != 0:
                    moved += 1
            elif gt:
                if given > held:
                    moved += 1
            elif lt:
                if given < held:
                    moved += 1
            elif given != held:
                moved += 1
        if new == 0 and moved == 0:
            if xx and not any(
                    score is not None for score in current):
                return "safe", (
                    "kv_zadd %r — no-op, xx only updates members "
                    "already in the set and none of the %d are"
                    % (key, len(names))
                )
            if nx:
                return "safe", (
                    "kv_zadd %r — no-op, nx only adds new members "
                    "and all %d are already in the set"
                    % (key, len(names))
                )
            return "safe", (
                "kv_zadd %r — no-op, no member's score would change"
                % key
            )
        if new and moved:
            what = ("adds %d new member(s) and moves %d member(s) to "
                    "new scores" % (new, moved))
        elif new:
            what = "adds %d new member(s)" % new
        else:
            what = "moves %d member(s) to new scores" % moved
        if ttl == -1:
            return "caution", (
                "kv_zadd %r — %s in a sorted set of %s that never "
                "expires" % (key, what, size)
            )
        return "safe", (
            "kv_zadd %r — %s in a sorted set of %s that %s"
            % (key, what, size, ttl_text)
        )
    if name == "kv_zrem":
        # ZREM only shrinks a sorted set: members not in it
        # change nothing, and removing the last member deletes
        # the key outright. A ZMSCORE probe, chunked at 1000,
        # tells which members are present.
        members = _zrem_audit_members(op)
        if kind != "zset":
            return "risky", (
                "kv_zrem %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        names = list(set(members))
        current = []
        for i in range(0, len(names), 1000):
            current += client.command(
                "ZMSCORE", key, *names[i:i + 1000]) or []
        removed = sum(1 for score in current if score is not None)
        if removed == 0:
            return "safe", (
                "kv_zrem %r — no-op, none of the members are in the "
                "sorted set" % key
            )
        if removed >= size_value:
            # Removing every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every member, deleting a sorted set "
                    "that never expires"
                )
            if large:
                flags.append(
                    "removes every member of a large sorted set (%s)"
                    % size
                )
            if flags:
                return "risky", "kv_zrem %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_zrem %r — removes every member of a sorted set "
                "of %s that %s" % (key, size, ttl_text)
            )
        return "caution", (
            "kv_zrem %r — removes %d of %d members"
            % (key, removed, size_value)
        )
    if name == "kv_zincrby":
        # ZINCRBY adds the increment to one member's score, or
        # creates the member at the increment when it is not
        # already there — even an increment of 0 creates it, as
        # cinder does live. An increment of 0 on a member that
        # is already there changes nothing. A ZSCORE probe
        # tells which case it is.
        increment, member = _zincrby_audit_args(op)
        if kind != "zset":
            return "risky", (
                "kv_zincrby %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        score = client.command("ZSCORE", key, member)
        if score is None:
            if ttl == -1:
                return "caution", (
                    "kv_zincrby %r — adds 1 new member(s) in a "
                    "sorted set of %s that never expires"
                    % (key, size)
                )
            return "safe", (
                "kv_zincrby %r — adds 1 new member(s) in a sorted "
                "set of %s that %s" % (key, size, ttl_text)
            )
        if increment == 0:
            return "safe", (
                "kv_zincrby %r — no-op, an increment of 0 leaves "
                "the score unchanged" % key
            )
        if ttl == -1:
            return "caution", (
                "kv_zincrby %r — moves 1 member(s) to a new score "
                "in a sorted set of %s that never expires"
                % (key, size)
            )
        return "safe", (
            "kv_zincrby %r — moves 1 member(s) to a new score in "
            "a sorted set of %s that %s" % (key, size, ttl_text)
        )
    if name == "kv_geoadd":
        # GEOADD adds members to a sorted set of geohash scores
        # and moves any member it re-adds to new coordinates, so
        # the members it would move are the risk: their stored
        # positions are overwritten, while new members only grow
        # the set. NX never moves a member, so an NX op only adds;
        # XX never adds one, so an XX op only moves the members
        # already in the set — and is a no-op when none of them
        # are. CH only changes what the reply counts, not what is
        # written. A ZMSCORE probe, chunked at 1000, tells which
        # members already exist — the set's size is no risk on its
        # own, since nothing is removed.
        members = _geoadd_audit_members(op)
        nx, xx, _ch = _geoadd_audit_options(op)
        if kind != "zset":
            return "risky", (
                "kv_geoadd %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        existing = 0
        for i in range(0, len(members), 1000):
            scores = client.command(
                "ZMSCORE", key, *members[i:i + 1000]
            ) or []
            existing += sum(
                1 for score in scores if score is not None
            )
        new = len(members) - existing
        if xx:
            if not existing:
                return "safe", (
                    "kv_geoadd %r — no-op, xx only updates members "
                    "already in the set and none of the %d are"
                    % (key, len(members))
                )
            return "caution", (
                "kv_geoadd %r — updates %d existing member(s) to new "
                "coordinates (xx adds no new members) in a geo set "
                "of %s that %s"
                % (key, existing, size, ttl_text)
            )
        if nx:
            if not new:
                return "safe", (
                    "kv_geoadd %r — no-op, nx only adds new members "
                    "and all %d are already in the set"
                    % (key, len(members))
                )
            return "safe", (
                "kv_geoadd %r — adds %d new member(s) (nx leaves the "
                "%d existing member(s) alone) to a geo set of %s "
                "that %s"
                % (key, new, existing, size, ttl_text)
            )
        if existing:
            return "caution", (
                "kv_geoadd %r — moves %d existing member(s) to new "
                "coordinates and adds %d new member(s) in a geo set "
                "of %s that %s"
                % (key, existing, new, size, ttl_text)
            )
        return "safe", (
            "kv_geoadd %r — adds %d new member(s) to a geo set of "
            "%s that %s"
            % (key, len(members), size, ttl_text)
        )
    if name == "kv_xadd":
        # XADD only appends, so it never destroys an entry on its
        # own — but MAXLEN trims the oldest entries, and MAXLEN 0
        # trims the whole stream at once, deleting the key. A
        # stream that never expires also grows without bound, so
        # appending to one is caution, not safe. The audit cannot
        # see the stream's top ID without reading the whole
        # stream, so an ID at or below the top still fails at
        # runtime; only the ID's shape is validated here.
        _key, _id, _fields, maxlen, _approx, ref = _xadd_args(op)
        if kind != "stream":
            return "risky", (
                "kv_xadd %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        if maxlen == 0:
            if ttl == -1 or large:
                return "risky", (
                    "kv_xadd %r — would delete the whole stream of "
                    "%s outright (MAXLEN 0 trims every entry)%s"
                    % (key, size,
                       " that never expires" if ttl == -1 else "")
                )
            return "caution", (
                "kv_xadd %r — would delete the whole stream of %s "
                "outright (MAXLEN 0 trims every entry), but it %s"
                % (key, size, ttl_text)
            )
        if maxlen is not None and size_value > maxlen:
            trimmed = size_value - maxlen
            if ttl == -1:
                return "risky", (
                    "kv_xadd %r — would trim the %d oldest entr%s "
                    "from a stream of %s that never expires%s"
                    % (key, trimmed,
                       "y" if trimmed == 1 else "ies", size,
                       _xtrim_ref_note(ref))
                )
            return "caution", (
                "kv_xadd %r — would trim the %d oldest entr%s from "
                "a stream of %s that %s%s"
                % (key, trimmed,
                   "y" if trimmed == 1 else "ies", size, ttl_text,
                   _xtrim_ref_note(ref))
            )
        if ttl == -1:
            return "caution", (
                "kv_xadd %r — appends one entry to a stream of %s "
                "that never expires" % (key, size)
            )
        return "safe", (
            "kv_xadd %r — appends one entry to a stream of %s that "
            "%s" % (key, size, ttl_text)
        )
    if name == "kv_setrange":
        # SETRANGE rewrites part of the string in place and keeps
        # its TTL, like APPEND — it never replaces the key, so a
        # never-expiring string is not on its own a risk. An empty
        # value changes nothing at all.
        offset, value = _setrange_audit_args(op)
        if offset < 0:
            return "risky", (
                "kv_setrange %r — would fail: offset is out of range"
                % key
            )
        if value == "":
            return "safe", (
                "kv_setrange %r — no-op, an empty value changes "
                "nothing" % key
            )
        if kind != "string":
            return "risky", (
                "kv_setrange %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        if large:
            return "caution", (
                "kv_setrange %r — overwrites part of a large string "
                "of %s that %s" % (key, size, ttl_text)
            )
        return "safe", (
            "kv_setrange %r — overwrites part of a string of %s "
            "that %s" % (key, size, ttl_text)
        )
    if name == "kv_setbit":
        # SETBIT flips one bit in place and keeps the key's TTL,
        # like SETRANGE — it never replaces the key, so a
        # never-expiring string is not on its own a risk. A bit
        # that already holds the requested value changes nothing.
        offset, bit = _setbit_audit_args(op)
        if offset < 0 or offset > 4294967295:
            return "risky", (
                "kv_setbit %r — would fail: offset is out of range"
                % key
            )
        if bit not in (0, 1):
            return "risky", (
                "kv_setbit %r — would fail: bit must be 0 or 1"
                % key
            )
        if kind != "string":
            return "risky", (
                "kv_setbit %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        if client.command("GETBIT", key, offset) == bit:
            return "safe", (
                "kv_setbit %r — no-op, bit %d already holds %d"
                % (key, offset, bit)
            )
        if large:
            return "caution", (
                "kv_setbit %r — flips one bit of a large string "
                "of %s that %s" % (key, size, ttl_text)
            )
        return "safe", (
            "kv_setbit %r — flips bit %d of a string of %s that %s"
            % (key, offset, size, ttl_text)
        )
    if name == "kv_bitfield":
        # BITFIELD rewrites fields in place and keeps the key's
        # TTL, like SETBIT — it never replaces the key, so a
        # never-expiring string is not on its own a risk. A
        # GET-only call changes nothing at all.
        parsed = _bitfield_audit_args(op)
        problem = _bitfield_audit_problem(parsed)
        if problem:
            return "risky", (
                "kv_bitfield %r — would fail: %s" % (key, problem)
            )
        if kind != "string":
            return "risky", (
                "kv_bitfield %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        writes = [p for p in parsed if p[0] in ("set", "incrby")]
        if not writes:
            return "safe", (
                "kv_bitfield %r — reads fields, changes nothing"
                % key
            )
        if large:
            return "caution", (
                "kv_bitfield %r — changes fields of a large string "
                "of %s that %s" % (key, size, ttl_text)
            )
        return "safe", (
            "kv_bitfield %r — changes fields of a string of %s "
            "that %s" % (key, size, ttl_text)
        )
    if name in ("kv_decr", "kv_decrby"):
        if name == "kv_decrby" and "by" not in op:
            raise ValueError("kv_decrby is missing by: %r" % (op,))
        by = op.get("by", 1)
        if not _is_int(by):
            raise ValueError(
                "%s by is not an integer: %r" % (name, by)
            )
        if kind != "string":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        if not _is_int(sample):
            return "risky", (
                "%s %r — would fail: the current value is not "
                "an integer" % (name, key)
            )
        return "safe", (
            "%s %r — decrements a counter currently at %s"
            % (name, key, sample)
        )
    if name == "kv_getex":
        ex, px, persist = _getex_option(op)
        if kind != "string":
            return "risky", (
                "kv_getex %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        ttl_arg = ex if ex is not None else px
        if ttl_arg is not None and (
            not _is_int(ttl_arg) or int(ttl_arg) <= 0
        ):
            return "risky", (
                "kv_getex %r — would fail: invalid expire time %r"
                % (key, ttl_arg)
            )
        if persist:
            if ttl == -1:
                return "safe", (
                    "kv_getex %r — returns the value; the key has "
                    "no expiry to remove" % key
                )
            return "caution", (
                "kv_getex %r — returns the value and removes its "
                "expiry (currently %s)" % (key, ttl_text)
            )
        if ex is not None:
            if ttl == -1:
                return "caution", (
                    "kv_getex %r — returns the value and gives a key "
                    "that never expires an expiry of %s"
                    % (key, _format_ttl(int(ex)))
                )
            return "safe", (
                "kv_getex %r — returns the value and sets its expiry "
                "to %s" % (key, _format_ttl(int(ex)))
            )
        if px is not None:
            if ttl == -1:
                return "caution", (
                    "kv_getex %r — returns the value and gives a key "
                    "that never expires an expiry of %dms" % (key, int(px))
                )
            return "safe", (
                "kv_getex %r — returns the value and sets its expiry "
                "to %dms" % (key, int(px))
            )
        return "safe", (
            "kv_getex %r — returns the value and leaves its TTL alone"
            % key
        )
    if name == "kv_setnx":
        if not isinstance(op.get("value"), str):
            raise ValueError(
                "kv_setnx value must be a string: %r" % (op.get("value"),)
            )
        # SETNX never writes to a key that already exists, whatever
        # it holds, so there is nothing to flag about it.
        return "safe", (
            "kv_setnx %r — no-op, the key already exists" % key
        )
    if name == "kv_setex":
        seconds = op.get("seconds")
        if seconds is None:
            raise ValueError("kv_setex is missing seconds: %r" % (op,))
        if not isinstance(op.get("value"), str):
            raise ValueError(
                "kv_setex value must be a string: %r" % (op.get("value"),)
            )
        if not _is_int(seconds) or int(seconds) <= 0:
            return "risky", (
                "kv_setex %r — would fail: invalid expire time %r"
                % (key, seconds)
            )
        flags = []
        if kind != "string":
            flags.append(
                "would replace a %s of %s with a string, destroying "
                "its contents" % (kind, size)
            )
        if ttl == -1:
            flags.append("overwrites a key that never expires")
        if large:
            flags.append("overwrites a large key (%s)" % size)
        if flags:
            return "risky", "kv_setex %r — %s" % (key, "; ".join(flags))
        return "caution", (
            "kv_setex %r — overwrites a %s of %s that %s, giving it "
            "an expiry of %s"
            % (key, kind, size, ttl_text, _format_ttl(int(seconds)))
        )
    if name == "kv_getset":
        if not isinstance(op.get("value"), str):
            raise ValueError(
                "kv_getset value must be a string: %r" % (op.get("value"),)
            )
        if kind != "string":
            return "risky", (
                "kv_getset %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        flags = []
        if ttl == -1:
            flags.append("overwrites a key that never expires")
        if large:
            flags.append("overwrites a large key (%s)" % size)
        if flags:
            return "risky", "kv_getset %r — %s" % (key, "; ".join(flags))
        return "caution", (
            "kv_getset %r — overwrites a %s of %s that %s and clears "
            "its TTL" % (key, kind, size, ttl_text)
        )
    if name == "kv_getdel":
        if kind != "string":
            return "risky", (
                "kv_getdel %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        flags = []
        if ttl == -1:
            flags.append("deletes a key that never expires")
        if large:
            flags.append("deletes a large key (%s)" % size)
        if flags:
            return "risky", "kv_getdel %r — %s" % (key, "; ".join(flags))
        return "caution", (
            "kv_getdel %r — deletes a %s of %s that %s"
            % (key, kind, size, ttl_text)
        )
    if name == "kv_hsetnx":
        field = op.get("field")
        if not isinstance(field, str):
            raise ValueError(
                "kv_hsetnx field must be a string: %r" % (field,)
            )
        if not isinstance(op.get("value"), str):
            raise ValueError(
                "kv_hsetnx value must be a string: %r"
                % (op.get("value"),)
            )
        if kind != "hash":
            return "risky", (
                "kv_hsetnx %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        if client.command("HEXISTS", key, field) == 1:
            # The field is already there: nothing is written.
            return "safe", (
                "kv_hsetnx %r — no-op, the field already exists" % key
            )
        if ttl == -1:
            return "caution", (
                "kv_hsetnx %r — adds a field to a hash that never "
                "expires" % key
            )
        return "safe", (
            "kv_hsetnx %r — adds a new field to a hash of %s that %s"
            % (key, size, ttl_text)
        )
    if name == "kv_hincrby":
        increment = _hincrby_audit_increment(op)
        field = op.get("field")
        if not isinstance(field, str):
            raise ValueError(
                "kv_hincrby field must be a string: %r" % (field,)
            )
        if kind != "hash":
            return "risky", (
                "kv_hincrby %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        current = client.command("HGET", key, field)
        if current is None:
            return "safe", (
                "kv_hincrby %r — creates a counter field starting at %d"
                % (key, int(increment))
            )
        if not _is_int(current):
            return "risky", (
                "kv_hincrby %r — would fail: the field value is not "
                "an integer" % key
            )
        return "safe", (
            "kv_hincrby %r — increments a counter field currently at %s"
            % (key, current)
        )
    if name == "kv_hincrbyfloat":
        increment = _hincrbyfloat_audit_increment(op)
        field = op.get("field")
        if not isinstance(field, str):
            raise ValueError(
                "kv_hincrbyfloat field must be a string: %r" % (field,)
            )
        if kind != "hash":
            return "risky", (
                "kv_hincrbyfloat %r — would fail with WRONGTYPE: the "
                "key is a %s of %s" % (key, kind, size)
            )
        current = client.command("HGET", key, field)
        if current is None:
            return "safe", (
                "kv_hincrbyfloat %r — creates a float field starting "
                "at %r" % (key, increment)
            )
        if not _is_float(current):
            return "risky", (
                "kv_hincrbyfloat %r — would fail: the field value is "
                "not a float" % key
            )
        return "safe", (
            "kv_hincrbyfloat %r — increments a float field currently "
            "at %s" % (key, current)
        )
    if name == "kv_lset":
        index = _lset_audit_args(op)
        if kind != "list":
            return "risky", (
                "kv_lset %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        resolved = index if index >= 0 else index + size_value
        if resolved < 0 or resolved >= size_value:
            return "risky", (
                "kv_lset %r — would fail: index %d is out of range "
                "for a list of %s" % (key, index, size)
            )
        current = client.command("LINDEX", key, index)
        if current == op.get("value"):
            # Cinder treats setting an element to the value it
            # already holds as a no-op.
            return "safe", (
                "kv_lset %r — no-op, the element at index %d already "
                "holds that value" % (key, index)
            )
        return "caution", (
            "kv_lset %r — replaces the element at index %d of a "
            "list of %s that %s" % (key, index, size, ttl_text)
        )
    if name == "kv_linsert":
        where = _linsert_audit_args(op)
        if kind != "list":
            return "risky", (
                "kv_linsert %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        if size_value > 1000:
            # The pivot check needs the whole list, and a list this
            # wide is past the audit's read bound: the insert is
            # still one bounded element, but whether the pivot is
            # even there is unchecked.
            return "caution", (
                "kv_linsert %r — adds an element to a large list of "
                "%s; the pivot was not checked" % (key, size)
            )
        members = client.command("LRANGE", key, 0, -1) or []
        if op.get("pivot") not in members:
            # The pivot is not in the list: LINSERT answers 0 and
            # changes nothing.
            return "safe", (
                "kv_linsert %r — no-op, the pivot is not in the list"
                % key
            )
        if ttl == -1:
            return "caution", (
                "kv_linsert %r — inserts an element %s the pivot in "
                "a list that never expires" % (key, where)
            )
        return "safe", (
            "kv_linsert %r — inserts an element %s the pivot in a "
            "list of %s that %s" % (key, where, size, ttl_text)
        )
    if name in ("kv_lpushx", "kv_rpushx"):
        elements = _lpushx_audit_elements(op)
        if kind != "list":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        if ttl == -1:
            return "caution", (
                "%s %r — adds %d element(s) to a list that never "
                "expires" % (name, key, len(elements))
            )
        return "safe", (
            "%s %r — adds %d element(s) to a list of %s that %s"
            % (name, key, len(elements), size, ttl_text)
        )
    if name in ("kv_lpush", "kv_rpush"):
        # LPUSH/RPUSH only grow a list, like LPUSHX/RPUSHX —
        # except they create it when the key does not exist,
        # which the missing-key branch above already covers.
        elements = _lpushx_audit_elements(op)
        if kind != "list":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        if ttl == -1:
            return "caution", (
                "%s %r — adds %d element(s) to a list that never "
                "expires" % (name, key, len(elements))
            )
        return "safe", (
            "%s %r — adds %d element(s) to a list of %s that %s"
            % (name, key, len(elements), size, ttl_text)
        )
    if name in ("kv_lpop", "kv_rpop"):
        # LPOP/RPOP take elements off an end: the elements are
        # handed back, not destroyed, but taking the last one
        # deletes the key outright. A bare pop takes one; a
        # count pop takes up to that many, and a count of 0
        # takes nothing (but still fails WRONGTYPE on a
        # non-list, as cinder 0.115.0 answers).
        count = op.get("count")
        if count is not None and (
                isinstance(count, bool)
                or not isinstance(count, int)
                or count < 0 or count > 1000):
            raise ValueError(
                "%s count is not an integer between 0 and "
                "1000: %r" % (name, count)
            )
        count = 1 if count is None else int(count)
        if kind != "list":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        if count == 0:
            return "safe", (
                "%s %r — no-op, a count of 0 pops nothing"
                % (name, key)
            )
        if count >= size_value:
            # Popping every element deletes the key outright.
            if size_value == 1:
                flags = []
                if ttl == -1:
                    flags.append(
                        "pops the last element, deleting a list "
                        "that never expires"
                    )
                if large:
                    flags.append(
                        "pops the last element of a large list "
                        "(%s)" % size
                    )
                if flags:
                    return "risky", "%s %r — %s" % (
                        name, key, "; ".join(flags))
                return "caution", (
                    "%s %r — pops the last element of a list "
                    "of %s that %s" % (name, key, size, ttl_text)
                )
            flags = []
            if ttl == -1:
                flags.append(
                    "pops every element, deleting a list that "
                    "never expires"
                )
            if large:
                flags.append(
                    "pops every element of a large list (%s)"
                    % size
                )
            if flags:
                return "risky", "%s %r — %s" % (
                    name, key, "; ".join(flags))
            return "caution", (
                "%s %r — pops every element of a list of %s "
                "that %s" % (name, key, size, ttl_text)
            )
        return "caution", (
            "%s %r — pops %d of %d elements"
            % (name, key, count, size_value)
        )
    if name == "kv_ltrim":
        start, stop = _ltrim_audit_args(op)
        if kind != "list":
            return "risky", (
                "kv_ltrim %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        # Resolve the range like cinder does: negative bounds count
        # from the end, then clamp to the list.
        lo = start if start >= 0 else start + size_value
        hi = stop if stop >= 0 else stop + size_value
        if lo < 0:
            lo = 0
        if hi >= size_value:
            hi = size_value - 1
        if lo > hi or lo >= size_value:
            # An empty range deletes the key, as in Redis.
            flags = []
            if ttl == -1:
                flags.append(
                    "trims away the whole list, deleting a key "
                    "that never expires"
                )
            if large:
                flags.append(
                    "trims away a large list (%s)" % size
                )
            if flags:
                return "risky", "kv_ltrim %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_ltrim %r — trims away the whole list, deleting "
                "the key" % key
            )
        kept = hi - lo + 1
        if kept == size_value:
            # The range keeps the whole list: nothing changes.
            return "safe", (
                "kv_ltrim %r — no-op, the range keeps the whole list"
                % key
            )
        if ttl == -1:
            return "caution", (
                "kv_ltrim %r — trims a list that never expires from "
                "%s to %d elements" % (key, size, kept)
            )
        return "safe", (
            "kv_ltrim %r — trims a list of %s that %s to %d elements"
            % (key, size, ttl_text, kept)
        )
    if name == "kv_lrem":
        # LREM removes the matches it finds: how many go is
        # bounded by the count's size (0 takes every match),
        # and taking every element deletes the key outright.
        # The match count comes from LPOS COUNT 0, so even a
        # list wider than the audit's read bound is counted
        # exactly without reading it.
        count, element = _lrem_audit_args(op)
        if kind != "list":
            return "risky", (
                "kv_lrem %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        matches = len(
            client.command("LPOS", key, element, "COUNT", 0) or [])
        if matches == 0:
            return "safe", (
                "kv_lrem %r — no-op, the element is not in the "
                "list" % key
            )
        removed = matches if count == 0 else min(abs(count), matches)
        if removed >= size_value:
            # Removing every element deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every element, deleting a list that "
                    "never expires"
                )
            if large:
                flags.append(
                    "removes every element of a large list (%s)"
                    % size
                )
            if flags:
                return "risky", "kv_lrem %r — %s" % (
                    key, "; ".join(flags))
            return "caution", (
                "kv_lrem %r — removes every element of a list "
                "of %s that %s, deleting the key"
                % (key, size, ttl_text)
            )
        return "caution", (
            "kv_lrem %r — removes %d of %d elements"
            % (key, removed, size_value)
        )
    if name == "kv_xtrim":
        _key, maxlen, minid, _approximate, ref = _xtrim_args(op)
        if kind != "stream":
            return "risky", (
                "kv_xtrim %r — would fail with WRONGTYPE: the key "
                "is a %s of %s" % (key, kind, size)
            )
        if minid is not None:
            # MINID: the audit knows the stream's size but not
            # its first entry ID, so it cannot tell how many
            # entries sit below the threshold — a "-" threshold
            # trims nothing, and a "+" threshold trims the whole
            # stream, deleting the key. Anything in between may
            # trim some or all of it.
            if size_value == 0:
                return "safe", (
                    "kv_xtrim %r — no-op, the stream is empty" % key
                )
            if minid == "-":
                return "safe", (
                    "kv_xtrim %r — no-op, the threshold is the "
                    "first entry ID" % key
                )
            if minid == "+":
                flags = []
                if ttl == -1:
                    flags.append(
                        "trims away the whole stream, deleting a "
                        "key that never expires"
                    )
                if large:
                    flags.append(
                        "trims away a large stream (%s)" % size
                    )
                if flags:
                    return "risky", (
                        "kv_xtrim %r — %s" % (key, "; ".join(flags))
                    )
                return "caution", (
                    "kv_xtrim %r — trims away the whole stream, "
                    "deleting the key" % key
                )
            if ttl == -1:
                return "caution", (
                    "kv_xtrim %r — trims a stream that never expires "
                    "from %s to entries at or above %s%s"
                    % (key, size, minid, _xtrim_ref_note(ref))
                )
            return "safe", (
                "kv_xtrim %r — trims a stream of %s that %s to "
                "entries at or above %s%s"
                % (key, size, ttl_text, minid, _xtrim_ref_note(ref))
            )
        if maxlen >= size_value:
            # The stream already holds at most maxlen entries:
            # nothing is trimmed.
            return "safe", (
                "kv_xtrim %r — no-op, the stream holds %s already"
                % (key, size)
            )
        if maxlen == 0:
            # A trim to 0 deletes the key, as in Redis.
            flags = []
            if ttl == -1:
                flags.append(
                    "trims away the whole stream, deleting a key "
                    "that never expires"
                )
            if large:
                flags.append(
                    "trims away a large stream (%s)" % size
                )
            if flags:
                return "risky", "kv_xtrim %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_xtrim %r — trims away the whole stream, deleting "
                "the key" % key
            )
        if ttl == -1:
            return "caution", (
                "kv_xtrim %r — trims a stream that never expires from "
                "%s to %d entries%s"
                % (key, size, maxlen, _xtrim_ref_note(ref))
            )
        return "safe", (
            "kv_xtrim %r — trims a stream of %s that %s to %d entries%s"
            % (key, size, ttl_text, maxlen, _xtrim_ref_note(ref))
        )
    if name in ("kv_zpopmin", "kv_zpopmax"):
        count = op.get("count", 1)
        if not _is_int(count) or int(count) < 1:
            raise ValueError(
                "%s count is not a positive integer: %r" % (name, count)
            )
        if kind != "zset":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        count = int(count)
        if count >= size_value:
            # Popping every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "pops every member, deleting a sorted set that "
                    "never expires"
                )
            if large:
                flags.append(
                    "pops every member of a large sorted set (%s)" % size
                )
            if flags:
                return "risky", "%s %r — %s" % (name, key, "; ".join(flags))
            return "caution", (
                "%s %r — pops every member of a sorted set of %s "
                "that %s" % (name, key, size, ttl_text)
            )
        return "caution", (
            "%s %r — removes %d of %d members"
            % (name, key, count, size_value)
        )
    if name == "kv_spop":
        count = op.get("count")
        if count is not None and (not _is_int(count) or int(count) < 0):
            raise ValueError(
                "kv_spop count is not a non-negative integer: %r"
                % (count,)
            )
        count = 1 if count is None else int(count)
        if kind != "set":
            return "risky", (
                "kv_spop %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (key, kind, size)
            )
        if count == 0:
            # A count of 0 pops nothing, whatever the key holds.
            return "safe", (
                "kv_spop %r — no-op, a count of 0 pops nothing" % key
            )
        if count >= size_value:
            # Popping every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "pops every member, deleting a set that never "
                    "expires"
                )
            if large:
                flags.append(
                    "pops every member of a large set (%s)" % size
                )
            if flags:
                return "risky", "kv_spop %r — %s" % (key, "; ".join(flags))
            return "caution", (
                "kv_spop %r — pops every member of a set of %s that "
                "%s" % (key, size, ttl_text)
            )
        return "caution", (
            "kv_spop %r — removes %d of %d members"
            % (key, count, size_value)
        )
    if name == "kv_zremrangebyscore":
        min_b, max_b = _zremrangebyscore_audit_bounds(op)
        if kind != "zset":
            return "risky", (
                "kv_zremrangebyscore %r — would fail with WRONGTYPE: "
                "the key is a %s of %s" % (key, kind, size)
            )
        # The count comes from the server: fetch the range with
        # one extra member, so a range wider than the audit's
        # read bound is reported as more than 1000 instead of a
        # silently truncated count.
        members = client.command(
            "ZRANGEBYSCORE", key, min_b, max_b,
            "LIMIT", 0, 1001,
        ) or []
        if len(members) > 1000:
            return "risky", (
                "kv_zremrangebyscore %r — removes more than 1000 "
                "members of a sorted set of %s" % (key, size)
            )
        removed = len(members)
        if removed == 0:
            return "safe", (
                "kv_zremrangebyscore %r — no-op, the range is empty"
                % key
            )
        if removed >= size_value:
            # Removing every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every member, deleting a sorted set "
                    "that never expires"
                )
            if large:
                flags.append(
                    "removes every member of a large sorted set (%s)"
                    % size
                )
            if flags:
                return "risky", (
                    "kv_zremrangebyscore %r — %s" % (key, "; ".join(flags))
                )
            return "caution", (
                "kv_zremrangebyscore %r — removes every member of a "
                "sorted set of %s that %s"
                % (key, size, ttl_text)
            )
        return "caution", (
            "kv_zremrangebyscore %r — removes %d of %d members"
            % (key, removed, size_value)
        )
    if name == "kv_zremrangebyrank":
        start, stop = _zremrangebyrank_audit_ranks(op)
        if kind != "zset":
            return "risky", (
                "kv_zremrangebyrank %r — would fail with WRONGTYPE: "
                "the key is a %s of %s" % (key, kind, size)
            )
        removed = _zremrange_window(start, stop, size_value)
        if removed == 0:
            return "safe", (
                "kv_zremrangebyrank %r — no-op, the range is empty"
                % key
            )
        if removed >= size_value:
            # Removing every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every member, deleting a sorted set "
                    "that never expires"
                )
            if large:
                flags.append(
                    "removes every member of a large sorted set (%s)"
                    % size
                )
            if flags:
                return "risky", (
                    "kv_zremrangebyrank %r — %s" % (key, "; ".join(flags))
                )
            return "caution", (
                "kv_zremrangebyrank %r — removes every member of a "
                "sorted set of %s that %s"
                % (key, size, ttl_text)
            )
        return "caution", (
            "kv_zremrangebyrank %r — removes %d of %d members"
            % (key, removed, size_value)
        )
    if name == "kv_zremrangebylex":
        min_b, max_b = _zremrangebylex_audit_bounds(op)
        if kind != "zset":
            return "risky", (
                "kv_zremrangebylex %r — would fail with WRONGTYPE: "
                "the key is a %s of %s" % (key, kind, size)
            )
        # The count comes from the server: fetch the range with
        # one extra member, so a range wider than the audit's
        # read bound is reported as more than 1000 instead of a
        # silently truncated count.
        members = client.command(
            "ZRANGEBYLEX", key, min_b, max_b,
            "LIMIT", 0, 1001,
        ) or []
        if len(members) > 1000:
            return "risky", (
                "kv_zremrangebylex %r — removes more than 1000 "
                "members of a sorted set of %s" % (key, size)
            )
        removed = len(members)
        if removed == 0:
            return "safe", (
                "kv_zremrangebylex %r — no-op, the range is empty"
                % key
            )
        if removed >= size_value:
            # Removing every member deletes the key outright.
            flags = []
            if ttl == -1:
                flags.append(
                    "removes every member, deleting a sorted set "
                    "that never expires"
                )
            if large:
                flags.append(
                    "removes every member of a large sorted set (%s)"
                    % size
                )
            if flags:
                return "risky", (
                    "kv_zremrangebylex %r — %s" % (key, "; ".join(flags))
                )
            return "caution", (
                "kv_zremrangebylex %r — removes every member of a "
                "sorted set of %s that %s"
                % (key, size, ttl_text)
            )
        return "caution", (
            "kv_zremrangebylex %r — removes %d of %d members"
            % (key, removed, size_value)
        )
    if name in ("kv_hexpire", "kv_hpexpire", "kv_hexpireat",
                "kv_hpexpireat"):
        fields, condition, time_value, is_ms, absolute = \
            _hexpire_audit_args(op)
        if kind != "hash":
            return "risky", (
                "%s %r — would fail with WRONGTYPE: the key is "
                "a %s of %s" % (name, key, kind, size)
            )
        # The current field TTLs, probed live in the op's unit
        # and converted to milliseconds for the comparison: -2
        # the field does not exist, -1 no expiry.
        probe = "HPTTL" if is_ms else "HTTL"
        current = client.command(
            probe, key, "FIELDS", len(fields), *fields) or []
        effective = _hexpire_effective_ms(time_value, is_ms, absolute)
        if ttl == -1:
            hash_text = "a hash of %s that never expires" % size
        else:
            hash_text = "a hash of %s that %s" % (size, ttl_text)
        changed = 0
        deleted = 0
        for ttl_value in current:
            if ttl_value == -2:
                continue
            current_ms = -1 if ttl_value == -1 else ttl_value * (
                1 if is_ms else 1000)
            if not _hexpire_condition_applies(
                    condition, current_ms, effective):
                continue
            changed += 1
            if effective <= 0:
                deleted += 1
        if changed == 0:
            return "safe", (
                "%s %r — no-op, the condition was not met for any "
                "field" % (name, key)
            )
        if deleted:
            if deleted >= size_value:
                # Every field goes, so the key goes with them.
                flags = []
                if ttl == -1:
                    flags.append(
                        "deletes every field of a hash that never "
                        "expires"
                    )
                if large:
                    flags.append(
                        "deletes every field of a large hash (%s)"
                        % size
                    )
                if flags:
                    return "risky", "%s %r — %s" % (
                        name, key, "; ".join(flags))
                return "caution", (
                    "%s %r — deletes every field of %s"
                    % (name, key, hash_text)
                )
            return "caution", (
                "%s %r — deletes %d of %d fields of %s"
                % (name, key, deleted, size_value, hash_text)
            )
        if is_ms:
            new_text = "%dms" % effective
        else:
            new_text = _format_ttl(max(effective // 1000, 0))
        return "safe", (
            "%s %r — sets a field expiry of %s on %d field(s) of %s"
            % (name, key, new_text, changed, hash_text)
        )
    if name == "kv_hpersist":
        fields, _condition, _time, _is_ms, _absolute = \
            _hexpire_audit_args(op)
        if kind != "hash":
            return "risky", (
                "kv_hpersist %r — would fail with WRONGTYPE: the "
                "key is a %s of %s" % (key, kind, size)
            )
        current = client.command(
            "HPTTL", key, "FIELDS", len(fields), *fields) or []
        expiring = sum(1 for value in current if value >= 0)
        if expiring == 0:
            return "safe", (
                "kv_hpersist %r — no-op, none of the fields has an "
                "expiry" % key
            )
        if ttl == -1:
            return "caution", (
                "kv_hpersist %r — removes the expiry from %d "
                "field(s) of a hash that never expires"
                % (key, expiring)
            )
        return "safe", (
            "kv_hpersist %r — removes the expiry from %d field(s) "
            "of a hash of %s that %s"
            % (key, expiring, size, ttl_text)
        )
    if name == "kv_persist":
        # PERSIST works on any type: stripping the expiry makes
        # the key permanent, the same caution a GETEX PERSIST
        # earns; with no expiry it is a no-op that changes
        # nothing and leaves a WATCH alone.
        if ttl == -1:
            return "safe", (
                "kv_persist %r — no-op, the key has no expiry "
                "to remove" % key
            )
        return "caution", (
            "kv_persist %r — removes the expiry from a %s of "
            "%s that %s, so it never expires"
            % (key, kind, size, ttl_text)
        )
    # kv_expire / kv_pexpire / kv_expireat / kv_pexpireat on
    # an existing key. The current TTL is probed live in
    # seconds and converted to milliseconds for the comparison,
    # as in the hash-field audit — a key with no expiry counts
    # as never expiring, so GT never applies to it and LT always
    # does.
    if name in ("kv_expire", "kv_pexpire", "kv_expireat",
                "kv_pexpireat"):
        try:
            time_value, condition, is_ms, absolute = (
                _expire_audit_args(op))
        except ValueError:
            if name != "kv_expire":
                raise
            # kv_expire keeps its old verdicts: a bad timeout is
            # risky, not unaudited, and a string that parses as
            # an integer still counts.
            seconds = op.get("seconds")
            if seconds is None:
                raise ValueError(
                    "kv_expire is missing seconds: %r" % (op,))
            if not _is_int(seconds) or int(seconds) < 0:
                return "risky", (
                    "kv_expire %r — would fail: invalid expire time %r"
                    % (key, seconds)
                )
            time_value = int(seconds)
            condition = op.get("condition")
            if condition is not None:
                if not isinstance(condition, str) \
                        or condition.lower() not in ("nx", "xx", "gt", "lt"):
                    raise ValueError(
                        "kv_expire condition must be one of nx, xx, gt, "
                        "lt: %r" % (condition,)
                    )
                condition = condition.lower()
            is_ms = False
            absolute = False
        current_ms = -1 if ttl == -1 else ttl * 1000
        effective = _hexpire_effective_ms(time_value, is_ms, absolute)
        if not _hexpire_condition_applies(condition, current_ms,
                                          effective):
            return "safe", (
                "%s %r — no-op, the condition was not met"
                % (name, key)
            )
        if effective <= 0:
            # The key is deleted at once: a past absolute time,
            # or a zero relative timeout.
            flags = []
            if ttl == -1:
                flags.append("deletes a key that never expires")
            if large:
                flags.append("deletes a large key (%s)" % size)
            if kind != "string":
                flags.append("deletes a %s of %s" % (kind, size))
            if flags:
                return "risky", "%s %r — %s" % (
                    name, key, "; ".join(flags))
            return "caution", (
                "%s %r — deletes a %s of %s that %s"
                % (name, key, kind, size, ttl_text)
            )
        if absolute:
            new_text = "at %d (in %s)" % (
                time_value,
                _format_ttl(max(effective // 1000, 0)))
        elif is_ms:
            new_text = "in %s" % _format_ttl(max(effective // 1000, 0))
        else:
            new_text = "in %s" % _format_ttl(time_value)
        return "safe", (
            "%s %r — sets a %s of %s that currently has %s to "
            "expire %s" % (name, key, kind, size, ttl_text, new_text)
        )


def _write_safety(client, arguments):
    """Audit a proposed write plan against the live keyspace before
    anything runs. `plan` is a JSON array of kv_batch-shaped ops;
    each write op is probed live (EXISTS, TTL, type, size) and
    given a verdict of safe, caution, or risky. Read ops are not
    audited — they change nothing — and malformed ops are reported
    as not audited rather than guessed at. Only the first
    MAX_WRITE_SAFETY_OPS ops are audited, so the prompt text stays
    bounded however long the plan is. Values are never printed.
    One honest limit: cinder keeps no per-key access counts, so
    there is no way to tell a hot key from a cold one — the audit
    flags size, permanence, and type instead of hotness."""
    raw_plan = arguments.get("plan")
    if not raw_plan:
        raise ValueError("write-safety requires a plan argument")
    try:
        plan = json.loads(raw_plan)
    except (TypeError, ValueError):
        raise ValueError(
            "write-safety plan must be a JSON array of ops, got: %r"
            % (raw_plan[:100],)
        )
    if not isinstance(plan, list):
        raise ValueError(
            "write-safety plan must be a JSON array of ops, got a %s"
            % type(plan).__name__
        )
    audited = {"safe": [], "caution": [], "risky": []}
    counts = {"safe": 0, "caution": 0, "risky": 0}
    skipped = []  # (op index, reason) for ops not audited
    for index, op in enumerate(plan):
        if index >= MAX_WRITE_SAFETY_OPS:
            skipped.append(
                (index, "past the %d-op audit cap" % MAX_WRITE_SAFETY_OPS)
            )
            continue
        if not isinstance(op, dict):
            skipped.append((index, "not an op object: %r" % (op,)))
            continue
        name = op.get("op")
        if name in WRITE_SAFETY_READ_OPS:
            skipped.append((index, "%s is a read, not a write" % name))
            continue
        try:
            verdict, line = _audit_write_op(client, op)
        except ValueError as exc:
            skipped.append((index, str(exc)))
            continue
        counts[verdict] += 1
        audited[verdict].append((index, line))
    lines = [
        "Write-safety audit of a proposed write plan.",
        "",
        "Plan: %d op(s), %d audited, %d not audited."
        % (len(plan), sum(counts.values()), len(skipped)),
    ]
    section_text = [
        ("risky", "Risky (%d) — do not run these as written:"),
        ("caution", "Caution (%d) — safe to run only if the overwrite is intended:"),
        ("safe", "Safe (%d):"),
    ]
    for verdict, header in section_text:
        lines.extend(["", header % counts[verdict]])
        if audited[verdict]:
            for index, line in audited[verdict]:
                lines.append("op %d: %s" % (index, line))
        else:
            lines.append("(none)")
    if skipped:
        lines.extend(["", "Not audited (%d):" % len(skipped)])
        for index, reason in skipped:
            lines.append("op %d: %s" % (index, reason))
    lines.extend([
        "",
        "Give a go/no-go verdict for the plan as a whole, then per "
        "risky op: what exactly would go wrong if it ran, and what "
        "to change — a different key, a kv_expire first, a backup "
        "read with kv_get or cinder://key/<key> before overwriting, "
        "or dropping the op — to make it safe. For the caution ops, "
        "say which ones are fine as written and which need a "
        "second look, and why. Then list the exact safe subset as "
        "one kv_batch call, in plan order, leaving out every risky "
        "op and every op you would not endorse. Do not run anything "
        "yourself: the plan has not run yet, and nothing in this "
        "audit changed the keyspace.",
    ])
    return {
        "description": _prompt_def("write-safety")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _parse_positive_int(raw, name, default):
    """A prompt argument as a positive integer, or ValueError.
    `raw` arrives as a string from prompts/get; `default` is used
    when the argument was not given at all. Bools are rejected —
    True is 1 to int() but is not a TTL anyone meant."""
    if raw is None:
        return default
    if isinstance(raw, bool):
        raise ValueError("%s must be a positive integer, got: %r" % (name, raw))
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise ValueError("%s must be a positive integer, got: %r" % (name, raw))
    if value <= 0:
        raise ValueError("%s must be a positive integer, got: %r" % (name, raw))
    return value


def _ttl_renewal(client, arguments):
    """Plan TTL renewals: read the live TTL of every key matching a
    pattern (or an explicit list of keys) and propose one kv_expire
    renewal per key that needs one. Keys expiring sooner than the
    target TTL are renewed to it, soonest first; keys with no
    expiry get a first expiry at the target TTL. Keys already
    living at least as long as the target need nothing. Keys that
    are already expired or missing are flagged and never proposed
    for renewal. The plan covers at most max_keys keys in total
    (renewals plus first expiries); the rest are counted as not
    covered, so the prompt text stays bounded however large the
    keyspace is. Values are never read and never printed: only
    TTLs are probed. One honest limit: renewals run as kv_expire
    (EXPIRE, whole seconds); kv_pexpire exists for sub-second
    precision when a key needs it, but this plan stays in whole
    seconds."""
    pattern = arguments.get("pattern", "*")
    target_ttl = _parse_positive_int(
        arguments.get("target_ttl"), "target_ttl",
        DEFAULT_RENEWAL_TARGET_TTL,
    )
    max_keys = _parse_positive_int(
        arguments.get("max_keys"), "max_keys", DEFAULT_RENEWAL_MAX_KEYS
    )
    if max_keys > MAX_RENEWAL_MAX_KEYS:
        raise ValueError(
            "max_keys must be at most %d, got: %d"
            % (MAX_RENEWAL_MAX_KEYS, max_keys)
        )
    raw_keys = arguments.get("keys")
    if raw_keys is not None:
        try:
            keys = json.loads(raw_keys)
        except (TypeError, ValueError):
            raise ValueError(
                "ttl-renewal keys must be a JSON array of key names, "
                "got: %r" % (raw_keys[:100],)
            )
        if not isinstance(keys, list) or not all(
            isinstance(key, str) for key in keys
        ):
            raise ValueError(
                "ttl-renewal keys must be a JSON array of key names"
            )
        key_batches = [keys]
        source = "keys %r" % (keys,)
    else:
        key_batches = iter_keys(client, pattern, PROMPT_SCAN_BATCH_SIZE)
        source = "pattern %r" % pattern
    renew = []  # (ttl, key), soonest first
    no_expiry = []  # bounded sorted keys, at most MAX_RENEWAL_MAX_KEYS
    no_expiry_count = 0
    already_ok = []  # bounded sorted (ttl, key)
    already_ok_count = 0
    missing = []  # bounded sorted keys
    missing_count = 0
    total = 0
    for batch in key_batches:
        for key in batch:
            total += 1
            ttl = client.command("TTL", key)
            if ttl == -2:
                missing_count += 1
                _bounded_insert(missing, key, MAX_RENEWAL_LISTED)
            elif ttl == -1:
                no_expiry_count += 1
                _bounded_insert(no_expiry, key, MAX_RENEWAL_MAX_KEYS)
            elif ttl < target_ttl:
                renew.append((ttl, key))
            else:
                already_ok_count += 1
                _bounded_insert(
                    already_ok, (ttl, key), MAX_RENEWAL_LISTED
                )
    renew.sort()
    no_expiry.sort()
    # The cap covers renewals plus first expiries, soonest first:
    # renewals fill the plan first, no-expiry keys take what is left.
    plan_renew = renew[:max_keys]
    plan_no_expiry = no_expiry[:max(0, max_keys - len(plan_renew))]
    not_covered = (
        (len(renew) - len(plan_renew))
        + (no_expiry_count - len(plan_no_expiry))
    )
    target_text = _format_ttl(target_ttl)
    lines = [
        "TTL renewal plan (%s, renew to %s)." % (source, target_text),
        "",
        "Total keys scanned: %d" % total,
        "Plan covers %d key(s); %d more need renewal but are outside "
        "the cap of %d." % (
            len(plan_renew) + len(plan_no_expiry), not_covered, max_keys
        ),
    ]
    lines.extend([
        "",
        "Renew (%d) — expiring sooner than %s, soonest first:" % (
            len(plan_renew), target_text
        ),
    ])
    if plan_renew:
        for ttl, key in plan_renew:
            lines.append(
                "- %s (expires in %s, renew to %s with kv_expire %r %d)"
                % (key, _format_ttl(ttl), target_text, key, target_ttl)
            )
    else:
        lines.append("(none)")
    if len(renew) > len(plan_renew):
        lines.append(
            "... and %d more expiring keys not covered by the cap"
            % (len(renew) - len(plan_renew))
        )
    lines.extend([
        "",
        "Give a first expiry (%d) — no expiry set, proposed expiry "
        "is %s:" % (len(plan_no_expiry), target_text),
    ])
    if plan_no_expiry:
        for key in plan_no_expiry:
            lines.append(
                "- %s (no expiry, set to %s with kv_expire %r %d)"
                % (key, target_text, key, target_ttl)
            )
    else:
        lines.append("(none)")
    if no_expiry_count > len(plan_no_expiry):
        lines.append(
            "... and %d more no-expiry keys not covered by the cap"
            % (no_expiry_count - len(plan_no_expiry))
        )
    lines.extend(["", "Already fine (%d) — living at least %s:" % (
        already_ok_count, target_text
    )])
    if already_ok:
        for ttl, key in already_ok:
            lines.append("- %s (expires in %s)" % (key, _format_ttl(ttl)))
        if already_ok_count > MAX_RENEWAL_LISTED:
            lines.append(
                "... and %d more" % (already_ok_count - MAX_RENEWAL_LISTED)
            )
    else:
        lines.append("(none)")
    lines.extend(["", "Missing or expired (%d) — do not renew these:" % missing_count])
    if missing:
        for key in missing:
            lines.append("- %s" % key)
        if missing_count > MAX_RENEWAL_LISTED:
            lines.append(
                "... and %d more" % (missing_count - MAX_RENEWAL_LISTED)
            )
    else:
        lines.append("(none)")
    lines.extend([
        "",
        "Produce the renewal plan as exact kv_expire calls, in the "
        "order listed above, or as one kv_batch call with one "
        "kv_expire op per key. For each no-expiry key, say first "
        "whether it looks like it should expire at all — a key "
        "that is permanent by design must not get an expiry just "
        "because it has none — and leave out any key you would not "
        "renew. Do not renew the missing or expired keys: they are "
        "gone, and kv_expire on them would be a no-op. Renewals "
        "run as kv_expire (EXPIRE, whole seconds); kv_pexpire "
        "exists for sub-second precision when a key needs it, but "
        "this plan stays in whole seconds. "
        "Do not run anything yourself: nothing in this plan has "
        "changed the keyspace yet.",
    ])
    return {
        "description": _prompt_def("ttl-renewal")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }


def _literal_prefix(pattern):
    """The literal text of a glob pattern before its first wildcard:
    "old:*" -> "old:", "*" -> "". Every key matching the pattern
    starts with it, so it is the part the target prefix replaces
    when a migrated key's target name is computed."""
    for index, char in enumerate(pattern):
        if char in "*?":
            return pattern[:index]
    return pattern


def _key_migration(client, arguments):
    """Plan migrating keys matching a pattern to a new prefix. Each
    source key is audited live — type, size, TTL — and its target
    name is the target prefix plus the part of the key after the
    pattern's literal prefix, so "old:user:1" under pattern "old:*"
    migrates to "v2:user:1" for target prefix "v2:". The target name
    is probed too: a free target means the key is ready, a target
    holding the same type would be overwritten, and a target
    holding a different type is a conflict that must be resolved
    first. A key whose target name is itself (the pattern and the
    target prefix agree, e.g. pattern "old:*" with prefix "old:")
    is flagged rather than migrated. Keys that expire while
    scanning are counted as missing, not migrated. The plan covers
    at most max_keys ready keys, in key order; overwrite, conflict,
    self-mapping, and missing keys are warnings, so each of those
    sections lists only its first 10 plus a count of the rest.
    Values are never read and never printed: only TTLs, types, and
    sizes are probed. Every ready key moves with one atomic kv_rename
    call — source the key, destination the target name — whatever type
    it holds, including a list, which moves intact with its elements
    in order; the rename keeps the source's TTL and deletes the
    source, so there is no read plus a write, no kv_expire to
    re-apply the TTL, and no kv_del. A key whose target name is
    itself needs no move at all — kv_rename with source and
    destination the same key errors instead of moving it. One honest
    limit: the move itself is atomic, but the audit and the move are
    not one step — a key can change, expire, or be deleted between
    the audit and the rename, and a new key can appear under a target
    name the audit found free, so the plan says to re-check the
    target with kv_exists just before renaming and to skip any key
    whose state changed; do not migrate keys that are being written
    concurrently. The TTL printed for a key is the one observed
    during the audit and it ticks down, so the plan says to check it
    with kv_ttl after the move and confirm the target kept it."""
    pattern = arguments.get("pattern", "*")
    target_prefix = arguments.get("target_prefix")
    if not target_prefix or not isinstance(target_prefix, str):
        raise ValueError("key-migration requires a target_prefix argument")
    if "*" in target_prefix or "?" in target_prefix:
        raise ValueError(
            "key-migration target_prefix must be a literal prefix, "
            "got: %r" % (target_prefix,)
        )
    max_keys = _parse_positive_int(
        arguments.get("max_keys"), "max_keys", DEFAULT_MIGRATION_MAX_KEYS
    )
    if max_keys > MAX_MIGRATION_MAX_KEYS:
        raise ValueError(
            "max_keys must be at most %d, got: %d"
            % (MAX_MIGRATION_MAX_KEYS, max_keys)
        )
    literal = _literal_prefix(pattern)
    ready = []  # (key, line), sorted by key at render time
    overwrite = []  # bounded (key, line)
    overwrite_count = 0
    conflict = []  # bounded (key, line)
    conflict_count = 0
    self_mapped = []  # bounded (key, line)
    self_count = 0
    missing = []  # bounded sorted keys
    missing_count = 0
    total = 0
    for batch in iter_keys(client, pattern, PROMPT_SCAN_BATCH_SIZE):
        for key in batch:
            total += 1
            ttl = client.command("TTL", key)
            if ttl == -2:
                missing_count += 1
                _bounded_insert(
                    missing, key, MAX_MIGRATION_FLAGGED_LISTED
                )
                continue
            try:
                kind, size_value, size, _sample = _inspect_key(client, key)
            except ValueError:
                # The key vanished between the TTL probe and the type probe.
                missing_count += 1
                _bounded_insert(
                    missing, key, MAX_MIGRATION_FLAGGED_LISTED
                )
                continue
            target = target_prefix + key[len(literal):]
            if ttl == -1:
                ttl_text = "no expiry"
            else:
                ttl_text = "expires in %s" % _format_ttl(ttl)
            large = (
                (kind == "string" and size_value >= HEALTH_BIG_STRING_BYTES)
                or (kind != "string"
                    and size_value >= HEALTH_BIG_CONTAINER_ELEMENTS)
            )
            source_text = "%s, %s, %s" % (kind, size, ttl_text)
            if large:
                source_text += ", large — move one at a time"
            if target == key:
                self_count += 1
                self_note = ""
                if kind == "list":
                    # kv_rename with source and destination the same
                    # key errors instead of moving it, so a
                    # self-mapped key must never be moved.
                    self_note = (
                        " — already in place, do not call kv_rename "
                        "with source and destination the same key"
                    )
                _bounded_insert(
                    self_mapped,
                    (key, "- %s → %s (%s; the target is the key "
                     "itself%s)"
                     % (key, target, source_text, self_note)),
                    MAX_MIGRATION_FLAGGED_LISTED,
                )
                continue
            # Every ready key moves with one atomic kv_rename call,
            # whatever type it holds: the rename keeps the TTL and
            # deletes the source, so there is no kv_del and no
            # kv_expire step.
            ready_line = (
                "- %s → %s (%s; move it with one kv_rename call — "
                "source %r, destination %r — atomic, keeps the TTL, "
                "deletes the source)"
                % (key, target, source_text, key, target)
            )
            if client.command("EXISTS", target) == 0:
                ready.append((key, ready_line))
                continue
            target_ttl = client.command("TTL", target)
            if target_ttl == -2:
                # The target expired between EXISTS and TTL: it is
                # effectively free now.
                ready.append((key, ready_line))
                continue
            try:
                target_kind, _t_size, target_size, _s = _inspect_key(
                    client, target
                )
            except ValueError:
                # The target vanished between EXISTS and the type probe.
                ready.append((key, ready_line))
                continue
            if target_ttl == -1:
                target_ttl_text = "no expiry"
            else:
                target_ttl_text = (
                    "expires in %s" % _format_ttl(target_ttl)
                )
            target_text = "%s, %s, %s" % (
                target_kind, target_size, target_ttl_text
            )
            flagged_line = (
                "- %s → %s (source: %s; target exists: %s)"
                % (key, target, source_text, target_text)
            )
            if target_kind == kind:
                overwrite_count += 1
                _bounded_insert(
                    overwrite, (key, flagged_line),
                    MAX_MIGRATION_FLAGGED_LISTED,
                )
            else:
                conflict_count += 1
                _bounded_insert(
                    conflict, (key, flagged_line),
                    MAX_MIGRATION_FLAGGED_LISTED,
                )
    ready.sort()
    plan_ready = ready[:max_keys]
    not_covered = len(ready) - len(plan_ready)
    lines = [
        "Key migration plan (pattern %r → prefix %r)."
        % (pattern, target_prefix),
        "",
        "Total keys scanned: %d" % total,
        "Plan covers %d ready key(s); %d more ready keys are outside "
        "the cap of %d." % (len(plan_ready), not_covered, max_keys),
    ]
    lines.extend([
        "",
        "Ready (%d) — the target name is free, safe to migrate:"
        % len(plan_ready),
    ])
    if plan_ready:
        lines.extend(line for _key, line in plan_ready)
        if not_covered:
            lines.append(
                "... and %d more ready keys not covered by the cap"
                % not_covered
            )
    else:
        lines.append("(none)")
    flagged_sections = [
        (
            overwrite, overwrite_count,
            "Overwrite (%d) — the target exists with the same type; "
            "migrating would destroy its current contents:",
            "overwrite",
        ),
        (
            conflict, conflict_count,
            "Conflict (%d) — the target exists with a different type; "
            "do not migrate until resolved:",
            "conflict",
        ),
        (
            self_mapped, self_count,
            "Maps onto itself (%d) — the target name equals the source "
            "key; check the pattern and target prefix:",
            "self-mapping",
        ),
    ]
    for members, count, header, label in flagged_sections:
        lines.extend(["", header % count])
        if members:
            lines.extend(line for _key, line in members)
            if count > MAX_MIGRATION_FLAGGED_LISTED:
                lines.append(
                    "... and %d more %s keys" % (
                        count - MAX_MIGRATION_FLAGGED_LISTED, label
                    )
                )
        else:
            lines.append("(none)")
    lines.extend([
        "",
        "Missing or expired (%d) — gone while scanning, skip:"
        % missing_count,
    ])
    if missing:
        lines.extend("- %s" % key for key in missing)
        if missing_count > MAX_MIGRATION_FLAGGED_LISTED:
            lines.append(
                "... and %d more" % (
                    missing_count - MAX_MIGRATION_FLAGGED_LISTED
                )
            )
    else:
        lines.append("(none)")
    lines.extend([
        "",
        "Produce the migration steps for the ready keys, in the "
        "order listed above, one key at a time. For a ready key, "
        "move it with one kv_rename call — source the key, "
        "destination the target name — whatever type it holds: the "
        "rename is atomic, keeps the source's TTL, and deletes the "
        "source, so there is no read plus a write, no kv_expire "
        "step, and no kv_del step. Never read the value out and "
        "re-write it under the target name: that was the old plan "
        "from before cinder had RENAME, and it is not atomic. "
        "Before each rename, re-check the target with kv_exists: "
        "the audit found it free, but a key can have appeared "
        "under that name since, and kv_rename would overwrite it "
        "whatever it held — skip the key and re-audit if the "
        "target is taken now. After each rename, verify with "
        "kv_exists on the source (it must be 0) and on the target "
        "(it must be 1) and kv_ttl on the target (it must match "
        "the audited TTL, ticked down a little); for a list key "
        "also check kv_llen on the target against the audited "
        "element count. A rename either happens whole or not at "
        "all: if kv_rename errors with \"no such key\", the source "
        "expired or was deleted between the audit and the move — "
        "skip it and re-audit. The renames can run as one "
        "kv_batch call, one op per key. For each overwrite "
        "key, say what to check before migrating it — read the "
        "target's value, decide which copy wins, and back the loser "
        "up — and if the source wins, one kv_rename overwrites "
        "the target whatever it held, whatever its type, so there "
        "is nothing to delete first; if both copies must survive, "
        "use kv_copy with replace: true instead and leave the "
        "source where it is. For each conflict key, say what has "
        "to change before it can migrate at all: a rename would "
        "overwrite the target regardless of its type, so a "
        "conflict is still a stop, not a rename. "
        "A self-mapped key is already at its target name and needs "
        "no move at all — never call kv_rename with source and "
        "destination the same key, that errors instead of moving "
        "it. Move large keys one at a time, in a quiet window. Do "
        "not print any value anywhere. Each move is one atomic "
        "kv_rename, so a key cannot change mid-move — but the "
        "audit and the move are not one step: a key can change, "
        "expire, or be deleted between the audit and the rename, "
        "and a new key can appear under a target name the audit "
        "found free, so re-check the target just before renaming "
        "and skip any key whose state changed, and do not migrate "
        "keys that are being written concurrently. This plan "
        "renames keys within this cinder instance; moving keys to "
        "another server needs the same steps run against that "
        "server, and this server cannot check whether the target "
        "names exist there. "
        "Do not run anything yourself: nothing in this plan has "
        "changed the keyspace yet.",
    ])
    return {
        "description": _prompt_def("key-migration")["description"],
        "messages": [
            {"role": "user", "content": {"type": "text", "text": "\n".join(lines)}},
        ],
    }
