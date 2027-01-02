"""Resource definitions for cinder-mcp.

Resources are read-only URIs an MCP client can fetch, as opposed to
tools which are actions. Each resource maps to a cinder command whose
output is returned as text. cinder://info samples cinder's INFO output
— `cinder://info?section=<name>` returns just one `# Section` block
(repeat the parameter, or comma-separate names, for several blocks
at once, as cinder 0.146.0's INFO [section ...] accepts), asking
cinder for those sections server-side and extracting them
client-side too, so an older cinder that ignores the arguments
answers the same; cinder://key/<key> exposes one key's value and type as
JSON;
cinder://stream/<key> exposes one stream's summary and newest
entries as JSON; cinder://pending/<key>/<group> exposes one
consumer group's pending entries as JSON; cinder://group/<key>/<group>
exposes one consumer group at a glance — its XINFO GROUPS summary,
its consumers from XINFO CONSUMERS, and its pending entries — as JSON.

The key resource works out the type by probing — GET succeeds for
strings, otherwise LLEN / SCARD / HLEN / ZCARD / XLEN are tried in
turn and the first one that does not answer WRONGTYPE names the
type — because it needs the value or length anyway, not just the
type name cinder's TYPE (since 0.98.0) would give. A missing key is
a not-found error, not an empty resource.
"""

import json
from urllib.parse import parse_qs, unquote, urlparse

from .metrics import ToolMetrics
from .resp import RespError
from .tools import (_xinfo_consumers_result, _xinfo_groups_result,
                    _xinfo_stream_result, _xpending_result, _xrange_result)
from .watch import KeyspaceWatch

INFO_URI = "cinder://info"
METRICS_URI = "cinder://metrics"
CHANGES_URI = "cinder://changes"
KEY_URI_PREFIX = "cinder://key/"
STREAM_URI_PREFIX = "cinder://stream/"
PENDING_URI_PREFIX = "cinder://pending/"
GROUP_URI_PREFIX = "cinder://group/"

# The most entries one cinder://stream/<key> read returns, newest
# first. A stream can be far longer than a resource read should
# dump, so the tail is bounded and the count is capped.
DEFAULT_STREAM_ENTRIES = 100
MAX_STREAM_ENTRIES = 1000

RESOURCES = [
    {
        "uri": INFO_URI,
        "name": "Server info",
        "description": (
            "Cinder server info: version, uptime, commands processed, "
            "connections received and network byte counters, "
            "key count, keyspace hit/miss and expired/evicted "
            "counters, per-command commandstats (cinder 0.147.0, "
            "failed_calls since 0.149.0, "
            "rejected_calls since 0.150.0), "
            "per-error-code errorstats (0.148.0) and "
            "per-command latencystats percentiles "
            "(0.151.0), live connected/blocked client "
            "counts (0.153.0; tracking_clients since 0.154.0, "
            "watching_clients since 0.155.0, "
            "total_watching_keys since 0.156.0, "
            "total_blocking_keys since 0.157.0, "
            "total_blocking_keys_on_nokey since 0.158.0, live-verified, "
            "clients_in_timeout_table since 0.159.0, live-verified, "
            "client_recent_max_input_buffer since 0.160.0, live-verified, "
            "client_recent_max_output_buffer since 0.161.0, live-verified), "
            "instantaneous ops/input/output rates, "
            "replication-sync, "
            "error-reply, read/write event and "
            "eventloop cycle/duration counters "
            "in the stats section "
            "(instantaneous_ops_per_sec since 0.165.0, "
            "live-verified; instantaneous_input_kbps / "
            "instantaneous_output_kbps since 0.166.0, "
            "live-verified; sync_full / sync_partial_ok / "
            "sync_partial_err since 0.163.0, "
            "live-verified; total_error_replies since "
            "0.164.0, live-verified; "
            "total_reads_processed / "
            "total_writes_processed since 0.162.0, "
            "live-verified; eventloop_cycles since "
            "0.167.0, live-verified; "
            "eventloop_duration_sum since 0.168.0, "
            "live-verified; "
            "eventloop_duration_cmd_sum since 0.169.0, "
            "live-verified; "
            "instantaneous_eventloop_cycles_per_sec "
            "since 0.170.0, live-verified; "
            "instantaneous_eventloop_duration_usec "
            "since 0.171.0, live-verified; "
            "tracking_total_keys / "
            "tracking_total_items since 0.172.0, "
            "live-verified; "
            "tracking_total_prefixes since 0.173.0, "
            "live-verified; unexpected_error_replies "
            "since 0.174.0, live-verified; "
            "dump_payload_sanitizations since "
            "0.175.0, live-verified; "
            "total_net_repl_input_bytes / "
            "total_net_repl_output_bytes since "
            "0.176.0, live-verified; "
            "instantaneous_input_repl_kbps / "
            "instantaneous_output_repl_kbps since "
            "0.177.0, live-verified; "
            "concurrent_connections_peak since "
            "0.178.0, live-verified; "
            "rdb_saves since "
            "0.179.0, live-verified; "
            "rdb_changes_since_last_save since "
            "0.180.0, live-verified; "
            "rdb_last_bgsave_time_sec since "
            "0.181.0, live-verified; "
            "rdb_current_bgsave_time_sec since "
            "0.182.0, live-verified; "
            "rdb_last_cow_size since "
            "0.183.0, live-verified; "
            "rdb_last_load_keys_expired since "
            "0.184.0, live-verified; "
            "rdb_last_load_keys_loaded since "
            "0.185.0, live-verified; "
            "aof_enabled since "
            "0.186.0, live-verified; "
            "aof_rewrite_in_progress since "
            "0.187.0, live-verified; "
            "aof_rewrite_scheduled since "
            "0.188.0, live-verified; "
            "aof_last_rewrite_time_sec since "
            "0.189.0, live-verified; "
            "aof_current_rewrite_time_sec since "
            "0.190.0, live-verified; "
            "aof_last_bgrewrite_status since "
            "0.191.0, live-verified), "
            "and AOF fsync policy. Appends this server's "
            "per-tool latency metrics for the current session. Pass "
            "?section=<name> (server, clients, stats, keyspace, "
            "replication, commandstats, latencystats or "
            "errorstats; repeat it or comma-separate names for "
            "several sections at once, answered in cinder's "
            "canonical order) for just those sections instead of "
            "the whole output, filtered server-side since cinder "
            "0.146.0 — the section read carries no metrics "
            "appendix."
        ),
        "mimeType": "text/plain",
    },
    {
        "uri": METRICS_URI,
        "name": "Tool metrics",
        "description": (
            "Per-tool call counts, error counts and mean/p50/p95 "
            "latency in milliseconds for this server session, as JSON, "
            "with each tool's warn/slow latency budget, its warn/slow/"
            "ok status, and how many samples crossed each threshold."
        ),
        "mimeType": "application/json",
    },
    {
        "uri": CHANGES_URI,
        "name": "Keyspace changes",
        "description": (
            "Keys added, changed or removed since a checkpoint, as "
            "JSON. The first read (no since query) reports every "
            "current key as added and returns a checkpoint; poll "
            "again as cinder://changes?since=<checkpoint> to get only "
            "what moved. Checkpoints older than the last 16 reads "
            "are forgotten — then re-read without since to re-baseline. "
            "A key whose TTL changed but whose value did not is not "
            "reported as changed."
        ),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": KEY_URI_PREFIX + "{key}",
        "name": "Key value",
        "description": (
            "The value and type of a single key, as JSON. "
            "Returns a not-found error when the key does not exist."
        ),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": STREAM_URI_PREFIX + "{key}",
        "name": "Stream",
        "description": (
            "A stream at a glance, as JSON: its length, top ID, "
            "highest trimmed ID, entries ever added, group count, "
            "first and last entries, and its newest entries first "
            "(at most 100 by default; pass ?count=n, 1 to 1000, "
            "for more or fewer). Returns a not-found error when "
            "the key does not exist, and fails on a key that is "
            "not a stream."
        ),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": PENDING_URI_PREFIX + "{key}/{group}",
        "name": "Pending entries",
        "description": (
            "One consumer group's pending entries, as JSON: the "
            "pending count, lowest and highest pending IDs, one "
            "count per consumer that has anything pending, and "
            "the pending entries themselves in ID order "
            "(at most 100 by default; pass ?count=n, 1 to 1000, "
            "for more or fewer). A missing key or a group that "
            "does not exist fails with NOGROUP, and a key that "
            "is not a stream fails with WRONGTYPE. A slash "
            "inside the key or the group must be %2F-encoded, "
            "since the first unencoded slash separates the two."
        ),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": GROUP_URI_PREFIX + "{key}/{group}",
        "name": "Consumer group",
        "description": (
            "One consumer group at a glance, as JSON: its XINFO "
            "GROUPS summary (consumer count, pending count, last "
            "delivered ID, entries read), its consumers from XINFO "
            "CONSUMERS (name, pending count, live idle and inactive "
            "times in milliseconds), the lowest and highest pending "
            "IDs, and the pending entries themselves in ID order "
            "(at most 100 by default; pass ?count=n, 1 to 1000, "
            "for more or fewer). A missing key or a group that "
            "does not exist fails with NOGROUP, and a key that "
            "is not a stream fails with WRONGTYPE. A slash "
            "inside the key or the group must be %2F-encoded, "
            "since the first unencoded slash separates the two."
        ),
        "mimeType": "application/json",
    },
]


def read_resource(client, uri, metrics=None, watch=None):
    """Read one resource from cinder. Returns a content dict with uri,
    mimeType and text, as the MCP spec requires for resources/read.
    The watch is the server's per-session KeyspaceWatch; a fresh one
    is created when none is given, so a bare read still works but
    only ever baselines."""
    if uri == INFO_URI or uri.startswith(INFO_URI + "?"):
        sections = _info_sections(uri)
        if sections is not None:
            # Ask cinder for just these sections (server-side
            # since 0.146.0, several at once); an older
            # cinder ignores the arguments and answers
            # everything it has, and the extraction below
            # picks the blocks out either way, in the
            # reply's (canonical) order. No metrics appendix
            # — that belongs to the full read.
            wanted = [name.strip().lower()
                      for name in sections]
            text = client.command("INFO", *wanted)
            if text is None:
                raise ValueError("cinder returned no INFO output")
            if any(name in ("all", "default", "everything")
                   for name in wanted):
                return {"uri": uri, "mimeType": "text/plain",
                        "text": text.rstrip("\r\n") + "\r\n"}
            try:
                return {"uri": uri, "mimeType": "text/plain",
                        "text": _extract_info_sections(
                            text, sections)}
            except ValueError:
                # A name cinder does not emit contributed
                # nothing to the filtered reply (an
                # all-unknown ask answers empty), so the
                # reply alone cannot name every section
                # there is; one bare INFO on the error path
                # names them all in the error.
                whole = client.command("INFO") or ""
                return {"uri": uri, "mimeType": "text/plain",
                        "text": _extract_info_sections(
                            whole, sections)}
        text = client.command("INFO")
        if text is None:
            raise ValueError("cinder returned no INFO output")
        if metrics is None:
            metrics = ToolMetrics()
        text = text.rstrip("\r\n") + "\r\n" + metrics.render_text() + "\r\n"
        return {"uri": uri, "mimeType": "text/plain", "text": text}
    if uri == METRICS_URI:
        if metrics is None:
            metrics = ToolMetrics()
        return {
            "uri": uri,
            "mimeType": "application/json",
            "text": json.dumps(metrics.snapshot()),
        }
    if uri == CHANGES_URI or uri.startswith(CHANGES_URI + "?"):
        if watch is None:
            watch = KeyspaceWatch()
        return {
            "uri": uri,
            "mimeType": "application/json",
            "text": json.dumps(watch.read(client, _changes_since(uri))),
        }
    if uri.startswith(KEY_URI_PREFIX):
        return _read_key_resource(client, uri)
    if uri.startswith(STREAM_URI_PREFIX):
        return _read_stream_resource(client, uri)
    if uri.startswith(PENDING_URI_PREFIX):
        return _read_pending_resource(client, uri)
    if uri.startswith(GROUP_URI_PREFIX):
        return _read_group_resource(client, uri)
    raise ValueError("unknown resource: %s" % uri)


def _changes_since(uri):
    """The checkpoint from a cinder://changes?since=<n> URI, or None
    for a plain cinder://changes read (baseline)."""
    query = urlparse(uri).query
    raw = parse_qs(query).get("since")
    if not raw:
        return None
    try:
        since = int(raw[0])
    except ValueError:
        raise ValueError("cinder://changes since must be a number: %s" % raw[0])
    if since < 1:
        raise ValueError("cinder://changes since must be at least 1")
    return since


def _info_sections(uri):
    """The ?section=<name> values of a cinder://info URI, or
    None for a plain read. The parameter may repeat and each
    value may comma-separate names, so
    ?section=keyspace&section=server and
    ?section=keyspace,server both ask for two sections, as
    cinder 0.146.0's INFO [section ...] accepts several at
    once. Names are matched case-insensitively against the
    `# Name` headers in cinder's INFO output; an empty name
    fails, and at most 16 names may be asked for (cinder
    emits eight sections plus the all/default/everything
    aliases)."""
    query = urlparse(uri).query
    raw = parse_qs(query).get("section")
    if not raw:
        return None
    sections = []
    for value in raw:
        for name in value.split(","):
            name = name.strip()
            if not name:
                raise ValueError(
                    "cinder://info section must not be empty")
            sections.append(name)
    if len(sections) > 16:
        raise ValueError(
            "cinder://info takes at most 16 sections")
    return sections


def _extract_info_sections(text, sections):
    """The named `# Section` blocks of cinder's INFO output,
    headers and bodies, as cinder printed them, in the
    reply's order (cinder 0.146.0 answers canonical
    server/clients/stats/keyspace/replication/
    commandstats/latencystats/errorstats order whatever
    order they were asked in, duplicates collapsed). The
    sections are asked for server-side, but an older cinder
    answers the whole output whatever it is given, so the
    blocks are picked out here either way. Section names
    are matched case-insensitively against the headers
    actually present, so a cinder that grows a section
    grows what can be read; a name that matches nothing
    fails, naming the sections there are."""
    blocks = []
    current = None
    for line in text.splitlines():
        if line.startswith("# "):
            current = (line[2:].strip(), [line])
            blocks.append(current)
        elif current is not None:
            current[1].append(line)
    if not blocks:
        raise ValueError("cinder INFO output has no sections")
    wanted = {name.lower() for name in sections}
    present = {name.lower() for name, _ in blocks}
    missing = [name for name in sections
               if name.lower() not in present]
    if missing:
        raise ValueError(
            "cinder://info has no section %r (sections: %s)"
            % (missing[0],
               ", ".join(name for name, _ in blocks)))
    picked = [lines for name, lines in blocks
              if name.lower() in wanted]
    return "\r\n".join(
        "\r\n".join(lines).rstrip("\r\n")
        for lines in picked) + "\r\n"


def _read_key_resource(client, uri):
    key = unquote(uri[len(KEY_URI_PREFIX):])
    if not key:
        raise ValueError("cinder://key/ requires a key")
    if client.command("EXISTS", key) == 0:
        raise ValueError("key not found: %s" % key)
    try:
        value = client.command("GET", key)
    except RespError:
        # Not a string: probe the container types. The first command
        # that does not answer WRONGTYPE names the type.
        for probe, kind in (("LLEN", "list"), ("SCARD", "set"),
                            ("HLEN", "hash"), ("ZCARD", "zset"),
                            ("XLEN", "stream")):
            try:
                length = client.command(probe, key)
            except RespError:
                continue
            return _key_content(uri, key, kind, None, length)
        raise ValueError("key has an unreadable type: %s" % key)
    if value is None:
        # The key expired between EXISTS and GET.
        raise ValueError("key not found: %s" % key)
    return _key_content(uri, key, "string", value)


def _stream_count(uri):
    """The ?count=n of a cinder://stream/<key> URI, defaulting to
    DEFAULT_STREAM_ENTRIES. It must be an integer between 1 and
    MAX_STREAM_ENTRIES — 0 would answer no entries at all, and a
    wider tail would dump an unbounded slice of the stream."""
    query = urlparse(uri).query
    raw = parse_qs(query).get("count")
    if not raw:
        return DEFAULT_STREAM_ENTRIES
    try:
        count = int(raw[0])
    except ValueError:
        raise ValueError(
            "cinder://stream count must be an integer: %s" % raw[0])
    if count < 1 or count > MAX_STREAM_ENTRIES:
        raise ValueError(
            "cinder://stream count must be between 1 and %d, got %d"
            % (MAX_STREAM_ENTRIES, count))
    return count


def _read_stream_resource(client, uri):
    """cinder://stream/<key>[?count=n]: the stream's XINFO STREAM
    summary plus its newest entries first, as JSON. A missing key
    is a not-found error, as for cinder://key/<key>; a key that
    is not a stream fails with WRONGTYPE from XINFO STREAM. The
    entries come from XREVRANGE, so they are newest first — a
    resource reader usually wants the tail, not the head."""
    rest = uri[len(STREAM_URI_PREFIX):]
    key_part, _, _query = rest.partition("?")
    key = unquote(key_part)
    if not key:
        raise ValueError("cinder://stream/ requires a key")
    count = _stream_count(uri)
    if client.command("EXISTS", key) == 0:
        raise ValueError("key not found: %s" % key)
    info = _xinfo_stream_result(client.command("XINFO", "STREAM", key))
    entries = _xrange_result(
        client.command("XREVRANGE", key, "+", "-", "COUNT", str(count))
        or [])
    payload = {"key": key, "type": "stream"}
    payload.update(info)
    payload["entries"] = entries
    return {
        "uri": uri,
        "mimeType": "application/json",
        "text": json.dumps(payload),
    }


def _pending_count(uri):
    """The ?count=n of a cinder://pending/<key>/<group> URI,
    defaulting to DEFAULT_STREAM_ENTRIES — the same bound as
    the stream resource's tail, so a resource read never dumps
    an unbounded slice of a pending list."""
    query = urlparse(uri).query
    raw = parse_qs(query).get("count")
    if not raw:
        return DEFAULT_STREAM_ENTRIES
    try:
        count = int(raw[0])
    except ValueError:
        raise ValueError(
            "cinder://pending count must be an integer: %s" % raw[0])
    if count < 1 or count > MAX_STREAM_ENTRIES:
        raise ValueError(
            "cinder://pending count must be between 1 and %d, got %d"
            % (MAX_STREAM_ENTRIES, count))
    return count


def _read_pending_resource(client, uri):
    """cinder://pending/<key>/<group>[?count=n]: the XPENDING
    summary for one consumer group plus its pending entries in
    ID order, as JSON. A missing key or a group that does not
    exist fails with NOGROUP from XPENDING itself, and a key
    that is not a stream fails with WRONGTYPE. The key and the
    group are split on the first unencoded slash and each is
    URL-decoded, so a slash inside either must be %2F-encoded.
    Read-only, so it changes nothing — the idle times are read
    live, so they grow between reads."""
    rest = uri[len(PENDING_URI_PREFIX):]
    path, _, _query = rest.partition("?")
    key_part, sep, group_part = path.partition("/")
    if not sep or not key_part or not group_part:
        raise ValueError(
            "cinder://pending/ requires a key and a group")
    key = unquote(key_part)
    group = unquote(group_part)
    if not key or not group:
        raise ValueError(
            "cinder://pending/ requires a key and a group")
    count = _pending_count(uri)
    summary = _xpending_result(
        client.command("XPENDING", key, group), False)
    entries = _xpending_result(
        client.command("XPENDING", key, group, "-", "+", str(count))
        or [], True)
    payload = {"key": key, "group": group}
    payload.update(summary)
    payload["entries"] = entries
    return {
        "uri": uri,
        "mimeType": "application/json",
        "text": json.dumps(payload),
    }


def _group_count(uri):
    """The ?count=n of a cinder://group/<key>/<group> URI,
    defaulting to DEFAULT_STREAM_ENTRIES — the same bound as
    the pending resource's entries, so a resource read never
    dumps an unbounded slice of a pending list."""
    query = urlparse(uri).query
    raw = parse_qs(query).get("count")
    if not raw:
        return DEFAULT_STREAM_ENTRIES
    try:
        count = int(raw[0])
    except ValueError:
        raise ValueError(
            "cinder://group count must be an integer: %s" % raw[0])
    if count < 1 or count > MAX_STREAM_ENTRIES:
        raise ValueError(
            "cinder://group count must be between 1 and %d, got %d"
            % (MAX_STREAM_ENTRIES, count))
    return count


def _read_group_resource(client, uri):
    """cinder://group/<key>/<group>[?count=n]: one consumer group
    at a glance, as JSON — its XINFO GROUPS summary, its
    consumers from XINFO CONSUMERS, and its pending entries in
    ID order from the extended XPENDING form. The XPENDING
    summary goes first: it fails with NOGROUP for a missing key
    or group and with WRONGTYPE for a key that is not a stream,
    and it supplies the lowest and highest pending IDs; XINFO
    GROUPS answers an empty list for a missing key, so it cannot
    do that check itself. The key and the group are split on the
    first unencoded slash and each is URL-decoded, so a slash
    inside either must be %2F-encoded. Read-only, so it changes
    nothing — the idle times are read live, so they grow
    between reads."""
    rest = uri[len(GROUP_URI_PREFIX):]
    path, _, _query = rest.partition("?")
    key_part, sep, group_part = path.partition("/")
    if not sep or not key_part or not group_part:
        raise ValueError(
            "cinder://group/ requires a key and a group")
    key = unquote(key_part)
    group = unquote(group_part)
    if not key or not group:
        raise ValueError(
            "cinder://group/ requires a key and a group")
    count = _group_count(uri)
    pending = _xpending_result(
        client.command("XPENDING", key, group), False)
    groups = _xinfo_groups_result(
        client.command("XINFO", "GROUPS", key) or [])
    summary = None
    for candidate in groups:
        if candidate["name"] == group:
            summary = candidate
            break
    if summary is None:
        # XPENDING already proved the group exists, so this
        # should not happen; treat it as the group being gone.
        raise ValueError(
            "cinder://group/ no such consumer group: %s" % group)
    consumers = _xinfo_consumers_result(
        client.command("XINFO", "CONSUMERS", key, group) or [])
    entries = _xpending_result(
        client.command("XPENDING", key, group, "-", "+", str(count))
        or [], True)
    payload = {"key": key, "group": group}
    # The XINFO GROUPS object names the group "name"; the payload
    # already carries it as "group", so drop the duplicate.
    summary = {k: v for k, v in summary.items() if k != "name"}
    payload.update(summary)
    payload["consumer_details"] = consumers
    payload["pending_min_id"] = pending["min_id"]
    payload["pending_max_id"] = pending["max_id"]
    payload["entries"] = entries
    return {
        "uri": uri,
        "mimeType": "application/json",
        "text": json.dumps(payload),
    }


def _key_content(uri, key, kind, value, length=None):
    payload = {"key": key, "type": kind}
    if kind == "string":
        payload["value"] = value
    else:
        # Non-string values are not readable as a single resource
        # value; report the size instead.
        payload["length"] = length
    return {
        "uri": uri,
        "mimeType": "application/json",
        "text": json.dumps(payload),
    }
