"""Minimal RESP client for talking to cinder over a plain socket.

No external dependencies: commands are encoded as arrays of bulk strings
and replies are parsed by hand. Only the reply types cinder sends are
supported: simple strings (+), errors (-), integers (:), bulk strings ($)
and arrays (*).
"""

import socket


class RespError(Exception):
    """An error reply (-ERR ...) from the server."""


class ConnectionError(Exception):
    """The server could not be reached or the connection broke."""


class TransactionAbortedError(RespError):
    """EXEC answered a nil array: a watched key changed between
    WATCH and EXEC, so the transaction never ran."""


def encode_command(*args):
    """Encode a command as a RESP array of bulk strings."""
    parts = ["*%d\r\n" % len(args)]
    for arg in args:
        raw = arg if isinstance(arg, bytes) else str(arg).encode("utf-8")
        parts.append("$%d\r\n" % len(raw))
        parts.append(raw.decode("latin-1"))
        parts.append("\r\n")
    return "".join(parts).encode("latin-1")


class RespClient:
    """A short-lived RESP connection: one command per call, reconnecting
    as needed. Each call opens a fresh socket so a dropped connection
    never leaves the client in a half-open state."""

    def __init__(self, host="127.0.0.1", port=6379, timeout=5.0,
                 user=None, password=None):
        self.host = host
        self.port = port
        self.timeout = timeout
        # Credentials for a cinder started with --requirepass
        # (0.132.0): when a password is configured, every fresh
        # connection authenticates with AUTH <user> <password>
        # before anything else, since an unauthenticated
        # connection answers NOAUTH to everything but AUTH, HELLO,
        # QUIT, and RESET. The user defaults to "default", cinder's
        # one user; the two-argument form also answers OK on a
        # server with no password configured (the default user is
        # nopass there), so configuring a password against an
        # unprotected server is harmless. A wrong password fails
        # the call with cinder's WRONGPASS instead of a NOAUTH on
        # the real command.
        self.user = user or "default"
        self.password = password

    def _authenticate(self, sock, reader):
        if self.password is not None:
            self._send_command(
                sock, reader, "AUTH", self.user, self.password)

    def command(self, *args):
        try:
            sock = socket.create_connection(
                (self.host, self.port), timeout=self.timeout
            )
        except OSError as exc:
            raise ConnectionError(
                "cinder is not reachable at %s:%d (%s)"
                % (self.host, self.port, exc)
            ) from exc
        try:
            reader = sock.makefile("rb")
            self._authenticate(sock, reader)
            sock.sendall(encode_command(*args))
            return self._read_reply(reader)
        except OSError as exc:
            raise ConnectionError("connection to cinder broke: %s" % exc) from exc
        finally:
            sock.close()

    def command_marker(self, commands):
        """Pipeline several commands on one fresh connection and
        read exactly one reply: the last command's.

        For CLIENT REPLY OFF / SKIP (cinder 0.137.0), which by
        design answer nothing themselves — OFF suppresses every
        later reply until REPLY ON, SKIP suppresses exactly the
        next command's — so a plain command() would wait out the
        socket timeout and report failure for a command cinder
        accepted. The caller appends a marker whose reply is the
        one expected back (REPLY ON, with a sacrificial PING
        ahead of it to absorb a SKIP), so acceptance is verified
        by a real reply instead of assumed, and a refusal that is
        answered — NOAUTH on a --requirepass server, where the
        command never runs and nothing is suppressed — raises
        RespError as usual. The connection closes when this
        returns, so any reply state set on it dies with the call,
        like every other per-connection state on this bridge."""
        try:
            sock = socket.create_connection(
                (self.host, self.port), timeout=self.timeout
            )
        except OSError as exc:
            raise ConnectionError(
                "cinder is not reachable at %s:%d (%s)"
                % (self.host, self.port, exc)
            ) from exc
        try:
            reader = sock.makefile("rb")
            self._authenticate(sock, reader)
            sock.sendall(b"".join(
                encode_command(*argv) for argv in commands))
            return self._read_reply(reader)
        except OSError as exc:
            raise ConnectionError("connection to cinder broke: %s" % exc) from exc
        finally:
            sock.close()

    def transaction(self, commands, watch=None):
        """Run several commands as one MULTI/EXEC transaction on a
        single connection and return the EXEC array, one reply per
        command, in order. A command that fails at EXEC time comes
        back as a RespError instance in its slot instead of raising,
        like real Redis: the rest of the transaction still ran. A
        queue-time failure (a command cinder refuses to queue) sends
        DISCARD and raises, so nothing runs. With `watch` — a list
        of key names — WATCH is sent first, on this same connection,
        and an EXEC that returns a nil array — a watched key changed
        between WATCH and EXEC — raises TransactionAbortedError
        instead of returning anything, so the caller can tell an
        abort apart from a queue-time failure: nothing ran. The
        watch is cleared by EXEC or DISCARD either way, and by the
        socket closing when anything raises here."""
        try:
            sock = socket.create_connection(
                (self.host, self.port), timeout=self.timeout
            )
        except OSError as exc:
            raise ConnectionError(
                "cinder is not reachable at %s:%d (%s)"
                % (self.host, self.port, exc)
            ) from exc
        reader = sock.makefile("rb")
        try:
            self._authenticate(sock, reader)
            if watch:
                if self._send_command(sock, reader, "WATCH", *watch) != "OK":
                    raise RespError("WATCH was not accepted")
            if self._send_command(sock, reader, "MULTI") != "OK":
                raise RespError("MULTI was not accepted")
            for argv in commands:
                try:
                    queued = self._send_command(sock, reader, *argv)
                except RespError as exc:
                    # Cinder refused to queue this command: discard
                    # the rest so nothing runs, then report it.
                    try:
                        self._send_command(sock, reader, "DISCARD")
                    except (RespError, ConnectionError, OSError):
                        pass
                    # Name the command only, never its arguments:
                    # an AUTH password must not ride out in an
                    # error message.
                    raise RespError(
                        "command was not queued: %s (%s)"
                        % (argv[0], exc)
                    ) from exc
                if queued != "QUEUED":
                    self._send_command(sock, reader, "DISCARD")
                    raise RespError(
                        "command was not queued: %s" % (argv[0],)
                    )
            results = self._send_command(sock, reader, "EXEC")
            if results is None:
                raise TransactionAbortedError(
                    "transaction aborted (nil EXEC reply: a watched "
                    "key changed)")
            if not isinstance(results, list):
                raise ConnectionError(
                    "EXEC returned an unexpected reply: %r" % (results,)
                )
            return results
        except OSError as exc:
            raise ConnectionError("connection to cinder broke: %s" % exc) from exc
        finally:
            sock.close()

    def _send_command(self, sock, reader, *args):
        """Send one command on an already-open socket and read its
        reply. Used by transaction(); command() is the one-shot
        equivalent that opens its own socket."""
        sock.sendall(encode_command(*args))
        return self._read_reply(reader)

    def ping(self):
        return self.command("PING") == "PONG"

    def _read_reply(self, reader, nested=False):
        """Read one RESP reply. A top-level error raises RespError;
        an error nested inside an array comes back as a RespError
        instance in its slot instead, so an EXEC array can carry a
        failed op without losing the replies that follow it."""
        line = reader.readline()
        if not line:
            raise ConnectionError("cinder closed the connection")
        prefix, rest = line[:1], line[1:].rstrip(b"\r\n")
        if prefix == b"+":
            return rest.decode("utf-8", "replace")
        if prefix == b"-":
            error = RespError(rest.decode("utf-8", "replace"))
            if nested:
                return error
            raise error
        if prefix == b":":
            return int(rest)
        if prefix == b"$":
            length = int(rest)
            if length == -1:
                return None
            data = reader.read(length + 2)[:length]
            return data.decode("utf-8", "replace")
        if prefix == b"*":
            count = int(rest)
            if count == -1:
                return None
            return [self._read_reply(reader, nested=True) for _ in range(count)]
        raise ConnectionError("unexpected RESP reply prefix: %r" % prefix)
