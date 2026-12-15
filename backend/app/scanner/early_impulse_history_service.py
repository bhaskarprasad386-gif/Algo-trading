"""Root-peer authenticated Unix stream transport for non-authoritative history.

The socket-activated service receives a connected FD, not broker credentials.
One HistoryEngine per connection, bounded framed messages, no reconnect or
fallback after ambiguity. Explicit retirement releases engine state before
acknowledgement; absence of ACK leaves retirement unconfirmed.
"""
import socket
import struct
from time import monotonic

from .early_impulse_feature_process import _read, _write, _remaining
from .early_impulse_history_process import (
    HistoryTransportUnavailable, transport_interrupted,
)
from .early_impulse_checkpoint_ipc import CheckpointHistorySession, CHECKPOINT_COMMANDS

SOCKET_PATH = "/run/algo-impulse-history.sock"
PEER = struct.Struct("3i")


def _verify_peer(sock, uid):
    _, actual_uid, _ = PEER.unpack(sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, PEER.size))
    if actual_uid != uid:
        raise PermissionError("untrusted history IPC peer")


def serve_connection(sock, *, allowed_uid=0):
    # Linux credentials are supplied by the kernel, never by a request.
    _verify_peer(sock, allowed_uid)
    engine = None
    expected = 1
    while True:
        try:
            request = _read(sock)
        except (EOFError, OSError, ValueError):
            return
        try:
            if not isinstance(request, dict) or type(request.get("id")) is not int or request["id"] != expected:
                raise ValueError("history request sequence")
            command, args = request["command"], request["args"]
            if not isinstance(args, dict):
                raise ValueError("history args")
            if command == "retire" and not args:
                engine = None
                _write(sock, {"id":expected,"result":{"retired":True}},monotonic()+2)
                return
            if expected == 1:
                if command != "setup":
                    raise ValueError("explicit bootstrap required")
                engine = CheckpointHistorySession()
            elif command == "setup":
                raise ValueError("one engine per connection")
            result = engine.command(command,args)
            _write(sock, {"id":expected,"result":result},monotonic()+2)
            expected += 1
        except Exception:
            try:
                _write(sock, {"id":expected,"error":"HISTORY_SERVICE_FENCED"},monotonic()+.5)
            except (OSError,ValueError):
                pass
            return


class HistoryServiceClient:
    """One authenticated connection; failure never silently recreates history."""

    def __init__(self, *, path=SOCKET_PATH, expected_uid=0, timeout=1., startup_timeout=5.):
        if not 0 < timeout <= startup_timeout <= 10:
            raise ValueError("invalid history service timeout")
        self.path,self.expected_uid=path,expected_uid
        self.timeout,self.startup_timeout=timeout,startup_timeout
        self._socket=None
        self.requests=0
        self.fenced=False
        self.closed=False
        self.retirement_confirmed=True

    def _disconnect(self):
        sock,self._socket=self._socket,None
        if sock is not None:
            sock.close()

    def request(self, command, **args):
        if self.fenced or self.closed:
            raise RuntimeError("history service fenced or closed")
        if command not in ("setup","consume","consume_sequenced","snapshot",*CHECKPOINT_COMMANDS):
            raise ValueError("unsupported history service command")
        self.requests+=1
        try:
            cold=self._socket is None
            deadline=monotonic()+(self.startup_timeout if cold else self.timeout)
            if cold:
                if self.requests!=1 or command!="setup":
                    raise RuntimeError("explicit bootstrap required")
                self._socket=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM)
                self._socket.settimeout(_remaining(deadline))
                self._socket.connect(self.path)
                # A connected but unacknowledged service is ambiguous.
                self.retirement_confirmed=False
                _verify_peer(self._socket,self.expected_uid)
            elif command=="setup":
                raise ValueError("one engine per connection")
            result=self._exchange(command,args,deadline)
            if command in ("consume","consume_sequenced"):
                events=args["events"]
                if (not isinstance(result,list) or len(result)!=len(events) or any(
                    not isinstance(row,dict) or row.get("sequence")!=event["sequence"]
                    or (command=="consume_sequenced" and row.get("journal_sequence")!=event["journal_sequence"])
                    for row,event in zip(result,events))):
                    raise RuntimeError("incomplete service result")
            return result
        except Exception as exc:
            self.fenced=True
            self._disconnect()
            if transport_interrupted(exc):
                raise HistoryTransportUnavailable(
                    "history service fenced; transport interrupted") from exc
            raise RuntimeError("history service fenced; no fallback") from exc

    def _exchange(self,command,args,deadline):
        _write(self._socket,{"id":self.requests,"command":command,"args":args},deadline)
        reply=_read(self._socket,deadline)
        if (type(reply) is not dict or set(reply)!={"id","result"}
                or type(reply["id"]) is not int or reply["id"]!=self.requests):
            raise RuntimeError("history service response contract")
        return reply["result"]

    def close(self):
        if self.closed:
            return
        self.closed=True
        try:
            if self._socket is not None and not self.fenced:
                self.requests+=1
                receipt=self._exchange("retire",{},monotonic()+self.timeout)
                # Python equality accepts 1 == True. Retirement is a safety
                # authority boundary: require the exact boolean ACK schema.
                self.retirement_confirmed=(type(receipt) is dict and set(receipt)=={"retired"}
                    and receipt["retired"] is True)
        except Exception:
            self.retirement_confirmed=False
        finally:
            self._disconnect()


def main():
    # StandardInput=socket with Accept=yes provides the connected Unix stream.
    # No listener creation, no inherited broker environment.
    with socket.socket(fileno=0) as sock:
        serve_connection(sock)


if __name__=="__main__":
    main()
