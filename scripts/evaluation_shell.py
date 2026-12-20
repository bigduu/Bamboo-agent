#!/usr/bin/python3 -I
"""Example Linux launcher for disposable, single-tenant evaluation workers.

The controller only connects. The task-side server has the same privileges as
the evaluated workload. The socket must be private to one controller/worker
pair and must never be served by the controller.
"""
import array
import json
import os
import select
import signal
import socket
import subprocess
import sys
import threading

ENDPOINT = "/run/bamboo-worker/shell"
PUBLIC = ("BAMBOO_INPUT_COPY", "BAMBOO_COMPARE_PY")
MAX_PACKET = 160 * 1024


def launch(endpoint, cwd, command):
    # Never translate a failed transport into an ordinary negative predicate
    # (exit 1) or disclose the request in a controller traceback.
    try:
        return _launch(endpoint, cwd, command)
    except (OSError, ValueError):
        return 125


def _launch(endpoint, cwd, command):
    request = json.dumps(
        [cwd, command, os.getenv('BAMBOO_EVALUATION_SERVICE') == '1', {k: os.environ[k] for k in PUBLIC if k in os.environ}],
        ensure_ascii=False,
    ).encode()
    if len(request) > MAX_PACKET:
        raise ValueError("oversized evaluation request")
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as conn:
        conn.settimeout(5)
        conn.connect(endpoint)
        rights = array.array("i", [0, 1, 2])
        if conn.sendmsg([request], [(socket.SOL_SOCKET, socket.SCM_RIGHTS, rights)]) != len(request):
            raise OSError("partial evaluation request")
        conn.settimeout(None)
        result = conn.recv(2)
        if len(result) != 1:
            raise OSError("worker disconnected without status")
        return result[0]


def execute(conn):
    rights = array.array("i")
    try:
        conn.settimeout(5)
        raw, controls, flags, _ = conn.recvmsg(MAX_PACKET, socket.CMSG_SPACE(3 * rights.itemsize))
        for level, kind, data in controls:
            if level == socket.SOL_SOCKET and kind == socket.SCM_RIGHTS:
                rights.frombytes(data)
        if flags & (socket.MSG_CTRUNC | socket.MSG_TRUNC) or len(rights) != 3:
            raise ValueError("invalid request")
        cwd, command, service, exposed = json.loads(raw)
        if not os.path.isabs(cwd) or exposed.keys() - set(PUBLIC):
            raise ValueError("invalid worker settings")
        child = subprocess.Popen(
            ["/bin/bash", "--noprofile", "--norc", "-c", command],
            cwd=cwd,
            env={**os.environ, **exposed},
            start_new_session=True,
            stdin=rights[0], stdout=rights[1], stderr=rights[2],
        )
    finally:
        for fd in rights:
            os.close(fd)
    # The launcher's lifetime is owned by Bamboo. Loss of that handle
    # cancels the live command group, including a pipeline awaiting input.
    # Keep the leader waitable until cleanup so its group ID cannot be
    # recycled. A background job can still be alive after its shell exits.
    disconnected = False
    keep = False
    try:
        flags = os.WEXITED | os.WNOHANG | os.WNOWAIT
        while os.waitid(os.P_PID, child.pid, flags) is None:
            if select.select([conn], [], [], 0.05)[0]:
                disconnected = True
                break
        if not disconnected and service is True:
            status = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOWAIT)
            keep = status.si_code == os.CLD_EXITED and status.si_status == 0
    finally:
        if not keep:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        code = child.wait()
    if disconnected:
        return
    conn.sendall(bytes([code if code >= 0 else 128 - code]))


def handle(conn):
    with conn:
        try:
            execute(conn)
        except (OSError, TypeError, ValueError, AttributeError):
            # No launcher fallback or raw exception containing request data.
            return


def serve(endpoint):
    # Each job has a new volume. Refuse to replace an existing worker.
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as sock:
        sock.bind(endpoint)
        os.chmod(endpoint, 0o600)
        sock.listen(64)
        while True:
            conn, _ = sock.accept()
            threading.Thread(target=handle, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    if sys.argv[1:] == ["--serve"]:
        serve(ENDPOINT)
    elif len(sys.argv) == 3:
        sys.exit(launch(ENDPOINT, *sys.argv[1:]))
    else:
        sys.exit("expected --serve on the worker or CWD COMMAND on the controller")
