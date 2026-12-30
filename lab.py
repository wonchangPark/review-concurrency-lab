"""Independent, synthetic review admission lab. Uses pre-existing local Docker images only."""
import contextlib
import os
import secrets
import subprocess as sp
import time

PG = "postgres:17.4"
REDIS = os.environ.get("LAB_REDIS_IMAGE", "redis:8.0.2")
SOCKET = "/tmp/review-test.sock"


def cli(*args):
    return sp.check_output(["docker", *args], text=True, timeout=45).strip()


def check(ok, why):
    if not ok:
        raise RuntimeError(why)


@contextlib.contextmanager
def temporary(*args):
    cid = cli("run", "--pull=never", "--network=none", "--rm", "--detach", *args)
    try:
        yield cid
    finally:
        cli("stop", "-t", "3", cid)


def until(test, timeout=10):
    started_at = time.monotonic()
    while time.monotonic() - started_at < timeout:
        if test():
            return
        time.sleep(0.03)
    raise TimeoutError("expected state was not observed")


class Session:
    """One permanent psql process per client. Markers separate statements on stdin."""
    def __init__(self, cid):
        self.p = sp.Popen(["docker", "exec", "-i", cid, "psql", "-U", "postgres",
                           "-h", "/var/run/postgresql", "-XqAt", "-v", "ON_ERROR_STOP=1"],
                          stdin=sp.PIPE, stdout=sp.PIPE, text=True, bufsize=1)
        self.pid = int(self.ask("SELECT pg_backend_pid()"))
        self.ask("SET statement_timeout = '25s'; SET idle_in_transaction_session_timeout = '50s'")

    def start(self, sql):
        self.p.stdin.write(sql + ";\n\\echo END_QUERY\n")
        self.p.stdin.flush()

    def read(self):
        out = []
        for line in self.p.stdout:
            if line.rstrip() == "END_QUERY":
                return "\n".join(out)
            out.append(line.rstrip())
        raise RuntimeError("unexpected psql disconnect")

    def ask(self, sql):
        self.start(sql)
        return self.read()

    def close(self):
        self.p.stdin.close()
        self.p.wait(timeout=10)


def run(pg, cache):
    def ready():
        try:
            # Avoid connecting to the temporary server used by the image during initdb.
            return cli("exec", pg, "cat", "/proc/1/comm") == "postgres" and (
                cli("exec", pg, "pg_isready", "-q", "-U", "postgres",
                    "-h", "/var/run/postgresql") == "")
        except sp.CalledProcessError:
            return False

    def redis(*args):
        return cli("exec", cache, "redis-cli", "-s", SOCKET, "--raw", *args)

    until(ready, 35)
    check(redis("PING") == "PONG", "private redis socket unavailable")
    with contextlib.ExitStack() as clients:
        a = Session(pg)
        clients.callback(a.close)
        b = Session(pg)
        clients.callback(b.close)
        check(a.pid != b.pid, "two independent clients are required")
        print("PostgreSQL", a.ask("SHOW server_version").split()[0],
              "| isolation", a.ask("SHOW transaction_isolation"),
              "| sessions", a.pid, b.pid)
        print(next(x for x in redis("INFO", "server").splitlines() if x.startswith("redis_version:")))
        print("Synthetic data, private Unix sockets, no host ports, Docker network=none")
        opened = "phase IN ('waiting','working')"
        q = "SELECT count(*) FROM forms WHERE topic=7 AND " + opened

        def insert(letter):
            return ("WITH saved AS (INSERT INTO forms VALUES (7,'" + letter
                    + "','waiting') ON CONFLICT DO NOTHING RETURNING 1) SELECT count(*) FROM saved")

        def init(index):
            a.ask("DROP TABLE IF EXISTS forms; CREATE TABLE forms "
                  "(topic integer NOT NULL, ref text PRIMARY KEY, phase text NOT NULL)")
            if index:
                a.ask("CREATE UNIQUE INDEX one_open_form ON forms(topic) WHERE " + opened)

        def race(lock, index, expired):
            init(index)
            key = "scope-" + secrets.token_hex(6)
            if lock:
                # A lease encloses both the check and INSERT; do not block B on failure.
                ttl = "800" if expired else "30000"
                check(redis("SET", key, "A", "NX", "PX", ttl) == "OK", "A lock")
            check(a.ask("BEGIN; " + q) == "0", "A expected empty")
            if expired:
                check(redis("GET", key) == "A", "A lease expired before first read")
                until(lambda: redis("EXISTS", key) == "0")
            if lock:
                got = redis("SET", key, "B", "NX", "PX", "30000")
                check(got == ("OK" if expired else ""), "unexpected B lock result")
            blocked = lock and not expired
            if not blocked:
                check(b.ask("BEGIN; " + q) == "0", "B expected empty")
            check(a.ask(insert("A")) == "1", "A should be accepted")
            if blocked:
                check(redis("GET", key) == "A", "A's lock was not held through insert")
                a.ask("COMMIT")
                outcome = "lock_busy"
            else:
                b.start(insert("B"))
                if index:
                    until(lambda: a.ask("SELECT " + str(a.pid) +
                          " = ANY(pg_blocking_pids(" + str(b.pid) + "))") == "t")
                    a.ask("COMMIT")
                    check(b.read() == "0", "index should suppress B")
                    outcome = "conflict_skipped"
                else:
                    check(b.read() == "1", "unconstrained insert B")
                    a.ask("COMMIT")
                    outcome = "inserted"
                b.ask("COMMIT")
            count = a.ask(q)
            check(count == ("1" if blocked or index else "2"), "open count mismatch")
            print("lock=" + ("expired" if expired else "held" if lock else "off"),
                  "index=" + ("on" if index else "off"),
                  "empty_check=" + ("A" if blocked else "A+B"),
                  "B=" + outcome, "open=" + count)

        a.ask("SET client_min_messages TO warning")
        for lock, expired in ((False, False), (True, False), (True, True)):
            for index in (False, True):
                race(lock, index, expired)

        init(True)
        check(a.ask(insert("A")) == "1", "old screen expected A")
        check(a.ask("SELECT phase FROM forms WHERE ref='A'") == "waiting", "A was not active")
        b.ask("BEGIN; UPDATE forms SET phase='rejected' WHERE ref='A'")
        check(b.ask(insert("B")) == "1", "rejected row should allow resubmission")
        b.ask("COMMIT")
        read_state = "SELECT ref,phase FROM forms ORDER BY ref"
        before = a.ask(read_state)
        check(before == "A|rejected\nB|waiting", "history or resubmission missing")
        state = a.ask("BEGIN; SELECT phase FROM forms WHERE ref='A' FOR UPDATE")
        if state not in ("waiting", "working"):
            a.ask("ROLLBACK")
            print("stale A blocked_by=phase latest_id_check=not_reached")
        else:
            raise RuntimeError("expected A to be rejected before any latest ID check")
        check(b.ask(read_state) == before and b.ask(q) == "1", "unexpected state change")
        print("history=2 A=rejected B=waiting open=1 B_unchanged=true")


if __name__ == "__main__":
    endpoint = os.environ.get("DOCKER_HOST") or cli("context", "inspect", "--format",
                                                   "{{.Endpoints.docker.Host}}")
    check(endpoint.startswith("unix://"), "local Docker with Unix socket only")
    # Pin this invocation to the local engine already inspected.
    os.environ.pop("DOCKER_CONTEXT", None)
    os.environ["DOCKER_HOST"] = endpoint
    with temporary("--tmpfs", "/var/lib/postgresql/data", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
                   PG, "-c", "listen_addresses=") as pg, temporary(
            "--tmpfs", "/data", REDIS, "redis-server", "--port", "0",
            "--unixsocket", SOCKET, "--save", "", "--appendonly", "no") as cache:
        run(pg, cache)
    print("VERIFIED")
