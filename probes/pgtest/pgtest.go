// Package pgtest runs throwaway PostgreSQL clusters for the probes: a primary,
// its standbys, and a TCP proxy that can delay, hold or lose what passes.
package pgtest

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// BinEnv names the directory that holds initdb, pg_ctl and pg_basebackup.
const BinEnv = "PROBE_PG_BIN"

// Server is one running PostgreSQL.
type Server struct {
	Name string
	Port int
	dir  string
	bin  string
}

func bin(t testing.TB) string {
	t.Helper()
	b := os.Getenv(BinEnv)
	if b == "" {
		t.Skipf("%s isn't set: point it at a PostgreSQL 17 bin directory", BinEnv)
	}
	return b
}

// run starts a PostgreSQL tool. PostgreSQL refuses to run as root, so root
// hands over to the postgres user.
func run(t testing.TB, name string, args ...string) {
	t.Helper()
	cmd := exec.Command(name, args...)
	if os.Geteuid() == 0 {
		cmd.SysProcAttr = &syscall.SysProcAttr{Credential: postgresUser(t)}
	}
	// To a file, not a pipe: the server inherits it and would keep a pipe open.
	out, err := os.CreateTemp("", "pgtest")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = out.Close(); _ = os.Remove(out.Name()) }()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		text, _ := os.ReadFile(out.Name())
		t.Fatalf("%s %v: %v\n%s", filepath.Base(name), args, err, text)
	}
}

func postgresUser(t testing.TB) *syscall.Credential {
	t.Helper()
	u, err := user.Lookup("postgres")
	if err != nil {
		t.Fatalf("running as root needs a postgres user: %v", err)
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	return &syscall.Credential{Uid: uint32(uid), Gid: uint32(gid)}
}

func newDir(t testing.TB) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "probe-pg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if os.Geteuid() == 0 {
		c := postgresUser(t)
		if err := os.Chown(dir, int(c.Uid), int(c.Gid)); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func freePort(t testing.TB) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

func (s *Server) start(t testing.TB) {
	t.Helper()
	run(t, s.bin+"/pg_ctl", "-D", s.dir+"/data", "-l", s.dir+"/log", "-w", "-t", "60",
		"-o", fmt.Sprintf("-p %d -k %s", s.Port, s.dir), "start")
	t.Cleanup(func() {
		run(t, s.bin+"/pg_ctl", "-D", s.dir+"/data", "-m", "immediate", "-w", "stop")
	})
}

// Primary creates and starts a primary with extra settings.
func Primary(t testing.TB, settings ...string) *Server {
	t.Helper()
	s := &Server{Name: "primary", Port: freePort(t), dir: newDir(t), bin: bin(t)}
	run(t, s.bin+"/initdb", "-D", s.dir+"/data", "-U", "postgres", "-A", "trust", "--no-instructions")
	conf := append([]string{"listen_addresses = '127.0.0.1'", "wal_level = logical", "max_wal_senders = 10"}, settings...)
	f, err := os.OpenFile(s.dir+"/data/postgresql.conf", os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(strings.Join(conf, "\n") + "\n")
	if cerr := f.Close(); err != nil || cerr != nil {
		t.Fatal(err, cerr)
	}
	s.start(t)
	return s
}

// Standby copies s and follows it through port, which is s's own port or a
// Proxy's. Its application name is name.
func (s *Server) Standby(t testing.TB, name string, port int) *Server {
	t.Helper()
	b := &Server{Name: name, Port: freePort(t), dir: newDir(t), bin: s.bin}
	run(t, s.bin+"/pg_basebackup", "-D", b.dir+"/data", "-R", "-c", "fast", "-d",
		fmt.Sprintf("host=127.0.0.1 port=%d user=postgres application_name=%s", port, name))
	b.start(t)
	return b
}

// Config is a connection config for s, through port if port isn't 0.
func (s *Server) Config(t testing.TB, port int) *pgx.ConnConfig {
	t.Helper()
	if port == 0 {
		port = s.Port
	}
	cfg, err := pgx.ParseConfig(fmt.Sprintf("host=127.0.0.1 port=%d user=postgres dbname=postgres sslmode=disable", port))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// Conn opens an ordinary connection that is closed with the test.
func (s *Server) Conn(t testing.TB) *pgx.Conn {
	t.Helper()
	c, err := pgx.ConnectConfig(context.Background(), s.Config(t, 0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// Quorum makes commits wait for any one of names, and returns once they stream.
func (s *Server) Quorum(t testing.TB, names ...string) {
	t.Helper()
	c, ctx := s.Conn(t), context.Background()
	for _, q := range []string{
		fmt.Sprintf("ALTER SYSTEM SET synchronous_standby_names = 'ANY 1 (%s)'", strings.Join(names, ", ")),
		"SELECT pg_reload_conf()",
	} {
		if _, err := c.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		var n int
		if err := c.QueryRow(ctx, "SELECT count(*) FROM pg_stat_replication WHERE sync_state = 'quorum'").Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == len(names) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d standbys are in the quorum", n, len(names))
		}
	}
}

// PauseWAL stops s from receiving WAL, like a stalled standby, until the
// returned function is called.
func (s *Server) PauseWAL(t testing.TB, c *pgx.Conn) (resume func()) {
	t.Helper()
	var pid int
	if err := c.QueryRow(context.Background(),
		"SELECT pid FROM pg_stat_activity WHERE backend_type = 'walreceiver'").Scan(&pid); err != nil {
		t.Fatalf("find the WAL receiver of %s: %v", s.Name, err)
	}
	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	return func() { _ = syscall.Kill(pid, syscall.SIGCONT) }
}
