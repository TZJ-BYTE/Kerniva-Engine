package server

import (
	"bufio"
	"crypto/sha1"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/network"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
	"github.com/TZJ-BYTE/Kerniva/internal/respclient"
)

func TestServerInstanceIsolation(t *testing.T) {
	narrow := isolationSettings{"std", 2, 96, 4}
	wide := isolationSettings{"gnet", 4, 192, 6}
	for _, constructors := range []struct {
		name      string
		newServer func(*config.Config) network.Server
	}{
		{"factory", NewServer},
		{"direct", func(cfg *config.Config) network.Server {
			if cfg.NetworkType == "std" {
				return NewStdServer(cfg)
			}
			return NewGnetServer(cfg)
		}},
	} {
		for _, order := range [][2]isolationSettings{{narrow, wide}, {wide, narrow}} {
			t.Run(constructors.name+"/"+order[0].backend+"_first", func(t *testing.T) {
				first, _ := startIsolationServer(t, constructors.newServer, order[0])
				firstClient := first(t)
				assertIsolationInfo(t, firstClient(t, "INFO"), order[0].dbCount)

				second, stopSecond := startIsolationServer(t, constructors.newServer, order[1])
				secondClient := second(t)
				assertIsolationInfo(t, firstClient(t, "INFO"), order[0].dbCount)
				assertIsolationInfo(t, secondClient(t, "INFO"), order[1].dbCount)

				for i, connect := range []func(*testing.T) isolationClient{first, second} {
					settings := order[i]
					t.Run(settings.backend+"_limits", func(t *testing.T) {
						atLimit := strings.Repeat("x", settings.maxBulk)
						assertIsolationReply(t, connect(t)(t, "ECHO", atLimit), '$', atLimit)
						overLimit := strings.Repeat("x", settings.maxBulk+1)
						assertIsolationReply(t, connect(t)(t, "ECHO", overLimit), '-', "invalid bulk string length")

						args := make([]string, settings.maxArray)
						args[0] = "MGET"
						atArrayLimit := connect(t)(t, args...)
						if atArrayLimit.Type != '*' || len(atArrayLimit.Items) != settings.maxArray-1 {
							t.Errorf("array at limit returned %#v", atArrayLimit)
						}
						assertIsolationReply(t, connect(t)(t, append(args, "extra")...), '-', "invalid array length")
					})
				}

				for _, mode := range []string{"ordinary", "transaction", "script"} {
					t.Run(mode, func(t *testing.T) {
						for _, target := range []isolationClient{firstClient, secondClient} {
							assertIsolationReply(t, target(t, "SELECT", "1"), '+', "OK")
							assertIsolationReply(t, target(t, "SET", "same-key", "db1"), '+', "OK")
							assertIsolationReply(t, target(t, "SELECT", "0"), '+', "OK")
							assertIsolationReply(t, target(t, "SET", "same-key", "db0"), '+', "OK")
						}
						// Execute against the first-created instance, whose manager
						// was formerly overwritten by construction of the second.
						switch mode {
						case "ordinary":
							assertIsolationReply(t, firstClient(t, "FLUSHALL"), '+', "OK")
						case "transaction":
							assertIsolationReply(t, firstClient(t, "MULTI"), '+', "OK")
							assertIsolationReply(t, firstClient(t, "INFO"), '+', "QUEUED")
							assertIsolationReply(t, firstClient(t, "FLUSHALL"), '+', "QUEUED")
							assertIsolationReply(t, secondClient(t, "GET", "same-key"), '$', "db0")
							assertIsolationReply(t, first(t)(t, "GET", "same-key"), '$', "db0")
							reply := firstClient(t, "EXEC")
							if reply.Type != '*' || len(reply.Items) != 2 {
								t.Fatalf("EXEC returned %#v", reply)
							}
							assertIsolationInfo(t, reply.Items[0], order[0].dbCount)
							assertIsolationReply(t, reply.Items[1], '+', "OK")
						case "script":
							assertIsolationInfo(t, firstClient(t, "EVAL", "return redis.call('INFO')", "0"), order[0].dbCount)
							assertIsolationReply(t, firstClient(t, "EVAL", "return redis.call('FLUSHALL')", "0"), '+', "OK")
						}
						for db, sentinel := range []string{"db0", "db1"} {
							assertIsolationReply(t, firstClient(t, "SELECT", fmt.Sprint(db)), '+', "OK")
							if reply := firstClient(t, "GET", "same-key"); reply.Type != '$' || !reply.Null {
								t.Errorf("first server DB %d retained sentinel: %#v", db, reply)
							}
							assertIsolationReply(t, secondClient(t, "SELECT", fmt.Sprint(db)), '+', "OK")
							assertIsolationReply(t, secondClient(t, "GET", "same-key"), '$', sentinel)
						}
					})
				}
				t.Run("script_cache", func(t *testing.T) {
					const src = "return redis.call('GET', 'same-key')"
					const otherSrc = "return 'second instance'"
					assertIsolationReply(t, firstClient(t, "SELECT", "0"), '+', "OK")
					assertIsolationReply(t, firstClient(t, "SET", "same-key", "db0"), '+', "OK")
					loaded := firstClient(t, "SCRIPT", "LOAD", src)
					if loaded.Type != '$' || len(loaded.Text) != 40 {
						t.Fatalf("SCRIPT LOAD returned %#v", loaded)
					}
					sha := loaded.Text
					assertIsolationReply(t, firstClient(t, "EVALSHA", sha, "0"), '$', "db0")

					assertIsolationReply(t, firstClient(t, "SELECT", "1"), '+', "OK")
					assertIsolationReply(t, firstClient(t, "SET", "same-key", "db1"), '+', "OK")
					assertIsolationScriptExists(t, firstClient(t, "SCRIPT", "EXISTS", sha), "1")
					assertIsolationReply(t, firstClient(t, "EVALSHA", sha, "0"), '$', "db1")
					assertIsolationScriptExists(t, secondClient(t, "SCRIPT", "EXISTS", sha), "0")
					assertIsolationReply(t, secondClient(t, "EVALSHA", sha, "0"), '-', "NOSCRIPT No matching script. Please use EVAL.")

					assertIsolationReply(t, secondClient(t, "EVAL", otherSrc, "0"), '$', "second instance")
					otherSHA := scriptIsolationSHA(otherSrc)
					assertIsolationScriptExists(t, secondClient(t, "SCRIPT", "EXISTS", otherSHA), "1")
					assertIsolationReply(t, firstClient(t, "SCRIPT", "FLUSH"), '+', "OK")
					assertIsolationReply(t, firstClient(t, "SELECT", "0"), '+', "OK")
					assertIsolationScriptExists(t, firstClient(t, "SCRIPT", "EXISTS", sha), "0")
					assertIsolationReply(t, secondClient(t, "EVALSHA", otherSHA, "0"), '$', "second instance")
				})
				stopSecond()
				assertIsolationInfo(t, firstClient(t, "INFO"), order[0].dbCount)
				assertIsolationReply(t, firstClient(t, "SET", "same-key", "still-running"), '+', "OK")
				assertIsolationReply(t, firstClient(t, "GET", "same-key"), '$', "still-running")
			})
		}
	}
}

// A standalone database can be used by command callers in the same process.
func TestUnmanagedDatabaseCommandsDoNotUseServerManager(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.PersistenceEnabled = false
	cfg.DataDir = ""
	cfg.DBCount = 1
	server := NewStdServer(cfg).(*StdServer)
	if server.initErr != nil {
		t.Fatal(server.initErr)
	}
	t.Cleanup(func() { _ = server.Stop() })

	managed := server.dbManager.GetDefaultDB()
	if err := managed.SetStringBytes([]byte("keep"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	unmanaged := database.NewDatabase(9)
	t.Cleanup(func() { _ = unmanaged.Close() })

	info := (&command.InfoCommand{}).Execute(unmanaged, nil)
	defer protocol.ReleaseResponse(info)
	if info.Type != protocol.BulkString || !strings.Contains(info.Value.(string), "db_id:9\n") || strings.Contains(info.Value.(string), "db_count:") {
		t.Errorf("unmanaged INFO returned %#v", info)
	}
	flush := (&command.FlushAllCommand{}).Execute(unmanaged, nil)
	defer protocol.ReleaseResponse(flush)
	if flush.Type != protocol.Error || flush.Error == nil || flush.Error.Error() != "ERR DB manager not available" {
		t.Errorf("unmanaged FLUSHALL returned %#v", flush)
	}
	if !managed.Exists("keep") {
		t.Error("unmanaged FLUSHALL modified the server database")
	}
}

type isolationSettings struct {
	backend                    string
	dbCount, maxBulk, maxArray int
}

type isolationClient func(*testing.T, ...string) respclient.Reply

func startIsolationServer(t *testing.T, newServer func(*config.Config) network.Server, settings isolationSettings) (func(*testing.T) isolationClient, func()) {
	t.Helper()
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := reserved.Addr().String()
	port := reserved.Addr().(*net.TCPAddr).Port
	_ = reserved.Close()
	cfg := config.DefaultConfig()
	cfg.PersistenceEnabled = false
	cfg.DataDir = ""
	cfg.Host, cfg.Port, cfg.NetworkType = "127.0.0.1", port, settings.backend
	cfg.DBCount, cfg.RespMaxBulkLen, cfg.RespMaxArrayLen = settings.dbCount, settings.maxBulk, settings.maxArray
	srv := newServer(cfg)
	started := make(chan error, 1)
	go func() { started <- srv.Start() }()
	stopped := false
	stop := func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		if err := srv.Stop(); err != nil {
			t.Error(err)
		}
		select {
		case err := <-started:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("server did not stop")
		}
	}
	t.Cleanup(stop)
	connect := func(t *testing.T) isolationClient {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
			if err != nil {
				if time.Now().After(deadline) {
					t.Fatal(err)
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			t.Cleanup(func() { _ = conn.Close() })
			reader := bufio.NewReader(conn)
			return func(t *testing.T, args ...string) respclient.Reply {
				t.Helper()
				if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				if err := respclient.WriteRequest(conn, args...); err != nil {
					t.Fatal(err)
				}
				reply, err := respclient.ReadReply(reader)
				if err != nil {
					t.Fatalf("%s: %v", args[0], err)
				}
				return reply
			}
		}
	}
	return connect, stop
}

func assertIsolationInfo(t *testing.T, got respclient.Reply, count int) {
	t.Helper()
	if got.Type != '$' || !strings.Contains(got.Text, fmt.Sprintf("db_count:%d\n", count)) {
		_, rest, _ := strings.Cut(got.Text, "db_count:")
		actual, _, _ := strings.Cut(rest, "\n")
		t.Errorf("INFO returned %c with db_count %q, want %d", got.Type, actual, count)
	}
}

func assertIsolationReply(t *testing.T, got respclient.Reply, kind byte, want string) {
	t.Helper()
	if got.Type != kind || got.Null || got.Text != want {
		t.Errorf("server reply = %c %q, want %c %q", got.Type, got.String(), kind, want)
	}
}

func scriptIsolationSHA(source string) string {
	return fmt.Sprintf("%x", sha1.Sum([]byte(source)))
}

func assertIsolationScriptExists(t *testing.T, reply respclient.Reply, want string) {
	t.Helper()
	if reply.Type != '*' || len(reply.Items) != 1 {
		t.Fatalf("SCRIPT EXISTS returned %#v", reply)
	}
	assertIsolationReply(t, reply.Items[0], ':', want)
}
