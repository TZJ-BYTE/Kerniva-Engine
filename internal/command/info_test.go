package command_test

import (
	"strings"
	"testing"

	"github.com/TZJ-BYTE/Kerniva/config"
	"github.com/TZJ-BYTE/Kerniva/internal/command"
	"github.com/TZJ-BYTE/Kerniva/internal/database"
	"github.com/TZJ-BYTE/Kerniva/internal/protocol"
)

func TestInfoReportsSelectedDatabaseAndManagerInOrder(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.PersistenceEnabled = false
	cfg.DBCount = 2
	manager := database.NewDBManager(cfg)
	t.Cleanup(func() { _ = manager.Close() })

	db, err := manager.GetDBByIndex(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetStringBytes([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}

	response := (&command.InfoCommand{}).Execute(db, nil)
	defer protocol.ReleaseResponse(response)
	if response.Type != protocol.BulkString {
		t.Fatalf("INFO returned %#v", response)
	}
	info := response.Value.(string)
	for _, line := range []string{
		"# server\n",
		"# database\ndb_id:1\n",
		"\nmemory_keys:1\n",
		"# db_manager\ndb_count:2\n",
		"# databases\ndb_0_mode:",
		"\ndb_0_memory_keys:0\n",
		"\ndb_1_mode:",
		"\ndb_1_memory_keys:1\n",
		"# runtime\n",
	} {
		index := strings.Index(info, line)
		if index < 0 {
			t.Fatalf("INFO missing or misordered %q:\n%s", line, response.Value)
		}
		info = info[index+len(line):]
	}
}
