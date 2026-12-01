package middleware_test

import (
	"context"
	"testing"

	"minigrid/pkg/middleware"
	"minigrid/pkg/model"
)

func TestLegacyCLIWrapper(t *testing.T) {
	wrapper := middleware.NewLegacyCLIWrapper()
	ctx := context.Background()

	payload := []byte("MiniGrid legacy CLI wrapper round-trip payload for gzip compression test!")

	compressed, err := wrapper.Execute(ctx, "gzip", payload)
	if err != nil {
		t.Fatalf("gzip failed: %v", err)
	}
	if len(compressed.OutputData) == 0 {
		t.Fatal("expected non-empty gzip output")
	}

	decompressed, err := wrapper.Execute(ctx, "gunzip", compressed.OutputData)
	if err != nil {
		t.Fatalf("gunzip failed: %v", err)
	}
	if string(decompressed.OutputData) != string(payload) {
		t.Fatalf("round-trip mismatch: got %q, want %q", string(decompressed.OutputData), string(payload))
	}

	sum, err := wrapper.Execute(ctx, "sha256sum", payload)
	if err != nil {
		t.Fatalf("sha256sum failed: %v", err)
	}
	if len(sum.OutputData) < 64 {
		t.Fatalf("unexpected sha256sum output: %q", string(sum.OutputData))
	}

	if _, err := wrapper.Execute(ctx, "rm", payload); err == nil {
		t.Fatal("expected disallowed command rm to fail")
	}
}

func TestAuditStoreRingBuffer(t *testing.T) {
	store := middleware.NewAuditStore(3)
	for i := 0; i < 5; i++ {
		store.Record(model.AuditLogEntry{
			Method:        "/minigrid.v1.MiniGridService/SubmitTask",
			Origin:        "client-test",
			DurationUs:    int64(100 + i),
			Status:        "OK",
			CoordinatorID: "coord-1",
		})
	}
	recent := store.Recent(10)
	if len(recent) != 3 {
		t.Fatalf("expected 3 entries in bounded ring buffer, got %d", len(recent))
	}
	if recent[0].DurationUs != 102 || recent[2].DurationUs != 104 {
		t.Fatalf("unexpected ring buffer entries: %+v", recent)
	}
}
