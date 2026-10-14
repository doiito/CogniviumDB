package cogniviumdb

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"testing"
	"time"
)

const signedScenarioEnvironment = "COGNIVIUM_SIGNED_SDK_SCENARIO"

type signedGovernanceScenario struct {
	Format                   string `json:"format"`
	BaseURL                  string `json:"base_url"`
	DeletionID               string `json:"deletion_id"`
	InitialRevision          uint64 `json:"initial_revision"`
	InitialRevisionCommitSeq uint64 `json:"initial_revision_commit_seq"`
	Source                   string `json:"source"`
	Reason                   string `json:"reason"`
	InitiatorBearerToken     string `json:"initiator_bearer_token"`
	ApprovalBearerToken      string `json:"approval_bearer_token"`
	ReaderBearerToken        string `json:"reader_bearer_token"`
}

type governanceReceipt struct {
	ID               string `json:"id"`
	Version          uint64 `json:"version"`
	CommitSeq        uint64 `json:"commit_seq"`
	TraceID          string `json:"trace_id"`
	IdempotentReplay bool   `json:"idempotent_replay"`
}

type deletionRecordState struct {
	Revision          uint64 `json:"revision"`
	RevisionCommitSeq uint64 `json:"revision_commit_seq"`
	Hold              any    `json:"hold"`
}

func TestSignedGovernanceLive(t *testing.T) {
	path := os.Getenv(signedScenarioEnvironment)
	if path == "" {
		t.Skip("signed governance scenario is not set")
	}
	scenario := loadSignedScenario(t, path)
	client, err := NewClient(Config{
		BaseURL:               scenario.BaseURL,
		BearerToken:           scenario.InitiatorBearerToken,
		RequestTimeout:        10 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatal("signed governance client configuration failed")
	}
	defer client.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	establish := map[string]any{
		"source": scenario.Source, "reason": scenario.Reason,
		"expected_revision":            scenario.InitialRevision,
		"expected_revision_commit_seq": scenario.InitialRevisionCommitSeq,
	}
	var first, replay governanceReceipt
	if err := client.EstablishDeletionHold(ctx, scenario.DeletionID, scenario.ApprovalBearerToken, establish, &first); err != nil {
		t.Fatal("signed governance establish failed")
	}
	assertGovernanceReceipt(t, first, scenario.InitialRevision+1, false)
	if first.CommitSeq <= scenario.InitialRevisionCommitSeq {
		t.Fatal("signed governance establish commit did not advance")
	}
	if err := client.EstablishDeletionHold(ctx, scenario.DeletionID, scenario.ApprovalBearerToken, establish, &replay); err != nil {
		t.Fatal("signed governance establish replay failed")
	}
	assertSameReceipt(t, first, replay)
	assertGovernanceReceipt(t, replay, scenario.InitialRevision+1, true)

	release := map[string]any{
		"expected_revision":            scenario.InitialRevision + 1,
		"expected_revision_commit_seq": first.CommitSeq,
	}
	var released, releaseReplay governanceReceipt
	if err := client.ReleaseDeletionHold(ctx, scenario.DeletionID, scenario.ApprovalBearerToken, release, &released); err != nil {
		t.Fatal("signed governance release failed")
	}
	assertGovernanceReceipt(t, released, scenario.InitialRevision+2, false)
	if released.CommitSeq != first.CommitSeq+1 {
		t.Fatal("signed governance release commit did not advance exactly once")
	}
	if err := client.ReleaseDeletionHold(ctx, scenario.DeletionID, scenario.ApprovalBearerToken, release, &releaseReplay); err != nil {
		t.Fatal("signed governance release replay failed")
	}
	assertSameReceipt(t, released, releaseReplay)
	assertGovernanceReceipt(t, releaseReplay, scenario.InitialRevision+2, true)

	reader, err := NewClient(Config{
		BaseURL:               scenario.BaseURL,
		BearerToken:           scenario.ReaderBearerToken,
		RequestTimeout:        10 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatal("signed governance reader configuration failed")
	}
	defer reader.CloseIdleConnections()
	var record deletionRecordState
	if err := reader.GetDeletionRecord(ctx, scenario.DeletionID, &record); err != nil {
		t.Fatal("signed governance deletion record read failed")
	}
	if record.Revision != scenario.InitialRevision+2 || record.RevisionCommitSeq != released.CommitSeq || record.Hold != nil {
		t.Fatal("signed governance final deletion record mismatch")
	}
}

func loadSignedScenario(t *testing.T, path string) signedGovernanceScenario {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal("signed governance scenario open failed")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 || info.Size() <= 0 || info.Size() > 64*1024 {
		t.Fatal("signed governance scenario metadata is invalid")
	}
	decoder := json.NewDecoder(io.LimitReader(file, 64*1024+1))
	decoder.DisallowUnknownFields()
	var scenario signedGovernanceScenario
	if err := decoder.Decode(&scenario); err != nil {
		t.Fatal("signed governance scenario JSON is invalid")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		t.Fatal("signed governance scenario has trailing JSON")
	}
	if scenario.Format != "cognivium.signed-sdk-governance-e2e.v1" || scenario.BaseURL == "" || scenario.DeletionID == "" ||
		scenario.InitialRevision == 0 || scenario.InitialRevisionCommitSeq == 0 || scenario.Source == "" || scenario.Reason == "" ||
		scenario.InitiatorBearerToken == "" || scenario.ApprovalBearerToken == "" || scenario.ReaderBearerToken == "" {
		t.Fatal("signed governance scenario values are invalid")
	}
	return scenario
}

func assertGovernanceReceipt(t *testing.T, receipt governanceReceipt, version uint64, replay bool) {
	t.Helper()
	if receipt.ID == "" || receipt.TraceID == "" || receipt.Version != version || receipt.CommitSeq == 0 || receipt.IdempotentReplay != replay {
		t.Fatal("signed governance receipt mismatch")
	}
}

func assertSameReceipt(t *testing.T, first, second governanceReceipt) {
	t.Helper()
	if first.ID != second.ID || first.Version != second.Version || first.CommitSeq != second.CommitSeq || first.TraceID != second.TraceID {
		t.Fatal("signed governance replay identity changed")
	}
}
