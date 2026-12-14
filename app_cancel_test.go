package main

import (
	"context"
	"testing"
)

func newTestBatch(id uint64, manifest string) *DownloadBatch {
	ctx, cancel := context.WithCancel(context.Background())
	return &DownloadBatch{ID: id, Ctx: ctx, Cancel: cancel, Manifest: manifest}
}

func TestCancelManifestCancelsOnlyThatRun(t *testing.T) {
	first := newTestBatch(1, "/tmp/first.tcia")
	second := newTestBatch(2, "/tmp/second.tcia")
	app := &App{
		batches:       map[uint64]*DownloadBatch{1: first, 2: second},
		pausedBatches: map[string]*DownloadBatch{},
	}

	if err := app.CancelManifest("1"); err != nil {
		t.Fatal(err)
	}
	if first.Ctx.Err() == nil {
		t.Fatal("the cancelled run's context should be cancelled")
	}
	if second.Ctx.Err() != nil {
		t.Fatal("cancelling one manifest must not cancel another")
	}
	if _, ok := app.batches[1]; ok {
		t.Fatal("the cancelled run should be removed")
	}
	if _, ok := app.batches[2]; !ok {
		t.Fatal("the other run should still be registered")
	}
	if app.wasPaused(first) {
		t.Fatal("a cancelled run was not paused")
	}
}

func TestCancelManifestForgetsAPausedRun(t *testing.T) {
	paused := newTestBatch(3, "/tmp/paused.tcia")
	paused.pausedByUser = true
	app := &App{
		batches:       map[uint64]*DownloadBatch{},
		pausedBatches: map[string]*DownloadBatch{paused.Manifest: paused},
	}
	if !app.wasPaused(paused) {
		t.Fatal("a batch stopped by PauseManifest should report as paused")
	}
	if err := app.CancelManifest("3"); err != nil {
		t.Fatal(err)
	}
	if len(app.pausedBatches) != 0 {
		t.Fatal("cancelling a paused run should forget it so it cannot be resumed")
	}
}

func TestCancelManifestRejectsInvalidRunID(t *testing.T) {
	app := &App{batches: map[uint64]*DownloadBatch{}, pausedBatches: map[string]*DownloadBatch{}}
	if err := app.CancelManifest("not-a-number"); err == nil {
		t.Fatal("expected an error for an invalid run ID")
	}
}
