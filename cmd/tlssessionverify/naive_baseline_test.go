package main

import "testing"

func TestNaiveIncidentReplayMatchesReport(t *testing.T) {
	r := RunNaiveIncident()
	if !r.IncidentFidelity {
		t.Fatalf("基线事故回放未复现题面数字：%+v", r)
	}
	if r.NaiveReuses != 6 || r.Cap != 2 || r.OverCap != 4 {
		t.Fatalf("回放计数错误：reuses=%d cap=%d over=%d", r.NaiveReuses, r.Cap, r.OverCap)
	}
	if r.FinalStoredUses != 1 || r.LostUpdates != 5 {
		t.Fatalf("丢更新记账错误：finalUses=%d lost=%d", r.FinalStoredUses, r.LostUpdates)
	}
}
