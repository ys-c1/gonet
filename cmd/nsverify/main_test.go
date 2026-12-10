package main

import (
	"strings"
	"testing"
	"time"
)

// TestRunAcceptanceSmall 以缩小参数跑完整验收流水线，要求所有检查项通过。
// 16MiB RSS 门限在普通 `go test` 构建下也一并校验（测试二进制自身
// RSS 通常 ~10MiB；-race 下插桩运行时基线偏高，改用仅报告模式，
// 16MiB 口径以普通构建运行 cmd/nsverify 的证据为准）。
func TestRunAcceptanceSmall(t *testing.T) {
	memLimit := int64(16)
	if raceDetector {
		memLimit = 0
	}
	v := run(config{
		workers:       8,
		startupRuns:   10,
		soakRounds:    200,
		startupBudget: 250 * time.Millisecond, // 测试留调度余量；100ms 硬口径由 nscheck 单测与默认 CLI 把关
		memoryLimitMB: memLimit,
	})
	if len(v.checks) != 7 {
		t.Fatalf("应有 7 项检查，实际 %d", len(v.checks))
	}
	for _, c := range v.checks {
		if !c.ok {
			t.Errorf("验收项未通过：[%s] %s", c.name, c.detail)
		}
	}
	if !strings.Contains(v.incidentText, "未隔离") || !strings.Contains(v.incidentText, "net-shared") {
		t.Fatalf("事故证据文本异常：\n%s", v.incidentText)
	}
	if !strings.Contains(v.fixedText, "共享维度 = 0") {
		t.Fatalf("整改证据文本异常：\n%s", v.fixedText)
	}
	// 普通构建下测试二进制自身也应在 16MiB 内；race 构建基线偏高，跳过。
	if !raceDetector && v.rssOK && v.rssBytes > 16<<20 {
		t.Fatalf("验收进程 RSS=%d 超过 16MiB", v.rssBytes)
	}
	if raceDetector {
		t.Logf("race 构建：RSS=%dMiB，跳过 16MiB 硬门限（以普通构建 ./cmd/nsverify 为准）", v.rssBytes/1024/1024)
	}
}

// TestRunAcceptanceNoMemoryGate 关闭 RSS 判定时流水线仍全部通过，
// 供 -race 等内存基线偏高的环境使用。
func TestRunAcceptanceNoMemoryGate(t *testing.T) {
	v := run(config{
		workers:       4,
		startupRuns:   5,
		soakRounds:    50,
		startupBudget: time.Second,
		memoryLimitMB: 0,
	})
	for _, c := range v.checks {
		if !c.ok {
			t.Errorf("验收项未通过：[%s] %s", c.name, c.detail)
		}
	}
}

// TestScenarioPrimitives 直接核对三个关键重演原语的数字。
func TestScenarioPrimitives(t *testing.T) {
	conflicts, intact, err := replaySharedNetConflict()
	if err != nil {
		t.Fatal(err)
	}
	if conflicts != 120 || !intact {
		t.Fatalf("120 冲突重演异常：conflicts=%d intact=%v", conflicts, intact)
	}
	wins, cs := concurrentPreempt(64)
	if wins != 1 || cs != 63 {
		t.Fatalf("并发抢占数字错误：wins=%d conflicts=%d", wins, cs)
	}

	b, err := bootstrapFixed()
	if err != nil {
		t.Fatal(err)
	}
	if !b.report.Isolated || b.report.SharedGroupCount != 0 || len(b.tables) != 4 {
		t.Fatalf("整改引导结果异常：%+v report=%s", b, b.report.Canonical())
	}
	for i, tb := range b.tables {
		if p, ok := tb.Lookup("tcp", 8080); !ok || p != 80 {
			t.Fatalf("第 %d 张端口表映射错误：%d %v", i, p, ok)
		}
	}

	cr := concurrentStartupConsistency(16)
	if cr.provisionErr != 0 || cr.dirtySnap != 0 || !cr.consistent || cr.len != 16 {
		t.Fatalf("并发一致性场景异常：%+v", cr)
	}

	sr, err := soakBoundary(100)
	if err != nil {
		t.Fatal(err)
	}
	if sr.provisions != 400 || sr.releases != 400 || sr.finalLen != 0 || sr.badAudits != 0 {
		t.Fatalf("浸泡结果计数异常：%+v", sr)
	}
}
