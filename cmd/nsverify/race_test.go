//go:build race

package main

// raceDetector 在 -race 构建的测试二进制中为 true：
// race 插桩运行时自身 RSS 显著高于普通构建，16MiB 进程门限
// 只对普通构建的 cmd/nsverify 验收进程生效（默认运行即证据）。
const raceDetector = true
