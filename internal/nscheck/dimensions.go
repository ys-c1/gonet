package nscheck

import "fmt"

// 受检维度名。字符串值与旧版 Shared/Isolated 输出的维度名保持一致，
// 报告排序、内部索引都以 Dimensions 的规范顺序为准，保证同样的输入
// 永远得到同样顺序的结论（并发检测一致性的基础）。
const (
	DimPID   = "pid"
	DimNet   = "net"
	DimMount = "mount"
	DimUTS   = "uts"
)

// Dimensions 是四个受检维度的规范顺序：pid、net、mount、uts。
var Dimensions = [4]string{DimPID, DimNet, DimMount, DimUTS}

// Values 按 Dimensions 的顺序返回命名空间四个维度的标识。
func (n Namespace) Values() [4]string {
	return [4]string{n.PID, n.Net, n.Mount, n.UTS}
}

// dimIndex 返回维度在 Dimensions 中的下标；未知维度返回 -1。
func dimIndex(dim string) int {
	switch dim {
	case DimPID:
		return 0
	case DimNet:
		return 1
	case DimMount:
		return 2
	case DimUTS:
		return 3
	default:
		return -1
	}
}

// label 返回样本在报告里使用的名字；未命名时用 1 基序号兜底，
// 这样零值/临时构造的拓扑也能在诊断文本里被定位到。
func labelOf(n Named, index int) string {
	if n.Name != "" {
		return n.Name
	}
	return fmt.Sprintf("#%d", index+1)
}
