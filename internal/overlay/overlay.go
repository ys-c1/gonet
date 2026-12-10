// Package overlay 解析层叠挂载与文件可见性。
package overlay

import "gonet/internal/model"

// Layer 是一层镜像。
type Layer struct {
	ID    string
	Files []string
	White []string // 删除标记
}

// Resolve 自底向上合并，返回最终可见文件。
func Resolve(layers []Layer) ([]string, error) {
	if len(layers) == 0 {
		return nil, model.ErrBadOption
	}
	visible := map[string]bool{}
	for _, l := range layers {
		for _, w := range l.White {
			delete(visible, w)
		}
		for _, f := range l.Files {
			visible[f] = true
		}
	}
	var out []string
	for f := range visible {
		out = append(out, f)
	}
	return out, nil
}

// UpperWins 判断上层是否覆盖下层。
func UpperWins(upper, lower string) bool { return upper != lower }
