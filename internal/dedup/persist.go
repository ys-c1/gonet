package dedup

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"

	"gonet/internal/model"
)

// 快照文件格式（小端）：
//
//	偏移  长度  字段
//	0     8     魔数 "GONETDUP"
//	8     2     版本号 uint16，当前为 1
//	10    8     窗口 ttl int64（与 Seen 的 now 同单位）
//	18    8     条目数 uint64
//	26    …     逐条记录：keyLen uint32、key 的 UTF-8 字节、at int64
//	末 4  4     前面全部字节的 CRC32-IEEE
//
// 写入先落同目录临时文件，Sync 后原子 rename，避免崩溃留下半截快照；
// 读取严格校验长度与 CRC，损坏或截断直接报错而不是静默当成空窗口
// （静默清空正是“重启后放过重复消息”的根因之一）。
const (
	snapshotMagic   = "GONETDUP"
	snapshotVersion = uint16(1)
	crcSize         = 4
	headerSize      = 8 + 2 + 8 + 8
)

// snapshotEntry 是快照里的一条键状态。
type snapshotEntry struct {
	key string
	at  int64
}

// NewFile 创建绑定 path 的持久化窗口。path 不存在时从空窗口开始；
// path 已存在时加载快照，并要求快照里的 ttl 与传入 ttl 一致，避免用
// 错误的窗口长度解释历史时间戳。
func NewFile(ttl int, path string) (*Window, error) {
	if ttl <= 0 {
		return nil, model.ErrBadOption
	}
	w := newWindow(int64(ttl), path)
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return w, nil
		}
		return nil, fmt.Errorf("dedup: 读取快照 %s: %w", path, err)
	}
	entries, snapTTL, err := decodeSnapshot(data)
	if err != nil {
		return nil, fmt.Errorf("dedup: 加载快照 %s: %w", path, err)
	}
	if snapTTL != int64(ttl) {
		return nil, fmt.Errorf("%w: 快照 ttl=%d 与 NewFile ttl=%d 不一致",
			model.ErrBadOption, snapTTL, ttl)
	}
	w.populate(entries)
	return w, nil
}

// LoadFile 从快照文件重建窗口，ttl 以快照头记录的值为准，窗口继续绑定
// 该路径，之后调用 Save 会覆盖同一份快照。
func LoadFile(path string) (*Window, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("dedup: 读取快照 %s: %w", path, err)
	}
	entries, ttl, err := decodeSnapshot(data)
	if err != nil {
		return nil, fmt.Errorf("dedup: 加载快照 %s: %w", path, err)
	}
	w := newWindow(ttl, path)
	w.populate(entries)
	return w, nil
}

// Save 把当前窗口的精确状态原子写入构造时绑定的路径。
func (w *Window) Save() error {
	if w.path == "" {
		return ErrNoSnapshotPath
	}
	return w.SaveTo(w.path)
}

// SaveTo 把当前窗口状态原子写入 path，不改变窗口绑定的路径。
// 每个分片在自己的锁内拷贝键状态后释放锁再编码，快照期间的投递判定
// 不会被编码和磁盘 I/O 阻塞。
func (w *Window) SaveTo(path string) error {
	entries := w.snapshotEntries()
	data := encodeSnapshot(w.ttl, entries)
	if err := atomicWriteFile(path, data); err != nil {
		return fmt.Errorf("dedup: 保存快照 %s: %w", path, err)
	}
	return nil
}

// Close 在窗口绑定了快照路径时落一次盘，供进程正常退出前调用。
// 多次调用只生效一次，返回首次保存的错误。纯内存窗口（New 创建）
// 调用 Close 是空操作。
func (w *Window) Close() error {
	if w.path == "" {
		return nil
	}
	w.closeOnce.Do(func() {
		w.closeErr = w.Save()
	})
	return w.closeErr
}

// Path 返回窗口绑定的快照路径，纯内存窗口返回空串。
func (w *Window) Path() string { return w.path }

// snapshotEntries 汇总各分片 map 中的当前纪元。
func (w *Window) snapshotEntries() []snapshotEntry {
	total := 0
	for _, s := range w.shards {
		s.mu.Lock()
		total += len(s.seen)
		s.mu.Unlock()
	}
	out := make([]snapshotEntry, 0, total)
	for _, s := range w.shards {
		s.mu.Lock()
		for k, at := range s.seen {
			out = append(out, snapshotEntry{key: k, at: at})
		}
		s.mu.Unlock()
	}
	return out
}

// populate 把解码出的条目装入分片，并按 at 升序重建每片的 FIFO 队列，
// 使重启后的增量淘汰保持“队首最旧”的不变量。窗口尚未发布给其他 goroutine，
// 这里不需要加锁。
func (w *Window) populate(entries []snapshotEntry) {
	queues := make([][]qnode, shardCount)
	for _, e := range entries {
		idx := hashKey(e.key) & (shardCount - 1)
		w.shards[idx].seen[e.key] = e.at
		queues[idx] = append(queues[idx], qnode{key: e.key, at: e.at})
	}
	for i, q := range queues {
		sort.Slice(q, func(a, b int) bool {
			if q[a].at != q[b].at {
				return q[a].at < q[b].at
			}
			return q[a].key < q[b].key
		})
		w.shards[i].queue = q
	}
}

// encodeSnapshot 序列化快照并追加 CRC。
func encodeSnapshot(ttl int64, entries []snapshotEntry) []byte {
	size := headerSize + crcSize
	for _, e := range entries {
		size += 4 + len(e.key) + 8
	}
	buf := make([]byte, 0, size)
	buf = append(buf, snapshotMagic...)
	buf = binary.LittleEndian.AppendUint16(buf, snapshotVersion)
	buf = binary.LittleEndian.AppendUint64(buf, uint64(ttl))
	buf = binary.LittleEndian.AppendUint64(buf, uint64(len(entries)))
	for _, e := range entries {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.key)))
		buf = append(buf, e.key...)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.at))
	}
	crc := crc32.ChecksumIEEE(buf)
	buf = binary.LittleEndian.AppendUint32(buf, crc)
	return buf
}

// decodeSnapshot 解析并校验快照。
func decodeSnapshot(data []byte) (entries []snapshotEntry, ttl int64, err error) {
	if len(data) < headerSize+crcSize {
		return nil, 0, fmt.Errorf("文件过短：%d 字节", len(data))
	}
	if string(data[:len(snapshotMagic)]) != snapshotMagic {
		return nil, 0, fmt.Errorf("魔数不匹配，不是 dedup 快照")
	}
	crcWant := binary.LittleEndian.Uint32(data[len(data)-crcSize:])
	crcGot := crc32.ChecksumIEEE(data[:len(data)-crcSize])
	if crcWant != crcGot {
		return nil, 0, fmt.Errorf("CRC32 校验失败（文件损坏或写入不完整）")
	}
	p := len(snapshotMagic)
	version := binary.LittleEndian.Uint16(data[p:])
	p += 2
	if version != snapshotVersion {
		return nil, 0, fmt.Errorf("不支持的快照版本 %d", version)
	}
	ttl = int64(binary.LittleEndian.Uint64(data[p:]))
	p += 8
	count := int(binary.LittleEndian.Uint64(data[p:]))
	p += 8
	if ttl <= 0 {
		return nil, 0, fmt.Errorf("快照 ttl 非法：%d", ttl)
	}
	// 每条记录至少含 4 字节 keyLen 与 8 字节 at（空 key 时共 12 字节），
	// 用剩余长度给 count 设上限，避免畸形头部触发巨量预分配。
	remaining := len(data) - headerSize - crcSize
	if uint64(count) > uint64(remaining)/12 {
		return nil, 0, fmt.Errorf("快照条目数 %d 超出文件长度可容纳范围", count)
	}

	entries = make([]snapshotEntry, 0, count)
	end := len(data) - crcSize
	for i := 0; i < count; i++ {
		if p+4 > end {
			return nil, 0, fmt.Errorf("第 %d 条记录的长度字段越界", i)
		}
		keyLen := int(binary.LittleEndian.Uint32(data[p:]))
		p += 4
		if keyLen < 0 || p+keyLen+8 > end {
			return nil, 0, fmt.Errorf("第 %d 条记录的 key 越界（len=%d）", i, keyLen)
		}
		key := string(data[p : p+keyLen])
		p += keyLen
		at := int64(binary.LittleEndian.Uint64(data[p:]))
		p += 8
		entries = append(entries, snapshotEntry{key: key, at: at})
	}
	if p != end {
		return nil, 0, fmt.Errorf("快照末尾有 %d 个未解析字节", end-p)
	}
	return entries, ttl, nil
}

// atomicWriteFile 同目录临时文件 + fsync + rename，保证目标路径要么是
// 旧快照、要么是完整新快照。
func atomicWriteFile(path string, data []byte) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".dedup-snapshot-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	// rename 成功后 Remove 一个不存在的名字是无害的；失败路径负责清理。
	defer os.Remove(tmpName)

	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}
