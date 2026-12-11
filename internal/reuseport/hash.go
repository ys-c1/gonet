package reuseport

// 本文件实现连接键与稳定的散列函数。
//
// 关键点：散列必须覆盖完整四元组（源/目的地址与端口）以及协议号。
// 只按源地址散列会让同一客户端反复建连时全部落到同一个监听者；
// 加入源端口后，同一源地址的每条新连接（临时端口不同）才会分散开。

// Flow 是一条连接的散列键，对应 TCP/UDP 的四元组加协议号。
//
// SrcIP/DstIP 用字符串表示（IPv4 点分或 IPv6 文本均可）；端口按 int 传入，
// 越界值不会被拒绝，而是按 32 位整型参与散列——本包不校验协议语义，
// 只保证相同输入得到相同散列。
type Flow struct {
	SrcIP   string
	SrcPort int
	DstIP   string
	DstPort int
	Proto   int
}

const (
	fnv64Offset uint64 = 14695981039346656037
	fnv64Prime  uint64 = 1099511628211

	// fnv64Offset2 是第二条散列的独立起点：与第一条用不同基值与不同素数，
	// 避免两条散列在结构上相关（例如一条是另一条的简单变换）。
	fnv64Offset2 uint64 = 0xcbf29ce484222325
	fnv64Prime2  uint64 = 0x100000001b3

	mixMulA uint64 = 0xff51afd7ed558ccd
	mixMulB uint64 = 0xc4ceb9fe1a85ec53
)

// mix64 是 MurmurHash3 的 64 位雪崩混合，把 FNV 的低位规律打散。
// 纯 FNV-1a 对短输入的低位分布偏弱，直接用模运算会放大倾斜。
func mix64(x uint64) uint64 {
	x ^= x >> 33
	x *= mixMulA
	x ^= x >> 33
	x *= mixMulB
	x ^= x >> 33
	return x
}

func hashByte(h uint64, b byte) uint64 {
	h ^= uint64(b)
	h *= fnv64Prime
	return h
}

// hashRaw 用给定起点与素数对四元组做一遍 FNV 式累加，返回未混合的中间值。
func hashRaw(seed, prime uint64, f Flow) uint64 {
	h := seed
	step := func(b byte) { h ^= uint64(b); h *= prime }
	step(byte(f.Proto))
	for shift := 24; shift >= 0; shift -= 8 {
		step(byte(uint32(f.SrcPort) >> shift))
	}
	for shift := 24; shift >= 0; shift -= 8 {
		step(byte(uint32(f.DstPort) >> shift))
	}
	for i := 0; i < len(f.SrcIP); i++ {
		step(f.SrcIP[i])
	}
	// 分隔符避免 ("a","bc") 与 ("ab","c") 拼出同一条字节流。
	step(0xff)
	for i := 0; i < len(f.DstIP); i++ {
		step(f.DstIP[i])
	}
	return h
}

// Hash 返回一条连接的稳定散列值。
//
// 输入相同则结果永远相同；与进程、Go 版本和 map 迭代顺序无关。
// 四元组任一字段（包括源端口）不同都会得到不同的散列。
func Hash(f Flow) uint64 {
	return mix64(hashRaw(fnv64Offset, fnv64Prime, f))
}

// MapKey 返回连接在外部散列环或服务发现表里使用的 64 位键。
// 与 Table.Route 使用的散列一致，便于跨进程对齐布局。
func MapKey(f Flow) uint64 { return Hash(f) }

// flowKey 是流表使用的紧凑键：两条互相独立的 64 位散列（共 128 位）。
// 用它代替 Flow 本身做 map 键，避免为每条连接保留字符串，
// 单条约 53 字节（含 map 开销），是内存预算可控的关键。
type flowKey struct {
	a, b uint64
}

func keyOf(f Flow) flowKey {
	return flowKey{
		a: mix64(hashRaw(fnv64Offset, fnv64Prime, f)),
		b: mix64(hashRaw(fnv64Offset2, fnv64Prime2, f)),
	}
}

// memberHash 返回监听者在散列空间中的位置；seed 让不同集群得到不同布局。
func memberHash(id string, seed uint64) uint64 {
	h := fnv64Offset ^ seed
	step := func(b byte) { h ^= uint64(b); h *= fnv64Prime }
	for i := 0; i < len(id); i++ {
		step(id[i])
	}
	return mix64(h)
}

// affinity 返回一条连接对某个监听者的亲和度（rendezvous 分数）。
// 分数只由连接键和监听者 ID 决定：监听者集合不变时，同一连接永远选同一个。
func affinity(k flowKey, mh uint64) uint64 {
	return mix64(k.a ^ mh)
}
