package ack

// Processor 是消费者侧的投递入口，把 Dedup（幂等处理）与 Tracker（确认/
// 超时状态机）串成一条链路。
//
// 消费者每收到一次投递（首次投递或超时后的唯一一次重投副本）都调用
// Deliver：业务函数 work 对同一消息 ID 至多执行一次；work 成功返回后对
// Tracker 做幂等 Ack。这样无论“Ack 先于超时扫描”还是“超时扫描先于 Ack”
// 的边界交错，业务都只处理一次，计数也始终收敛。
type Processor struct {
	tracker *Tracker
	dedup   *Dedup
	clock   Clock
}

// NewProcessor 组装处理器。dedup 的时钟同时作为 Processor 的时间源，
// 因此测试中把同一个假时钟注入 Tracker 与 Dedup 即可确定性驱动全链路。
func NewProcessor(tracker *Tracker, dedup *Dedup) *Processor {
	clock := dedup.clock
	if clock == nil {
		clock = SystemClock{}
	}
	return &Processor{tracker: tracker, dedup: dedup, clock: clock}
}

// Deliver 处理一次投递。
//
// work 返回错误时不确认消息，使其保留在等待状态、可由超时流程重投
// （重投仍受 MaxRedeliver 上限约束）；work 成功（或本次是被去重的重复
// 副本）后调用 Tracker.Ack，Ack 本身幂等，与首次执行 goroutine 的确认
// 并发也不会重复计数。
func (p *Processor) Deliver(id int, work func() error) error {
	_, err := p.dedup.Once(id, p.clock.Now(), work)
	if err != nil {
		return err
	}
	return p.tracker.Ack(id)
}

// Clock 返回处理器使用的时间源（测试辅助）。
func (p *Processor) Clock() Clock { return p.clock }
