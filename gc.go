package main

import (
	"fmt"
	"strconv"
	"strings"
	"sync"
)

const (
	FinalizerForeground     = "foregroundDeletion"
	ExternalFinalizerPrefix = "external/"
	// AnnDanglingSince 记录对象第一次被发现"属主名字不存在"的逻辑时钟。
	// 写在对象自己身上,回收器重启后不丢(需求 6)。
	AnnDanglingSince = "gc.iceshow/dangling-since"
)

type DeletedRecord struct {
	Obj string `json:"obj"`
	UID string `json:"uid"`
	Why string `json:"why"`
}

type InvalidRef struct {
	Obj    string `json:"obj"`
	UID    string `json:"uid"`
	Ref    string `json:"ref"`
	Reason string `json:"reason"`
}

type BlockedObj struct {
	Obj     string   `json:"obj"`
	UID     string   `json:"uid"`
	Since   int64    `json:"since"`
	Waited  int64    `json:"waited"`
	Reasons []string `json:"reasons"`
}

type CycleEvent struct {
	Cycle   int             `json:"cycle"`
	Tick    int64           `json:"tick"`
	Deleted []DeletedRecord `json:"deleted,omitempty"`
	Errors  []InvalidRef    `json:"errors,omitempty"`
	Blocked []BlockedObj    `json:"blocked,omitempty"`
}

// Recorder 回收历史,跨回收器重启保留(相当于事件日志)。
type Recorder struct {
	mu     sync.Mutex
	events []CycleEvent
	max    int
}

func NewRecorder(max int) *Recorder { return &Recorder{max: max} }

func (r *Recorder) Add(e CycleEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
	if len(r.events) > r.max {
		r.events = r.events[len(r.events)-r.max:]
	}
}

func (r *Recorder) Recent(n int) []CycleEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n > len(r.events) {
		n = len(r.events)
	}
	out := make([]CycleEvent, n)
	copy(out, r.events[len(r.events)-n:])
	return out
}

// Collector 资源回收器。不保存任何跨轮工作状态:
// 每轮都从 Store 全量列出对象重新计算,重启后行为不变(需求 6)。
type Collector struct {
	st           *Store
	rec          *Recorder
	grace        int64 // 属主名字缺失的宽限期(拍),给迟到的属主留时间(需求 5)
	blockedAfter int64 // 删除中超过多少拍算"被拦住"(需求 8)
	cleanerUp    func() bool

	mu          sync.Mutex
	cycle       int
	lastInvalid []InvalidRef
	lastBlocked []BlockedObj
}

func NewCollector(st *Store, rec *Recorder, grace, blockedAfter int64, cleanerUp func() bool) *Collector {
	return &Collector{st: st, rec: rec, grace: grace, blockedAfter: blockedAfter, cleanerUp: cleanerUp}
}

func (c *Collector) Cycle() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cycle
}

func (c *Collector) LastInvalid() []InvalidRef {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]InvalidRef(nil), c.lastInvalid...)
}

func (c *Collector) LastBlocked() []BlockedObj {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]BlockedObj(nil), c.lastBlocked...)
}

func refString(r OwnerRef) string {
	ns := r.Namespace
	if ns == "" {
		ns = "<同命名空间>"
	}
	return fmt.Sprintf("%s/%s/%s", r.Kind, ns, r.Name)
}

// RunCycle 跑一轮回收,返回本轮是否改变了存储状态。
func (c *Collector) RunCycle() bool {
	snap := c.st.List()
	idx := buildIndex(snap)
	depsOf := map[string][]*Object{}
	for _, o := range snap {
		for _, r := range o.OwnerRefs {
			depsOf[r.UID] = append(depsOf[r.UID], o)
		}
	}
	now := c.st.Now()
	c.mu.Lock()
	c.cycle++
	cycle := c.cycle
	c.mu.Unlock()
	ev := CycleEvent{Cycle: cycle, Tick: now}
	changed := false

	// 1) 孤儿回收:属主全部失效,且没有存活属主、没有非法声明
	for _, o := range snap {
		if o.Terminating() || len(o.OwnerRefs) == 0 {
			continue
		}
		hasAlive, hasInvalid, allStale := false, false, true
		for _, r := range o.OwnerRefs {
			st := classifyRef(idx, o, r)
			switch st {
			case RefAlive:
				hasAlive = true
			case RefStale:
				// 同名对象 UID 对不上:旧属主确定已删,不需要宽限
			case RefAbsent:
				allStale = false
			default:
				// 未注册类型 / 类型对不上 / 跨命名空间:报出来,绝不动手(需求 2、4)
				hasInvalid = true
				ev.Errors = append(ev.Errors, InvalidRef{
					Obj: o.String(), UID: o.UID, Ref: refString(r), Reason: st.Reason(),
				})
			}
		}
		if hasAlive || hasInvalid {
			continue
		}
		if !allStale {
			// 属主名字暂时不存在:可能是属主还没建出来(需求 5),挂账宽限几拍
			sinceStr, ok := o.Annotations[AnnDanglingSince]
			if !ok {
				if _, err := c.st.SetAnnotation(o.UID, AnnDanglingSince, strconv.FormatInt(now, 10)); err == nil {
					changed = true
				}
				continue
			}
			since, err := strconv.ParseInt(sinceStr, 10, 64)
			if err != nil || now-since < c.grace {
				continue
			}
		}
		// 带上快照里的资源版本号删除:期间被人认领/改动过就放弃本轮,下轮重算(需求 1、7)
		gone, err := c.st.Delete(o.UID, o.ResourceVersion)
		if err != nil {
			continue
		}
		changed = true
		why := "属主全部失效"
		if !gone {
			why += ",进入删除中(等待终结标记)"
		}
		ev.Deleted = append(ev.Deleted, DeletedRecord{Obj: o.String(), UID: o.UID, Why: why})
	}

	// 2) 前台级联:属主在删除中且挂着 foregroundDeletion,先删光下属再摘标记
	for _, o := range snap {
		if !o.Terminating() || !o.HasFinalizer(FinalizerForeground) {
			continue
		}
		remaining := 0
		for _, d := range depsOf[o.UID] {
			if d.UID == o.UID {
				continue
			}
			if !d.Terminating() {
				if _, err := c.st.Delete(d.UID, d.ResourceVersion); err == nil {
					changed = true
					ev.Deleted = append(ev.Deleted, DeletedRecord{
						Obj: d.String(), UID: d.UID, Why: "前台级联:属主 " + o.String() + " 删除中",
					})
				}
			}
			if _, ok := c.st.Get(d.UID); ok {
				remaining++
			}
		}
		if remaining == 0 {
			gone, err := c.st.RemoveFinalizer(o.UID, FinalizerForeground, o.ResourceVersion)
			if err == nil {
				changed = true
				if gone {
					ev.Deleted = append(ev.Deleted, DeletedRecord{Obj: o.String(), UID: o.UID, Why: "前台删除完成"})
				}
			}
		}
	}

	// 3) 外部清理组件的回报:在线才替它摘 external/* 终结标记;
	//    不在线时对象一直停在删除中(需求 3)
	if c.cleanerUp() {
		for _, o := range snap {
			if !o.Terminating() {
				continue
			}
			for _, f := range o.Finalizers {
				if strings.HasPrefix(f, ExternalFinalizerPrefix) {
					if _, err := c.st.RemoveFinalizer(o.UID, f, o.ResourceVersion); err == nil {
						changed = true
					}
				}
			}
		}
	}

	// 4) 汇总被拦住太久的删除,标红并说明卡在谁身上(需求 8)
	for _, o := range snap {
		cur, ok := c.st.Get(o.UID)
		if !ok || !cur.Terminating() {
			continue
		}
		waited := now - cur.DeletionTick
		if waited < c.blockedAfter {
			continue
		}
		ev.Blocked = append(ev.Blocked, BlockedObj{
			Obj: cur.String(), UID: cur.UID, Since: cur.DeletionTick, Waited: waited,
			Reasons: waitReasons(cur, depsOf, c.cleanerUp()),
		})
	}

	c.mu.Lock()
	c.lastInvalid = ev.Errors
	c.lastBlocked = ev.Blocked
	c.mu.Unlock()
	if len(ev.Deleted) > 0 || len(ev.Errors) > 0 || len(ev.Blocked) > 0 {
		c.rec.Add(ev)
	}
	return changed
}

// waitReasons 解释一个删除中的对象在等什么。
func waitReasons(o *Object, depsOf map[string][]*Object, cleanerUp bool) []string {
	var out []string
	for _, f := range o.Finalizers {
		switch {
		case f == FinalizerForeground:
			deps := depsOf[o.UID]
			if len(deps) == 0 {
				out = append(out, "等待下属删除完毕")
			}
			for _, d := range deps {
				out = append(out, "等待下属 "+d.String()+" 删除")
			}
		case strings.HasPrefix(f, ExternalFinalizerPrefix):
			if cleanerUp {
				out = append(out, "等待外部清理回报: "+f)
			} else {
				out = append(out, "外部清理组件不在,卡在: "+f)
			}
		default:
			out = append(out, "等待终结标记: "+f)
		}
	}
	if len(out) == 0 {
		out = append(out, "等待最终移除")
	}
	return out
}
