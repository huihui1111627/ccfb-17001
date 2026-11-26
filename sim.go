package main

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
)

var namespaces = []string{"ice-show", "light-ctl", "live-stream", "cashier"}
var dependentKinds = []string{"Replica", "Config", "Volume", "Ticket"}
var externalFinalizers = []string{"external/volume-release", "external/lb-detach", "external/cdn-flush"}

// pendingOwner 预生成 UID、稍后才真正创建的属主(需求 5:属主后创建)。
type pendingOwner struct {
	obj      *Object
	arriveIn int
}

type Sim struct {
	mu      sync.Mutex
	rnd     *rand.Rand
	st      *Store
	rec     *Recorder
	gc      *Collector
	cleaner atomic.Bool
	grace   int64
	blocked int64
	seq     int
	pending []pendingOwner
	shows   []string // 可能还活着的 Show UID,用来挑选删除/认领目标
}

func NewSim(seed int64, grace, blocked int64) *Sim {
	s := &Sim{
		rnd:     rand.New(rand.NewSource(seed)),
		st:      NewStore(),
		rec:     NewRecorder(500),
		grace:   grace,
		blocked: blocked,
	}
	s.cleaner.Store(true)
	s.gc = NewCollector(s.st, s.rec, grace, blocked, s.cleaner.Load)
	return s
}

func (s *Sim) count() int { return s.st.Count() }

// restartGC 重启回收器:丢掉整个 Collector,只留 Store 和事件日志(需求 6)。
func (s *Sim) restartGC() {
	s.gc = NewCollector(s.st, s.rec, s.grace, s.blocked, s.cleaner.Load)
}

func (s *Sim) tickPending() {
	var rest []pendingOwner
	for _, p := range s.pending {
		p.arriveIn--
		if p.arriveIn <= 0 {
			if created, err := s.st.Create(p.obj); err == nil {
				s.shows = append(s.shows, created.UID)
			}
		} else {
			rest = append(rest, p)
		}
	}
	s.pending = rest
}

// ---- 各种随机操作 ----

func (s *Sim) opCreateShow(r *rand.Rand) {
	s.seq++
	ns := namespaces[r.Intn(len(namespaces))]
	show := &Object{Kind: "Show", Namespace: ns, Name: fmt.Sprintf("show-%d", s.seq)}
	show, err := s.st.Create(show)
	if err != nil {
		return
	}
	s.shows = append(s.shows, show.UID)
	n := 1 + r.Intn(4)
	for i := 0; i < n; i++ {
		kind := dependentKinds[r.Intn(len(dependentKinds))]
		child := &Object{
			Kind: kind, Namespace: ns,
			Name:      fmt.Sprintf("%s-%s-%d", show.Name, strings.ToLower(kind), i),
			OwnerRefs: []OwnerRef{{Kind: "Show", Name: show.Name, UID: show.UID}},
		}
		if r.Intn(5) == 0 {
			child.Finalizers = append(child.Finalizers, externalFinalizers[r.Intn(len(externalFinalizers))])
		}
		child, err := s.st.Create(child)
		if err != nil {
			continue
		}
		// 链条:Replica 再带一个 Volume(两级从属)
		if kind == "Replica" && r.Intn(2) == 0 {
			vol := &Object{
				Kind: "Volume", Namespace: ns,
				Name:      child.Name + "-vol",
				OwnerRefs: []OwnerRef{{Kind: "Replica", Name: child.Name, UID: child.UID}},
			}
			if r.Intn(3) == 0 {
				vol.Finalizers = append(vol.Finalizers, "external/volume-release")
			}
			s.st.Create(vol)
		}
		// 共享配置:同时挂在两个节目名下,一个节目下线不能带走它
		if kind == "Config" && r.Intn(3) == 0 && len(s.shows) > 1 {
			for tries := 0; tries < 4; tries++ {
				otherUID := s.shows[r.Intn(len(s.shows))]
				if otherUID == show.UID {
					continue
				}
				other, ok := s.st.Get(otherUID)
				if !ok || other.Namespace != ns {
					continue
				}
				s.st.SetOwnerRefs(child.UID, append(child.OwnerRefs,
					OwnerRef{Kind: "Show", Name: other.Name, UID: other.UID}))
				break
			}
		}
	}
}

// opDelete 三种删除方式:后台级联 / 前台级联 / 孤儿(保留下属)。
func (s *Sim) opDelete(r *rand.Rand, mode string) {
	var o *Object
	if r.Intn(10) < 6 && len(s.shows) > 0 {
		for tries := 0; tries < 5; tries++ {
			if cur, ok := s.st.Get(s.shows[r.Intn(len(s.shows))]); ok {
				o = cur
				break
			}
		}
	}
	if o == nil {
		o = s.st.Random(r)
	}
	if o == nil {
		return
	}
	switch mode {
	case "background":
		s.st.Delete(o.UID, 0)
	case "foreground":
		s.st.AddFinalizer(o.UID, FinalizerForeground)
		s.st.Delete(o.UID, 0)
	case "orphan":
		for _, dUID := range s.st.Dependents(o.UID) {
			d, ok := s.st.Get(dUID)
			if !ok {
				continue
			}
			var refs []OwnerRef
			for _, ref := range d.OwnerRefs {
				if ref.UID != o.UID {
					refs = append(refs, ref)
				}
			}
			s.st.SetOwnerRefs(d.UID, refs)
		}
		s.st.Delete(o.UID, 0)
	}
}

// opTransfer 把对象从一个属主名下转到另一个属主名下(需求 1)。
func (s *Sim) opTransfer(r *rand.Rand) {
	o := s.st.Random(r)
	if o == nil || len(o.OwnerRefs) == 0 || o.Terminating() || len(s.shows) == 0 {
		return
	}
	for tries := 0; tries < 6; tries++ {
		cand, ok := s.st.Get(s.shows[r.Intn(len(s.shows))])
		if !ok || cand.Namespace != o.Namespace || cand.UID == o.UID {
			continue
		}
		refs := append([]OwnerRef(nil), o.OwnerRefs...)
		refs[r.Intn(len(refs))] = OwnerRef{Kind: "Show", Name: cand.Name, UID: cand.UID}
		s.st.SetOwnerRefs(o.UID, refs)
		return
	}
}

// opCorrupt 写错属主声明:未注册类型 / 类型对不上 / 跨命名空间(需求 2、4)。
func (s *Sim) opCorrupt(r *rand.Rand) {
	o := s.st.Random(r)
	if o == nil || len(o.OwnerRefs) == 0 {
		return
	}
	refs := append([]OwnerRef(nil), o.OwnerRefs...)
	i := r.Intn(len(refs))
	switch r.Intn(3) {
	case 0:
		refs[i].Kind = "NoSuchKind"
	case 1:
		for _, k := range []string{"Config", "Volume", "Ticket", "Merchant"} {
			if k != refs[i].Kind {
				refs[i].Kind = k
				break
			}
		}
	case 2:
		refs[i].Namespace = "elsewhere"
	}
	s.st.SetOwnerRefs(o.UID, refs)
}

// opCreateDangling 声明一个根本不存在的属主(需求 5)。
func (s *Sim) opCreateDangling(r *rand.Rand) {
	s.seq++
	ns := namespaces[r.Intn(len(namespaces))]
	o := &Object{
		Kind: dependentKinds[r.Intn(len(dependentKinds))], Namespace: ns,
		Name:      fmt.Sprintf("stray-%d", s.seq),
		OwnerRefs: []OwnerRef{{Kind: "Show", Name: fmt.Sprintf("ghost-%d", s.seq), UID: fmt.Sprintf("uid-ghost-%d", s.seq)}},
	}
	s.st.Create(o)
}

// opCreateLateOwner 先建下属、后建属主(需求 5)。
func (s *Sim) opCreateLateOwner(r *rand.Rand) {
	s.seq++
	ns := namespaces[r.Intn(len(namespaces))]
	show := &Object{Kind: "Show", Namespace: ns, Name: fmt.Sprintf("late-%d", s.seq), UID: fmt.Sprintf("uid-late-%d", s.seq)}
	dep := &Object{
		Kind: "Replica", Namespace: ns,
		Name:      fmt.Sprintf("late-%d-replica", s.seq),
		OwnerRefs: []OwnerRef{{Kind: "Show", Name: show.Name, UID: show.UID}},
	}
	if _, err := s.st.Create(dep); err != nil {
		return
	}
	s.pending = append(s.pending, pendingOwner{obj: show, arriveIn: 1 + r.Intn(3)})
}

// opFinalizerChurn 随机挂/摘外部终结标记(需求 3)。
func (s *Sim) opFinalizerChurn(r *rand.Rand) {
	o := s.st.Random(r)
	if o == nil {
		return
	}
	var ext []string
	for _, f := range o.Finalizers {
		if strings.HasPrefix(f, ExternalFinalizerPrefix) {
			ext = append(ext, f)
		}
	}
	if len(ext) > 0 && r.Intn(2) == 0 {
		s.st.RemoveFinalizer(o.UID, ext[r.Intn(len(ext))], 0)
	} else {
		s.st.AddFinalizer(o.UID, externalFinalizers[r.Intn(len(externalFinalizers))])
	}
}

func (s *Sim) opToggleCleaner() {
	s.cleaner.Store(!s.cleaner.Load())
}

// randomMutation 随机来一发变更。加 s.mu,并发搅扰阶段也由它进入。
func (s *Sim) randomMutation(r *rand.Rand) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tickPending()
	switch w := r.Intn(100); {
	case w < 22:
		s.opCreateShow(r)
	case w < 34:
		s.opDelete(r, "background")
	case w < 44:
		s.opDelete(r, "foreground")
	case w < 50:
		s.opDelete(r, "orphan")
	case w < 60:
		s.opTransfer(r)
	case w < 66:
		s.opCorrupt(r)
	case w < 72:
		s.opCreateDangling(r)
	case w < 78:
		s.opCreateLateOwner(r)
	case w < 88:
		s.opFinalizerChurn(r)
	case w < 92:
		s.opToggleCleaner()
	default:
		s.opCreateShow(r)
	}
}

// concurrentChurn 一边跑回收、一边有"别人"并发地改从属关系(需求 7)。
// 搅扰者做固定数量的变更,与回收器并发交错。
func (s *Sim) concurrentChurn(cycles, mutations int) {
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r := rand.New(rand.NewSource(s.rnd.Int63()))
		for i := 0; i < mutations; i++ {
			s.randomMutation(r)
		}
		close(done)
	}()
	for i := 0; i < cycles; i++ {
		s.gc.RunCycle()
		s.st.Advance()
	}
	<-done
	wg.Wait()
}

// settle 跑回收直到静止(连续 grace+3 轮无变化),然后和参照结果比对。
func (s *Sim) settle() []string {
	snap0 := s.st.List()
	now0 := s.st.Now()
	quiet := 0
	need := int(s.grace) + 3
	for quiet < need {
		changed := s.gc.RunCycle()
		s.st.Advance()
		if changed {
			quiet = 0
		} else {
			quiet++
		}
		if s.st.Now()-now0 > 1000 {
			return []string{"回收器 1000 拍内无法静止"}
		}
	}
	expected := ReferenceCollect(snap0, s.cleaner.Load(), s.st.Now())
	return DiffState(s.st.List(), expected)
}

func countTerminating(objs []*Object) int {
	n := 0
	for _, o := range objs {
		if o.Terminating() {
			n++
		}
	}
	return n
}

// RunFuzz 自测:固定种子生成对象和从属关系,随机删除/挂摘终结标记/重启回收器/
// 并发改从属关系,每一步结束后和参照结果比对。
func RunFuzz(seed int64, steps, targetObjects int, verbose bool) error {
	s := NewSim(seed, 5, 8)
	for s.count() < targetObjects {
		s.opCreateShow(s.rnd)
	}
	for step := 0; step < steps; step++ {
		for k := 0; k < 25; k++ {
			s.randomMutation(s.rnd)
		}
		if s.rnd.Intn(4) == 0 {
			s.restartGC()
		}
		if step%6 == 2 {
			s.concurrentChurn(12, 300)
		}
		diffs := s.settle()
		if len(diffs) > 0 {
			if len(diffs) > 10 {
				diffs = append(diffs[:10], fmt.Sprintf("……共 %d 处不吻合", len(diffs)))
			}
			return fmt.Errorf("第 %d 步与参照结果不吻合:\n%s", step, strings.Join(diffs, "\n"))
		}
		if verbose {
			fmt.Printf("  step %d/%d ok  对象=%d 删除中=%d 清理组件=%v\n",
				step+1, steps, s.count(), countTerminating(s.st.List()), s.cleaner.Load())
		}
	}
	return nil
}
