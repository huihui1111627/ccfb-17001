package main

import (
	"fmt"
	"strings"
)

// ReferenceCollect 参照实现:不管回收器怎么增量处理,这里从一份快照出发,
// 按规则反复从头遍历整张关系图,直到状态不再变化,算出最终应该剩下的对象。
// 调用前提:收尾阶段时钟已推进得足够久,悬空宽限期一律视为已过。
func ReferenceCollect(snap []*Object, cleanerUp bool, now int64) map[string]*Object {
	state := map[string]*Object{}
	for _, o := range snap {
		state[o.UID] = o.Clone()
	}

	for {
		changed := false
		objs := make([]*Object, 0, len(state))
		for _, o := range state {
			objs = append(objs, o)
		}
		idx := buildIndex(objs)
		depsOf := map[string][]*Object{}
		for _, o := range objs {
			for _, r := range o.OwnerRefs {
				depsOf[r.UID] = append(depsOf[r.UID], o)
			}
		}

		// 孤儿回收:没有存活属主、没有非法声明,全部属主悬空即删
		for _, o := range objs {
			if o.Terminating() || len(o.OwnerRefs) == 0 {
				continue
			}
			hasAlive, hasInvalid := false, false
			for _, r := range o.OwnerRefs {
				switch classifyRef(idx, o, r) {
				case RefAlive:
					hasAlive = true
				case RefUnknownKind, RefKindMismatch, RefCrossNS:
					hasInvalid = true
				}
			}
			if hasAlive || hasInvalid {
				continue
			}
			refDelete(state, o, now)
			changed = true
		}

		// 前台级联
		for _, o := range objs {
			cur, ok := state[o.UID]
			if !ok || !cur.Terminating() || !cur.HasFinalizer(FinalizerForeground) {
				continue
			}
			remaining := false
			for _, d := range depsOf[o.UID] {
				if d.UID == o.UID {
					continue
				}
				dd, ok := state[d.UID]
				if !ok {
					continue
				}
				if !dd.Terminating() {
					refDelete(state, dd, now)
					changed = true
				}
				if _, still := state[d.UID]; still {
					remaining = true
				}
			}
			if !remaining {
				refRemoveFinalizer(state, cur, FinalizerForeground)
				changed = true
			}
		}

		// 外部清理组件
		if cleanerUp {
			for _, o := range objs {
				cur, ok := state[o.UID]
				if !ok || !cur.Terminating() {
					continue
				}
				for _, f := range append([]string(nil), cur.Finalizers...) {
					if strings.HasPrefix(f, ExternalFinalizerPrefix) {
						refRemoveFinalizer(state, cur, f)
						changed = true
					}
				}
			}
		}

		if !changed {
			return state
		}
	}
}

func refDelete(state map[string]*Object, o *Object, now int64) {
	if o.DeletionTick == 0 {
		o.DeletionTick = now
	}
	if len(o.Finalizers) == 0 {
		delete(state, o.UID)
	}
}

func refRemoveFinalizer(state map[string]*Object, o *Object, f string) {
	out := make([]string, 0, len(o.Finalizers))
	for _, x := range o.Finalizers {
		if x != f {
			out = append(out, x)
		}
	}
	o.Finalizers = out
	if o.DeletionTick != 0 && len(o.Finalizers) == 0 {
		delete(state, o.UID)
	}
}

// DiffState 比对回收器实际结果和参照结果,返回所有不吻合之处。
// 只比对语义状态(在不在、删没删、终结标记、属主声明),
// 不比注解和资源版本号这些实现细节。
func DiffState(actual []*Object, expected map[string]*Object) []string {
	var diffs []string
	am := make(map[string]*Object, len(actual))
	for _, o := range actual {
		am[o.UID] = o
	}
	for uid, e := range expected {
		a, ok := am[uid]
		if !ok {
			diffs = append(diffs, "误删: "+e.String()+" ("+uid+") 应该还在")
			continue
		}
		if a.Terminating() != e.Terminating() {
			diffs = append(diffs, fmt.Sprintf("状态不符: %s 删除中=%v,应为 %v", a.String(), a.Terminating(), e.Terminating()))
		}
		if !sameStrings(a.Finalizers, e.Finalizers) {
			diffs = append(diffs, fmt.Sprintf("终结标记不符: %s 实际%v 应为%v", a.String(), a.Finalizers, e.Finalizers))
		}
		if !sameRefs(a.OwnerRefs, e.OwnerRefs) {
			diffs = append(diffs, fmt.Sprintf("属主声明不符: %s 实际%v 应为%v", a.String(), a.OwnerRefs, e.OwnerRefs))
		}
	}
	for uid, a := range am {
		if _, ok := expected[uid]; !ok {
			diffs = append(diffs, "漏删: "+a.String()+" ("+uid+") 应该被删掉")
		}
	}
	return diffs
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	cnt := map[string]int{}
	for _, x := range a {
		cnt[x]++
	}
	for _, x := range b {
		cnt[x]--
		if cnt[x] < 0 {
			return false
		}
	}
	return true
}

func sameRefs(a, b []OwnerRef) bool {
	if len(a) != len(b) {
		return false
	}
	used := make([]bool, len(b))
outer:
	for _, x := range a {
		for i, y := range b {
			if !used[i] && x == y {
				used[i] = true
				continue outer
			}
		}
		return false
	}
	return true
}
