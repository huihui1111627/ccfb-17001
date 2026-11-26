package main

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
)

var (
	ErrNotFound = errors.New("对象不存在")
	ErrConflict = errors.New("并发冲突:对象已被修改")
	ErrExists   = errors.New("同名对象已存在")
)

// Store 模拟 API Server 的持久化存储。
// 回收器重启后唯一可信的状态来源;所有写操作带资源版本号,支持乐观并发控制。
type Store struct {
	mu    sync.Mutex
	byUID map[string]*Object
	byKey map[string]string
	deps  map[string]map[string]bool // 属主 UID -> 下属 UID 集合
	rv    int64
	tick  int64 // 逻辑时钟
}

func NewStore() *Store {
	return &Store{
		byUID: map[string]*Object{},
		byKey: map[string]string{},
		deps:  map[string]map[string]bool{},
		tick:  1,
	}
}

func (s *Store) Advance() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tick++
	return s.tick
}

func (s *Store) Now() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tick
}

func (s *Store) nextRV() int64 { s.rv++; return s.rv }

func (s *Store) Create(o *Object) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o.UID == "" {
		o.UID = fmt.Sprintf("uid-%d", s.nextRV())
	}
	if _, ok := s.byUID[o.UID]; ok {
		return nil, ErrExists
	}
	k := keyOf(o.Kind, o.Namespace, o.Name)
	if _, ok := s.byKey[k]; ok {
		return nil, ErrExists
	}
	c := o.Clone()
	c.ResourceVersion = s.nextRV()
	s.byUID[c.UID] = c
	s.byKey[k] = c.UID
	for _, r := range c.OwnerRefs {
		if s.deps[r.UID] == nil {
			s.deps[r.UID] = map[string]bool{}
		}
		s.deps[r.UID][c.UID] = true
	}
	return c.Clone(), nil
}

func (s *Store) Get(uid string) (*Object, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.byUID[uid]
	if !ok {
		return nil, false
	}
	return o.Clone(), true
}

func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byUID)
}

func (s *Store) List() []*Object {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Object, 0, len(s.byUID))
	for _, o := range s.byUID {
		out = append(out, o.Clone())
	}
	return out
}

// Dependents 返回声明了 uid 为属主的对象 UID 列表。
func (s *Store) Dependents(uid string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for d := range s.deps[uid] {
		out = append(out, d)
	}
	return out
}

func (s *Store) Random(r *rand.Rand) *Object {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.byUID) == 0 {
		return nil
	}
	n := r.Intn(len(s.byUID))
	for _, o := range s.byUID {
		if n == 0 {
			return o.Clone()
		}
		n--
	}
	return nil
}

func (s *Store) mutate(uid string, fn func(o *Object)) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.byUID[uid]
	if !ok {
		return nil, ErrNotFound
	}
	c := o.Clone()
	fn(c)
	c.ResourceVersion = s.nextRV()
	s.byUID[uid] = c
	return c.Clone(), nil
}

// SetOwnerRefs 整体替换属主声明(转移、认领、纠错都走这里)。
func (s *Store) SetOwnerRefs(uid string, refs []OwnerRef) (*Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.byUID[uid]
	if !ok {
		return nil, ErrNotFound
	}
	c := o.Clone()
	c.OwnerRefs = append([]OwnerRef(nil), refs...)
	c.ResourceVersion = s.nextRV()
	s.byUID[uid] = c
	for _, r := range o.OwnerRefs {
		delete(s.deps[r.UID], uid)
	}
	for _, r := range c.OwnerRefs {
		if s.deps[r.UID] == nil {
			s.deps[r.UID] = map[string]bool{}
		}
		s.deps[r.UID][uid] = true
	}
	return c.Clone(), nil
}

func (s *Store) SetAnnotation(uid, k, v string) (*Object, error) {
	return s.mutate(uid, func(o *Object) {
		if o.Annotations == nil {
			o.Annotations = map[string]string{}
		}
		o.Annotations[k] = v
	})
}

func (s *Store) AddFinalizer(uid, f string) (*Object, error) {
	return s.mutate(uid, func(o *Object) {
		if !o.HasFinalizer(f) {
			o.Finalizers = append(o.Finalizers, f)
		}
	})
}

// Delete 发起删除。有终结标记时只打删除时间戳(进入"删除中"),
// 没有终结标记时立即移除。expectRV > 0 时做乐观并发检查。
func (s *Store) Delete(uid string, expectRV int64) (gone bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.byUID[uid]
	if !ok {
		return false, ErrNotFound
	}
	if expectRV > 0 && o.ResourceVersion != expectRV {
		return false, ErrConflict
	}
	if o.DeletionTick == 0 {
		o.DeletionTick = s.tick
	}
	o.ResourceVersion = s.nextRV()
	if len(o.Finalizers) == 0 {
		s.removeLocked(o)
		return true, nil
	}
	return false, nil
}

// RemoveFinalizer 摘除终结标记;删除中的对象摘完最后一个标记才真正消失。
func (s *Store) RemoveFinalizer(uid, f string, expectRV int64) (gone bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, ok := s.byUID[uid]
	if !ok {
		return false, ErrNotFound
	}
	if expectRV > 0 && o.ResourceVersion != expectRV {
		return false, ErrConflict
	}
	out := make([]string, 0, len(o.Finalizers))
	found := false
	for _, x := range o.Finalizers {
		if x == f && !found {
			found = true
			continue
		}
		out = append(out, x)
	}
	if !found {
		return false, nil
	}
	o.Finalizers = out
	o.ResourceVersion = s.nextRV()
	if o.DeletionTick != 0 && len(o.Finalizers) == 0 {
		s.removeLocked(o)
		return true, nil
	}
	return false, nil
}

func (s *Store) removeLocked(o *Object) {
	delete(s.byUID, o.UID)
	delete(s.byKey, keyOf(o.Kind, o.Namespace, o.Name))
	for _, r := range o.OwnerRefs {
		delete(s.deps[r.UID], o.UID)
	}
	delete(s.deps, o.UID)
}
