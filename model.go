package main

// OwnerRef 声明一条从属关系:本对象隶属于某个属主对象。
type OwnerRef struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"` // 为空表示与本对象同命名空间
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

// Object 是编排系统里的一个资源对象(节目、副本、配置、存储卷……)。
type Object struct {
	UID             string            `json:"uid"`
	Kind            string            `json:"kind"`
	Namespace       string            `json:"namespace"`
	Name            string            `json:"name"`
	OwnerRefs       []OwnerRef        `json:"ownerRefs,omitempty"`
	Finalizers      []string          `json:"finalizers,omitempty"`
	DeletionTick    int64             `json:"deletionTick,omitempty"` // 0 = 未在删除
	Annotations     map[string]string `json:"annotations,omitempty"`
	ResourceVersion int64             `json:"resourceVersion"`
}

func (o *Object) Clone() *Object {
	c := *o
	c.OwnerRefs = append([]OwnerRef(nil), o.OwnerRefs...)
	c.Finalizers = append([]string(nil), o.Finalizers...)
	if o.Annotations != nil {
		c.Annotations = make(map[string]string, len(o.Annotations))
		for k, v := range o.Annotations {
			c.Annotations[k] = v
		}
	}
	return &c
}

func (o *Object) Terminating() bool { return o.DeletionTick != 0 }

func (o *Object) HasFinalizer(f string) bool {
	for _, x := range o.Finalizers {
		if x == f {
			return true
		}
	}
	return false
}

func (o *Object) String() string { return o.Kind + "/" + o.Namespace + "/" + o.Name }

func keyOf(kind, ns, name string) string { return kind + "|" + ns + "|" + name }

// RegisteredKinds 编排系统里注册过的资源类型。
var RegisteredKinds = map[string]bool{
	"Show": true, "Replica": true, "Config": true,
	"Volume": true, "Ticket": true, "Merchant": true,
}

// RefStatus 是一条属主声明的核验结果。
type RefStatus int

const (
	RefAlive        RefStatus = iota // 属主存在且 UID 一致
	RefStale                         // 同名属主存在但 UID 对不上:旧属主已被删除重建
	RefAbsent                        // 这个类型+名字的对象不存在(可能还没建,也可能已删)
	RefUnknownKind                   // 声明的属主类型没注册过
	RefKindMismatch                  // 名字存在,但实际对象的类型和声明的对不上
	RefCrossNS                       // 属主声明跨了命名空间
)

func (s RefStatus) Reason() string {
	switch s {
	case RefStale:
		return "同名属主 UID 对不上"
	case RefAbsent:
		return "属主不存在"
	case RefUnknownKind:
		return "属主类型未注册"
	case RefKindMismatch:
		return "属主类型与实际对象不符"
	case RefCrossNS:
		return "属主声明跨命名空间"
	}
	return ""
}

// index 是一份对象快照上的查询索引。
type index struct {
	byUID       map[string]*Object
	byKey       map[string]*Object
	kindsByName map[string]map[string]bool // ns|name -> 存在的类型集合
}

func buildIndex(objs []*Object) *index {
	idx := &index{
		byUID:       make(map[string]*Object, len(objs)),
		byKey:       make(map[string]*Object, len(objs)),
		kindsByName: make(map[string]map[string]bool, len(objs)),
	}
	for _, o := range objs {
		idx.byUID[o.UID] = o
		idx.byKey[keyOf(o.Kind, o.Namespace, o.Name)] = o
		nk := o.Namespace + "|" + o.Name
		if idx.kindsByName[nk] == nil {
			idx.kindsByName[nk] = map[string]bool{}
		}
		idx.kindsByName[nk][o.Kind] = true
	}
	return idx
}

// classifyRef 核验一条属主声明。属主一律在本对象的命名空间里解析。
func classifyRef(idx *index, obj *Object, r OwnerRef) RefStatus {
	if r.Namespace != "" && r.Namespace != obj.Namespace {
		return RefCrossNS
	}
	if !RegisteredKinds[r.Kind] {
		return RefUnknownKind
	}
	owner, ok := idx.byKey[keyOf(r.Kind, obj.Namespace, r.Name)]
	if !ok {
		if _, exists := idx.kindsByName[obj.Namespace+"|"+r.Name]; exists {
			return RefKindMismatch
		}
		return RefAbsent
	}
	if owner.UID != r.UID {
		return RefStale
	}
	return RefAlive
}
