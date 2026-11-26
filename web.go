package main

import (
	_ "embed"
	"encoding/json"
	"net/http"
	"time"
)

//go:embed static/index.html
var indexHTML []byte

type nodeJSON struct {
	UID        string   `json:"uid"`
	Kind       string   `json:"kind"`
	NS         string   `json:"ns"`
	Name       string   `json:"name"`
	Owners     []string `json:"owners"`
	Finalizers []string `json:"finalizers,omitempty"`
	Term       bool     `json:"term"`
	Blocked    bool     `json:"blocked"`
}

type deletingJSON struct {
	Obj     string   `json:"obj"`
	UID     string   `json:"uid"`
	Since   int64    `json:"since"`
	Reasons []string `json:"reasons"`
}

type stateResponse struct {
	Tick      int64          `json:"tick"`
	Cycle     int            `json:"cycle"`
	CleanerUp bool           `json:"cleanerUp"`
	Total     int            `json:"total"`
	Objects   []nodeJSON     `json:"objects"`
	Deleting  []deletingJSON `json:"deleting"`
	Blocked   []BlockedObj   `json:"blocked"`
	Invalids  []InvalidRef   `json:"invalids"`
}

// Serve 起网页:后台持续跑一个模拟负载,页面实时看回收过程。
func Serve(addr string, seed int64, webObjects int) {
	sim := NewSim(seed, 5, 8)
	for sim.count() < webObjects {
		sim.opCreateShow(sim.rnd)
	}
	go func() {
		for {
			time.Sleep(350 * time.Millisecond)
			n := 1 + sim.rnd.Intn(3)
			for i := 0; i < n; i++ {
				sim.randomMutation(sim.rnd)
			}
			if sim.rnd.Intn(30) == 0 {
				sim.restartGC()
			}
			sim.gc.RunCycle()
			sim.st.Advance()
		}
	}()

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(indexHTML)
	})
	http.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		objs := sim.st.List()
		depsOf := map[string][]*Object{}
		for _, o := range objs {
			for _, ref := range o.OwnerRefs {
				depsOf[ref.UID] = append(depsOf[ref.UID], o)
			}
		}
		blocked := sim.gc.LastBlocked()
		if blocked == nil {
			blocked = []BlockedObj{}
		}
		invalids := sim.gc.LastInvalid()
		if invalids == nil {
			invalids = []InvalidRef{}
		}
		blockedSet := map[string]bool{}
		for _, b := range blocked {
			blockedSet[b.UID] = true
		}
		resp := stateResponse{
			Tick: sim.st.Now(), Cycle: sim.gc.Cycle(), CleanerUp: sim.cleaner.Load(),
			Total: len(objs), Blocked: blocked, Invalids: invalids,
			Objects: []nodeJSON{}, Deleting: []deletingJSON{},
		}
		for _, o := range objs {
			n := nodeJSON{
				UID: o.UID, Kind: o.Kind, NS: o.Namespace, Name: o.Name,
				Term: o.Terminating(), Finalizers: o.Finalizers, Blocked: blockedSet[o.UID],
			}
			for _, ref := range o.OwnerRefs {
				n.Owners = append(n.Owners, ref.UID)
			}
			resp.Objects = append(resp.Objects, n)
			if o.Terminating() {
				resp.Deleting = append(resp.Deleting, deletingJSON{
					Obj: o.String(), UID: o.UID, Since: o.DeletionTick,
					Reasons: waitReasons(o, depsOf, sim.cleaner.Load()),
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	})
	http.HandleFunc("/api/events", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(sim.rec.Recent(120))
	})
	if err := http.ListenAndServe(addr, nil); err != nil {
		panic(err)
	}
}
