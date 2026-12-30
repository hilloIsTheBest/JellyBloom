package main

import "sync"

var requestWarmMu sync.Mutex

// Requests that are still far from finished wait here, so that nearly
// complete ones are not held up by a full queue of the others.
var (
	laterWarmQueue  = make(chan mediaRef, 16)
	laterWarmOwners sync.Map
)

// Request ownership lasts from enqueue until release, so this capacity must
// exceed the worker count or requests can never fill every worker. After three
// request slices one slice goes to the other lanes, which take turns, so none
// of them starves.
func nextMaintenance(streak *warmStreak) (mediaRef, bool) {
	others := [2]chan mediaRef{laterWarmQueue, maintenanceQueue}
	if streak.repairNext {
		others[0], others[1] = others[1], others[0]
	}
	took := func(queue chan mediaRef) {
		if queue == requestWarmQueue {
			streak.requests++
			return
		}
		streak.requests, streak.repairNext = 0, queue == laterWarmQueue
	}
	order := []chan mediaRef{requestWarmQueue, others[0], others[1]}
	if streak.requests >= 3 {
		order = []chan mediaRef{others[0], others[1], requestWarmQueue}
	}
	for _, queue := range order {
		select {
		case ref, ok := <-queue:
			took(queue)
			return ref, ok
		default:
		}
	}
	select {
	case ref := <-requestWarmQueue:
		took(requestWarmQueue)
		return ref, true
	case ref := <-laterWarmQueue:
		took(laterWarmQueue)
		return ref, true
	case ref, ok := <-maintenanceQueue:
		took(maintenanceQueue)
		return ref, ok
	}
}

type warmStreak struct {
	requests   int
	repairNext bool
}

func enqueueRequestWarm(ref mediaRef) bool {
	return enqueueOwnedWarm(ref, requestWarmQueue, &requestWarmOwners)
}

func enqueueLaterWarm(ref mediaRef) bool {
	return enqueueOwnedWarm(ref, laterWarmQueue, &laterWarmOwners)
}

func enqueueOwnedWarm(ref mediaRef, queue chan mediaRef, owners *sync.Map) bool {
	requestWarmMu.Lock()
	defer requestWarmMu.Unlock()
	key := ref.Hash + "-" + ref.Index
	if _, owned := owners.Load(key); !owned && syncMapSize(owners) >= cap(queue) {
		return false
	}
	owners.Store(key, struct{}{})
	if _, loaded := maintenanceQueued.LoadOrStore(key, struct{}{}); loaded {
		return true
	}

	select {
	case queue <- ref:
		return true
	default:
		maintenanceQueued.Delete(key)
		owners.Delete(key)
		return false
	}
}

func releaseMaintenance(ref mediaRef) {
	requestWarmMu.Lock()
	defer requestWarmMu.Unlock()
	key := ref.Hash + "-" + ref.Index
	maintenanceQueued.Delete(key)
	requestWarmOwners.Delete(key)
	laterWarmOwners.Delete(key)
}
