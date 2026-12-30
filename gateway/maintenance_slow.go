package main

func (h *maintenanceHistory) repeatedlySlow(ref mediaRef) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.entries[ref.Hash+"-"+ref.Index].SlowProgress >= 3
}
