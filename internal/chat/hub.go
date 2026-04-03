package chat

import "sync"

type Hub struct {
	mu    sync.RWMutex
	rooms map[string]*Room
}

func NewHub() *Hub {
	return &Hub{rooms: make(map[string]*Room)}
}

func (h *Hub) GetRoom(name string) *Room {
	h.mu.Lock()
	defer h.mu.Unlock()

	if room, ok := h.rooms[name]; ok {
		return room
	}

	room := NewRoom(name, h)
	h.rooms[name] = room
	go room.Run()
	return room
}

func (h *Hub) deleteRoom(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.rooms, name)
}

func (h *Hub) HasRoom(name string) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, ok := h.rooms[name]
	return ok
}
