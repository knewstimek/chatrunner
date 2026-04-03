package chat

import "sync/atomic"

const roomChannelBufferSize = 256

type Room struct {
	name       string
	hub        *Hub
	register   chan *Client
	unregister chan *Client
	broadcast  chan []byte
	done       chan struct{}
	clients    map[*Client]struct{}
	closed     atomic.Bool
}

func NewRoom(name string, hub *Hub) *Room {
	return &Room{
		name:       name,
		hub:        hub,
		register:   make(chan *Client, roomChannelBufferSize),
		unregister: make(chan *Client, roomChannelBufferSize),
		broadcast:  make(chan []byte, roomChannelBufferSize),
		done:       make(chan struct{}, 1),
		clients:    make(map[*Client]struct{}),
	}
}

func (r *Room) Name() string {
	return r.name
}

func (r *Room) Register(c *Client) {
	if c == nil || r.closed.Load() {
		if c != nil {
			c.Shutdown()
		}
		return
	}

	r.register <- c
}

func (r *Room) Unregister(c *Client) {
	if c == nil || r.closed.Load() {
		return
	}

	r.unregister <- c
}

func (r *Room) Broadcast(payload []byte) {
	if r.closed.Load() || len(payload) == 0 {
		return
	}

	message := make([]byte, len(payload))
	copy(message, payload)

	select {
	case r.broadcast <- message:
	default:
	}
}

func (r *Room) Close() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}

	select {
	case r.done <- struct{}{}:
	default:
	}
}

func (r *Room) Run() {
	for {
		select {
		case c := <-r.register:
			r.clients[c] = struct{}{}
		case c := <-r.unregister:
			if _, ok := r.clients[c]; ok {
				delete(r.clients, c)
				c.Shutdown()
			}
			if len(r.clients) == 0 {
				r.hub.deleteRoom(r.name)
				r.Close()
			}
		case payload := <-r.broadcast:
			for c := range r.clients {
				c.Send(payload)
			}
		case <-r.done:
			for c := range r.clients {
				c.Shutdown()
			}
			return
		}
	}
}
