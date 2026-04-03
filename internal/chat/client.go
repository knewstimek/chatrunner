package chat

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type MessageHandler func(*Client, []byte)

type Client struct {
	conn      *websocket.Conn
	room      *Room
	send      chan []byte
	done      chan struct{}
	roomClose sync.Once
	shutdown  sync.Once
	handler   MessageHandler
}

const (
	writeWait      = 10 * time.Second
	pongWait       = 60 * time.Second
	pingPeriod     = (pongWait * 9) / 10
	maxMessageSize = 512
	sendBuf        = 32
)

func NewClient(conn *websocket.Conn, room *Room, handler MessageHandler) *Client {
	if handler == nil {
		handler = func(c *Client, payload []byte) {
			if c.room != nil {
				c.room.Broadcast(payload)
			}
		}
	}

	return &Client{
		conn:    conn,
		room:    room,
		send:    make(chan []byte, sendBuf),
		done:    make(chan struct{}),
		handler: handler,
	}
}

func (c *Client) Start() {
	go c.readPump()
	go c.writePump()
}

func (c *Client) Room() *Room {
	return c.room
}

func (c *Client) Send(payload []byte) bool {
	msg := make([]byte, len(payload))
	copy(msg, payload)

	select {
	case c.send <- msg:
		return true
	default:
		return false
	}
}

func (c *Client) Shutdown() {
	c.shutdown.Do(func() {
		close(c.done)
		if err := c.conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseGoingAway, ""),
			time.Now().Add(time.Second),
		); err != nil {
			_ = c.conn.Close()
		}
	})
}

func (c *Client) Close() {
	c.roomClose.Do(func() {
		if c.room != nil {
			c.room.Unregister(c)
		}
	})
	c.Shutdown()
}

func (c *Client) readPump() {
	defer c.Close()

	_ = c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetPongHandler(func(string) error {
		return c.conn.SetReadDeadline(time.Now().Add(pongWait))
	})

	for {
		_, payload, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		if c.handler != nil {
			c.handler(c, payload)
		}
	}
}

func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	defer c.Shutdown()

	for {
		select {
		case payload, ok := <-c.send:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				_ = c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			writer, err := c.conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			_, _ = writer.Write(payload)
			for i := 0; i < len(c.send); i++ {
				chunk, ok := <-c.send
				if !ok {
					break
				}
				_, _ = writer.Write(chunk)
			}
			if err := writer.Close(); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, []byte("ping")); err != nil {
				return
			}
		case <-c.done:
			_ = c.conn.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		}
	}
}
