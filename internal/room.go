package internal

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"

	"github.com/gorilla/websocket"

)

type Room struct {
	//map storing clients in the room
	clients map[*Client]bool

	//channel for clients joining the room
	join chan *Client

	leave chan *Client
	//channel that forwards incomming messages to other clients
	forward chan[]byte

}

// Initialize an instance of Room 
func newRoom() *Room {
	return &Room{
		forward: make(chan []byte),
		join:    make(chan *Client),
		leave:   make(chan *Client),
		clients: make(map[*Client]bool),
	}
}
// Dispatches concurrent messages
func (r *Room) run() {
	for {
		select {
		case client := <-r.join:
			r.clients[client] = true
		case client := <-r.leave:
			delete(r.clients, client)
			close(client.Recieve)
		case msg := <-r.forward:
			for client := range r.clients {
				client.Recieve <- msg
			}
		}
	}
}

const (
	socketBufferSize  = 1024
	messageBufferSize = 256
)

var upgrader = &websocket.Upgrader{ReadBufferSize: socketBufferSize, WriteBufferSize: socketBufferSize}

var rooms = make(map[string]*Room)
var mu sync.Mutex

func GetRoom(name string ) *Room {
	mu.Lock()
	defer mu.Unlock()
	if r, ok := rooms[name]; ok {
		return r
	}

	r := newRoom()
	rooms[name] = r
	go r.run()
	return r
}

func (r *Room) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	roomName := req.URL.Query().Get("room")
	if roomName == "" {
		http.Error(w, "Room name required", http.StatusBadRequest)
		return
	}

	realRoom := GetRoom(roomName)
	socket, err := upgrader.Upgrade(w, req, nil)
	if err != nil {
		log.Println("Upgrade Error: ", err)
		return
	}

	client := &Client {
		Socket : socket, 
		Recieve : make(chan []byte, messageBufferSize),
		Room: realRoom, 
		Name : fmt.Sprintf("user_%d", rand.Intn(1000)),
	}

	realRoom.join <- client
	defer func(){ realRoom.leave <- client } ()
	go client.write()
	client.read()
}