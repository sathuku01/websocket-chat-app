package internal
package internal

import (
	"json"	
	
	"github.com/gorilla/websocket"
)


//client is a single chatting user
type Client struct{
	//websocket for the user
	Socket *websocket.Conn
	//recieve is a channel to recieve messages form other clients
	Recieve chan []byte
	//Room is a central hub that will forward all the messages in the room to all the users
	Room *Room
	Name string
}

// Function to send message
func (c *Client ) read() {
	defer c.Socket.Close()
	for {
		_, message, err := c.Socket.ReadMessage()

		if err != nil {
			return 
		}
		outgoing := map[string]string {
			"name" : c.Name, 
			"messages" : string(message),
		}

		jsonMsg, err := json.Marshal(outgoing)

		if err != nil {
			Printf("Error marshalling to json")
			continue
		}
		c.Room.forward <- jsonMsg
	}
}

// Function to recieve message
func (c *Client) write() {
	defer c.Socket.Close()

	for message := range c.Recieve {
		err := Socket.WriteMessage(websocket.TextMessage, message)
		if err != nil {
			return
		}
	}
}