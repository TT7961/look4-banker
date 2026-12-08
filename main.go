package main

import (
	"crypto/rand"
	"encoding/json"
	"log"
	"math/big"
	"net/http"
	"os"
	"sync"

	"github.com/gorilla/websocket"
)

type Client struct {
	conn *websocket.Conn
	id string
	name string
	hasVoted bool
	send chan []byte
}
type Envelope struct {
	Type string `json:"type"`
	Data any `json:"data,omitempty"`
	Message string `json:"message,omitempty"`
}
type RoomState struct {
	RoomID string `json:"room_id"`
	Phase string `json:"phase"`
	Players []PlayerState `json:"players"`
}
type PlayerState struct {
	ID string `json:"id"`
	Name string `json:"name"`
	HasVoted bool `json:"has_voted"`
}
type Incoming struct {
	Type string `json:"type"`
	Want bool `json:"want"`
}
var (
	mu sync.Mutex
	clients = map[*Client]bool{}
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
)
func marshal(v any) []byte { b, _ := json.Marshal(v); return b }
func roomStateLocked() RoomState {
	s := RoomState{RoomID:"P001", Phase:"等待玩家加入"}
	if len(clients)>0 { s.Phase="抢庄准备中" }
	for c := range clients { s.Players=append(s.Players,PlayerState{ID:c.id,Name:c.name,HasVoted:c.hasVoted}) }
	return s
}
func broadcastLocked(v any) {
	b:=marshal(v)
	for c:=range clients {
		select { case c.send<-b: default: delete(clients,c); close(c.send) }
	}
}
func send(c *Client,v any) { select { case c.send<-marshal(v): default: } }
func shuffledDeck() []map[string]any {
	suits:=[]string{"S","H","D","C"}
	deck:=make([]map[string]any,0,52)
	for _,s:=range suits { for r:=1;r<=13;r++ { deck=append(deck,map[string]any{"suit":s,"rank":r}) } }
	for i:=len(deck)-1;i>0;i-- {
		n,err:=rand.Int(rand.Reader,big.NewInt(int64(i+1)))
		if err==nil { j:=int(n.Int64()); deck[i],deck[j]=deck[j],deck[i] }
	}
	return deck
}
func handler(w http.ResponseWriter,r *http.Request) {
	if r.URL.Path!="/ws" { w.Header().Set("Content-Type","text/plain; charset=utf-8"); w.Write([]byte("look4-banker websocket server is running")); return }
	conn,err:=upgrader.Upgrade(w,r,nil); if err!=nil{return}
	c:=&Client{conn:conn,id:r.URL.Query().Get("player_id"),name:r.URL.Query().Get("name"),send:make(chan []byte,32)}
	if c.id=="" { c.id="guest" }; if c.name=="" { c.name="玩家" }
	mu.Lock()
	if len(clients)>=10 { mu.Unlock(); conn.WriteMessage(websocket.TextMessage,marshal(Envelope{Type:"error",Message:"房间已满（最多10人）"})); conn.Close(); return }
	clients[c]=true
	broadcastLocked(Envelope{Type:"room_state",Data:roomStateLocked()})
	mu.Unlock()

	go func(){ defer conn.Close(); for b:=range c.send { if conn.WriteMessage(websocket.TextMessage,b)!=nil{return} } }()
	for {
		var m Incoming
		if err:=conn.ReadJSON(&m); err!=nil { break }
		switch m.Type {
		case "join":
			mu.Lock(); send(c,Envelope{Type:"room_state",Data:roomStateLocked()}); mu.Unlock()
			send(c,Envelope{Type:"event",Message:"已加入房间 P001"})
		case "start":
			mu.Lock()
			deck:=shuffledDeck()\n\t\t\tidx:=0\n\t\t\tfor player:=range clients {\n\t\t\t\tif idx+4>len(deck) { break }\n\t\t\t\tsend(player,Envelope{Type:"private_hand",Data:map[string]any{"cards":deck[idx:idx+4]}})\n\t\t\t\tidx+=4\n\t\t\t}
			broadcastLocked(Envelope{Type:"event",Message:"已发放四张测试牌；当前仅测试发牌与抢庄意向"})
			mu.Unlock()
		case "banker_vote":
			mu.Lock()
			c.hasVoted=true
			choice:="不抢庄"; if m.Want { choice="抢庄" }
			broadcastLocked(Envelope{Type:"room_state",Data:roomStateLocked()})
			broadcastLocked(Envelope{Type:"event",Message:c.name+" 已选择："+choice})
			mu.Unlock()
		}
	}
	mu.Lock(); delete(clients,c); broadcastLocked(Envelope{Type:"room_state",Data:roomStateLocked()}); mu.Unlock()
}
func main() {
	port:=os.Getenv("PORT"); if port=="" {port="8080"}
	http.HandleFunc("/",handler)
	log.Printf("listening on 0.0.0.0:%s",port)
	log.Fatal(http.ListenAndServe(":"+port,nil))
}
