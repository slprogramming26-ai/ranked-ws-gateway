package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/coder/websocket"
)

// Muss zu app/ws/publisher.py passen (KICK_CHANNEL).
const kickChannel = "ws:kick"

// Eigener Close-Code für "Konto gesperrt". 4000–4999 sind für Anwendungen
// frei. Flutter zeigt bei 4003 den Sperr-Screen, statt neu zu verbinden.
const statusAccountSuspended = websocket.StatusCode(4003)

// kickEnvelope ist der Rauswurf-Befehl aus Redis. Anders als bei ws:push
// öffnet Go diesen Umschlag selbst: es ist ein Befehl an Go, keine Payload.
type kickEnvelope struct {
	ProtocolVersion int `json:"protocol_version"`
	UserID          int `json:"user_id"`
}

// kick schließt alle Sockets eines gesperrten Nutzers auf DIESER Instanz.
// Die anderen Instanzen bekommen denselben Befehl und tun dasselbe.
func (g *Gateway) kick(envelope []byte) {
	var env kickEnvelope
	if err := json.Unmarshal(envelope, &env); err != nil {
		slog.Error("kick verworfen: ungültiger umschlag", "err", err)
		return
	}

	if env.ProtocolVersion != protocolVersion {
		slog.Error("kick verworfen: falsche protocol_version",
			"bekommen", env.ProtocolVersion, "erwartet", protocolVersion)
		return
	}

	conns := g.reg.socketsOf(env.UserID)
	if len(conns) == 0 {
		return // hängt an einer anderen Instanz oder ist gar nicht online
	}

	// Parallel und ohne Warten: Close wartet bis zu 5 s auf die Antwort des
	// Clients. Hier, in der Abo-Goroutine, würde das alle Pushes anhalten.
	for _, conn := range conns {
		go func() {
			_ = conn.Close(statusAccountSuspended, "account suspended")
		}()
	}

	slog.Info("gesperrt rausgeworfen", "user", env.UserID, "verbindungen", len(conns))
}

// Muss zu app/ws/publisher.py passen (_banned_key).
func bannedKey(userID int) string {
	return fmt.Sprintf("ws:banned:%d", userID)
}

// So lange wartet der Handshake höchstens auf Redis. Das ist bewusst kurz,
// weil der Nutzer so lange vor einem halb offenen Socket sitzt.
const bannedCheckTimeout = 2 * time.Second

// isBanned fragt den Riegel ab, den Python beim Bann setzt (SETEX) und
// beim Entsperren wieder löscht (DEL). Was bei einem Redis-Fehler passiert,
// entscheidet der Aufrufer, nicht diese Funktion.
func (g *Gateway) isBanned(ctx context.Context, userID int) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, bannedCheckTimeout)
	defer cancel()

	n, err := g.rdb.Exists(ctx, bannedKey(userID)).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}
