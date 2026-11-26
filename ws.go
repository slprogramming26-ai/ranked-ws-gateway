package main

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/redis/go-redis/v9"
)

// Gateway hält alles, was die Handler brauchen.
type Gateway struct {
	cfg *Config
	rdb *redis.Client
	hc  *http.Client
	reg *registry
	ips *ipLimiter
}

func (g *Gateway) handleWS(w http.ResponseWriter, r *http.Request) {
	// Vor dem Upgrade: ein abgelehnter Versuch soll billig bleiben.
	if !g.ips.allow(clientIP(r)) {
		slog.Warn("verbindung abgelehnt: ratelimit")
		http.Error(w, "too many requests", http.StatusTooManyRequests)
		return
	}

	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		slog.Warn("accept fehlgeschlagen", "err", err)
		return
	}
	defer conn.CloseNow()

	userID, err := userIDFromToken(r.URL.Query().Get("token"), g.cfg.SecretKey)
	if err != nil {
		slog.Warn("token abgelehnt", "err", err)
		conn.Close(websocket.StatusPolicyViolation, "invalid token")
		return
	}

	// Riegel: Ein Gesperrter kommt mit seinem noch gültigen Token nicht wieder
	// rein. Fail-open: Ist Redis gestört, lassen wir ihn durch, denn ein
	// Redis-Ausfall soll nicht alle Nutzer aussperren. Die REST-API bleibt
	// für ihn trotzdem zu (oauth2.py prüft gegen die DB).
	banned, err := g.isBanned(r.Context(), userID)
	if err != nil {
		slog.Error("bann-prüfung fehlgeschlagen, lasse durch", "user", userID, "err", err)
	} else if banned {
		slog.Info("verbindung abgelehnt: gesperrt", "user", userID)
		conn.Close(statusAccountSuspended, "account suspended")
		return
	}

	// Ein Context, der genau so lange lebt wie diese Verbindung.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Erst eintragen, DANN anmelden. So gilt immer: wer in der Registry
	// steht, ist auch online gemeldet – nie umgekehrt. Darauf baut die
	// Nachprüfung unten auf.
	g.reg.add(userID, conn)
	defer func() {
		// Erst keepPresence stoppen – sonst könnte ein letzter Tick
		// den Eintrag direkt nach dem DEL wieder anlegen.
		cancel()

		// Offline nur, wenn das seine LETZTE Verbindung war –
		// sonst würde das Weglegen des Tablets das Handy mit abmelden.
		if g.reg.remove(userID, conn) {
			g.clearPresence(userID)

			// Das DEL ist jetzt bestätigt. Hat der Nutzer trotzdem wieder
			// einen Socket, hat er sich während des Abmeldens neu verbunden
			// und wir haben ihm womöglich gerade sein SET weggelöscht.
			if len(g.reg.socketsOf(userID)) > 0 {
				g.restorePresence(userID)
			}
		}
	}()

	if err := g.markOnline(ctx, userID); err != nil {
		slog.Error("presence: anmelden fehlgeschlagen", "user", userID, "err", err)
	}

	go g.heartbeat(ctx, userID, conn)

	slog.Info("verbunden", "user", userID)

	// Selbstschutz vor dem Parsen: mehr kann eine gültige Nachricht nicht sein.
	conn.SetReadLimit(64 * 1024)

	// Ein eigener Eimer je Verbindung. Er lebt und stirbt mit ihr –
	// kein geteilter Zustand, nichts aufzuräumen.
	lim := newMessageLimiter()

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			// Normaler Abgang, deshalb "grund" statt "err".
			slog.Info("getrennt", "user", userID, "grund", err)
			return
		}

		// Erst auspacken, aber noch NICHT antworten: so kennen wir die
		// client_msg_id schon, falls gleich das Ratelimit zuschlägt.
		// Auspacken kostet kein Netzwerk, darf also vor dem Limiter stehen.
		msg, parseErr := parseClientMessage(data)

		// Sendungsnummer, soweit bekannt. Bei kaputter Nachricht ist msg nil,
		// dann bleibt sie "" und fehlt dank omitempty in der Antwort.
		clientMsgID := ""
		if msg != nil {
			clientMsgID = msg.ClientMsgID
		}

		// Der Limiter gilt für ALLE Nachrichten, auch kaputte –
		// sonst könnte jemand ungebremst Müll schicken.
		waitCtx, waitCancel := context.WithTimeout(ctx, maxWait)
		err = lim.Wait(waitCtx)
		waitCancel()
		if err != nil {
			if ctx.Err() != nil {
				return // Verbindung weg, nicht das Limit
			}
			slog.Warn("ratelimit", "user", userID)
			if werr := wsjson.Write(ctx, conn, newErrorMessage("rate limit exceeded", clientMsgID, true)); werr != nil {
				return
			}
			continue
		}

		// Kaputte Nachricht: nochmal schicken hilft nicht, sie bleibt kaputt.
		if parseErr != nil {
			slog.Warn("formfehler", "user", userID, "err", parseErr)
			if werr := wsjson.Write(ctx, conn, newErrorMessage(parseErr.Error(), "", false)); werr != nil {
				slog.Warn("antwort fehlgeschlagen", "user", userID, "err", werr)
				return
			}
			continue
		}

		raw, err := g.postToBackend(ctx, userID, msg)
		if err != nil {
			// Störung, kein Protokoll-Inhalt (§ 5.1). Details bleiben im Log,
			// der Client bekommt trotzdem eine Antwort (§ 4.4: nie keine).
			// Vorübergehend -> retryable: gleiche Nachricht später nochmal.
			slog.Error("strecke b fehlgeschlagen", "user", userID, "kind", msg.Kind, "err", err)
			if werr := wsjson.Write(ctx, conn, newErrorMessage("backend unavailable", msg.ClientMsgID, true)); werr != nil {
				slog.Warn("antwort fehlgeschlagen", "user", userID, "err", werr)
				return
			}
			continue
		}

		// 200 -> Body WÖRTLICH in den Socket. Kein Parsen, kein Umbauen (§ 5.1, § 6).
		if werr := conn.Write(ctx, websocket.MessageText, raw); werr != nil {
			slog.Warn("antwort fehlgeschlagen", "user", userID, "err", werr)
			return
		}
	}

}
