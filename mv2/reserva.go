// MV2: Servicio de Reservas (Go) — Alineado con cliente.go, monitoreo.py y registro.go
// - gRPC Reserva: ReserveBatch(Reservations) -> Ack
// - Lógica de asignación (mesa más pequeña válida; exclusiones duras; "con modificaciones" si no hay exacta)
// - Publica a RabbitMQ con schema que espera monitoreo.py
// - gRPC a Registro: RegistrarReserva(ReservaRequest) SOLO en éxitos
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"google.golang.org/grpc"

	// Ajusta a tu módulo real
	regpb "tarea2sd/proto/registro"     // RegistroService: RegistrarReserva, ReservaRequest
	reservaspb "tarea2sd/proto/reserva" // ReservaService: Reservations, Reservation, Ack
)

const (
	statusDisponible = "Disponible"
	statusConfirmada = "Confirmada"
)

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

var (
	listenAddr    = env("PORT", ":50051")
	mongoURI      = env("MONGO_URI", "mongodb://127.0.0.1:27017/reservasdb")
	mongoDBName   = env("MONGO_DB", "reservasdb")
	mongoColMesas = env("MONGO_COL_MESAS", "mesas")

	// RabbitMQ corre en MV2
	amqpURL   = env("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/")
	amqpQueue = env("AMQP_QUEUE", "reservas_status") // <-- importante

	// MV3
	regAddr = env("REGISTRO_ADDR", "10.10.31.33:50052")

	resPrefix = env("RESERVA_PREFIX", "R")
)

// ------------------ Modelos ------------------

type Mesa struct {
	TableID  string   `bson:"table_id"`
	Capacity int32    `bson:"capacity"`
	Status   string   `bson:"Status"`
	Tipo     []string `bson:"tipo"` // "interior" | "aire libre" | "fumadores" | "no fumadores"
}

type prefCat int

const (
	catUnknown prefCat = iota
	catFumadores
	catNoFumadores
	catInterior
	catAireLibre
)

func classifyPref(p string) prefCat {
	switch strings.ToLower(strings.TrimSpace(p)) {
	case "fumadores":
		return catFumadores
	case "no fumadores", "no-fumadores", "nofumadores":
		return catNoFumadores
	case "interior":
		return catInterior
	case "aire libre", "aire-libre", "exterior":
		return catAireLibre
	default:
		return catUnknown
	}
}

func areExclusive(a, b prefCat) bool {
	return (a == catFumadores && b == catNoFumadores) || (a == catNoFumadores && b == catFumadores) ||
		(a == catInterior && b == catAireLibre) || (a == catAireLibre && b == catInterior)
}

func exactMatch(m Mesa, p prefCat) bool {
	if len(m.Tipo) == 0 || p == catUnknown {
		return false
	}
	return classifyPref(m.Tipo[0]) == p
}

func compatibleWithModifications(m Mesa, p prefCat) bool {
	if len(m.Tipo) == 0 || p == catUnknown {
		return true
	}
	return !areExclusive(classifyPref(m.Tipo[0]), p)
}

// ------------------ Servidor ------------------

type reservaServer struct {
	reservaspb.UnimplementedReservaServiceServer

	mongoCli  *mongo.Client
	colMesas  *mongo.Collection
	amqpConn  *amqp.Connection
	amqpCh    *amqp.Channel
	pubMu     sync.Mutex // Channel de AMQP no es thread-safe
	regConn   *grpc.ClientConn
	regClient regpb.RegistroServiceClient
}

func newReservaServer() (*reservaServer, error) {
	// Mongo
	mcli, err := mongo.Connect(context.Background(), options.Client().ApplyURI(mongoURI))
	if err != nil {
		return nil, fmt.Errorf("mongo connect: %w", err)
	}
	if err = mcli.Ping(context.Background(), nil); err != nil {
		return nil, fmt.Errorf("mongo ping: %w", err)
	}
	col := mcli.Database(mongoDBName).Collection(mongoColMesas)

	// RabbitMQ
	conn, err := amqp.Dial(amqpURL)
	if err != nil {
		return nil, fmt.Errorf("amqp dial: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("amqp channel: %w", err)
	}
	if _, err = ch.QueueDeclare(amqpQueue, true, false, false, false, nil); err != nil {
		return nil, fmt.Errorf("amqp queue declare: %w", err)
	}

	// gRPC Registro (no bloqueante)
	rconn, err := grpc.Dial(regAddr, grpc.WithInsecure())
	if err != nil {
		return nil, fmt.Errorf("registro dial: %w", err)
	}
	rcli := regpb.NewRegistroServiceClient(rconn)

	return &reservaServer{
		mongoCli:  mcli,
		colMesas:  col,
		amqpConn:  conn,
		amqpCh:    ch,
		regConn:   rconn,
		regClient: rcli,
	}, nil
}

func (s *reservaServer) Close() {
	if s.amqpCh != nil {
		_ = s.amqpCh.Close()
	}
	if s.amqpConn != nil {
		_ = s.amqpConn.Close()
	}
	if s.regConn != nil {
		_ = s.regConn.Close()
	}
	if s.mongoCli != nil {
		_ = s.mongoCli.Disconnect(context.Background())
	}
}

type candidate struct {
	Mesa
	modified bool
}

func getAvailableMesas(mesas []Mesa, party int32, excludeUsed map[string]bool) []Mesa {
	var avail []Mesa
	for _, m := range mesas {
		if m.Status == statusDisponible && m.Capacity >= party && !excludeUsed[m.TableID] {
			avail = append(avail, m)
		}
	}
	return avail
}

func findBestMesa(mesas []Mesa, party int32, pref prefCat, excludeUsed map[string]bool) (candidate, bool) {
	avail := getAvailableMesas(mesas, party, excludeUsed)
	if len(avail) == 0 {
		return candidate{}, false
	}
	var exact, compat []Mesa
	for _, m := range avail {
		if exactMatch(m, pref) {
			exact = append(exact, m)
		} else if compatibleWithModifications(m, pref) {
			compat = append(compat, m)
		}
	}
	sort.Slice(exact, func(i, j int) bool { return exact[i].Capacity < exact[j].Capacity })
	if len(exact) > 0 {
		return candidate{Mesa: exact[0], modified: false}, true
	}
	sort.Slice(compat, func(i, j int) bool { return compat[i].Capacity < compat[j].Capacity })
	if len(compat) > 0 {
		return candidate{Mesa: compat[0], modified: true}, true
	}
	return candidate{}, false
}

// Publica con el schema que espera monitoreo.py
func (s *reservaServer) publishUpdate(update map[string]interface{}) {
	body, _ := json.Marshal(update)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.pubMu.Lock()
	err := s.amqpCh.PublishWithContext(ctx, "", amqpQueue, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	s.pubMu.Unlock()
	if err != nil {
		log.Printf("[WARN] publish monitor failed: %v", err)
	}
}

// ------------------ gRPC: ReserveBatch ------------------

func (s *reservaServer) ReserveBatch(ctx context.Context, req *reservaspb.Reservations) (*reservaspb.Ack, error) {
	if req == nil || len(req.Items) == 0 {
		return &reservaspb.Ack{Received: true, Message: "Sin items"}, nil
	}

	// Snapshot de mesas
	cur, err := s.colMesas.Find(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("mongo find mesas: %w", err)
	}
	var allMesas []Mesa
	if err := cur.All(ctx, &allMesas); err != nil {
		return nil, fmt.Errorf("mongo decode mesas: %w", err)
	}

	used := map[string]bool{}
	var mu sync.Mutex
	var okCount, failCount int

	for i, sol := range req.Items {
		pcat := classifyPref(sol.Preferences)
		if sol.PartySize <= 0 || pcat == catUnknown {
			failCount++
			s.publishUpdate(map[string]interface{}{
				"name":               sol.Name,
				"party_size":         sol.PartySize,
				"requested_zone":     sol.Preferences,
				"status":             "fallida",
				"reason":             "party_size inválido o preferencia desconocida",
				"with_modifications": false,
			})
			continue
		}

		mu.Lock()
		cand, ok := findBestMesa(allMesas, sol.PartySize, pcat, used)
		if ok {
			used[cand.TableID] = true
		}
		mu.Unlock()

		if !ok {
			failCount++
			reason := reasonNoMesa(allMesas, sol.PartySize, pcat)
			s.publishUpdate(map[string]interface{}{
				"name":               sol.Name,
				"party_size":         sol.PartySize,
				"requested_zone":     sol.Preferences,
				"status":             "fallida",
				"reason":             reason,
				"with_modifications": false,
			})
			continue
		}

		// ÉXITO: registrar en MV3
		resID := fmt.Sprintf("%s-%d-%d", resPrefix, time.Now().Unix(), i)
		ctxReg, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := s.regClient.RegistrarReserva(ctxReg, &regpb.ReservaRequest{
			ReservationId: resID,
			Name:          sol.Name,
			Phone:         sol.Phone,
			PartySize:     sol.PartySize,
			Preferences:   sol.Preferences,
			TableId:       cand.TableID,
			Status:        statusConfirmada,
		})
		cancel()
		if err != nil {
			failCount++
			s.publishUpdate(map[string]interface{}{
				"name":               sol.Name,
				"party_size":         sol.PartySize,
				"requested_zone":     sol.Preferences,
				"status":             "fallida",
				"reason":             fmt.Sprintf("Error al persistir en registro: %v", err),
				"with_modifications": false,
			})
			continue
		}

		// Publish éxito con todos los campos que consume monitoreo.py
		okCount++
		zone := ""
		if len(cand.Tipo) > 0 {
			zone = cand.Tipo[0]
		}
		s.publishUpdate(map[string]interface{}{
			"name":               sol.Name,
			"party_size":         sol.PartySize,
			"requested_zone":     sol.Preferences,
			"status":             "exitosa",
			"table_id":           cand.TableID,
			"table_capacity":     cand.Capacity,
			"table_zone":         zone,
			"with_modifications": cand.modified,
		})
	}

	msg := fmt.Sprintf("Procesadas %d reservas (%d exitosas, %d fallidas)", len(req.Items), okCount, failCount)
	return &reservaspb.Ack{Received: true, Message: msg}, nil
}

// Motivo de falla informativo (con guardas)
func reasonNoMesa(allMesas []Mesa, party int32, pref prefCat) string {
	hasCap := false
	for _, m := range allMesas {
		if m.Status == statusDisponible && m.Capacity >= party {
			hasCap = true
			break
		}
	}
	if !hasCap {
		return "No hay mesas con esa capacidad disponibles"
	}
	for _, m := range allMesas {
		if m.Status != statusDisponible || m.Capacity < party {
			continue
		}
		if len(m.Tipo) > 0 && areExclusive(classifyPref(m.Tipo[0]), pref) {
			return "No hay mesas disponibles en la zona solicitada"
		}
	}
	return "No hay mesas disponibles en este momento"
}

func main() {
	srv, err := newReservaServer()
	if err != nil {
		log.Fatalf("init reserva server: %v", err)
	}
	defer srv.Close()

	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("listen %s: %v", listenAddr, err)
	}
	grpcSrv := grpc.NewServer()
	reservaspb.RegisterReservaServiceServer(grpcSrv, srv)

	log.Printf("[Reservas] gRPC escuchando en %s", listenAddr)
	log.Printf("[Reservas] MongoDB: %s DB=%s Col=%s", mongoURI, mongoDBName, mongoColMesas)
	log.Printf("[Reservas] RabbitMQ: %s Queue=%s", amqpURL, amqpQueue)
	log.Printf("[Reservas] Registro gRPC en: %s", regAddr)

	if err := grpcSrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		log.Fatalf("serve: %v", err)
	}
}
