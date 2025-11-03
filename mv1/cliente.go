package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pbcli "tarea2sd/proto/cliente" // AJUSTAR al module path
	pbres "tarea2sd/proto/reserva" // AJUSTAR al module path

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// -------------------- Config --------------------

type Config struct {
	// Servidor de updates (Cliente recibe pushes de Monitoreo)
	ClientListen string
	// Dirección gRPC de Reserva (MV2)
	ReservaAddr string
	// Ruta del JSON con reservas
	ReservasPath string
}

// Defaults y env
func loadConfig() Config {
	cfg := Config{
		ClientListen: getEnv("CLIENT_LISTEN", ":50053"),
		ReservaAddr:  getEnv("RESERVA_ADDR", "10.10.31.32:50051"),
		ReservasPath: getEnv("RESERVAS_PATH", "mesas_reservas.json"),
	}
	return cfg
}

func getEnv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// -------------------- Servidor gRPC: ClientUpdates --------------------

type updatesServer struct {
	pbcli.UnimplementedClientUpdatesServer
}

func (s *updatesServer) NotifyUpdate(ctx context.Context, in *pbcli.Update) (*pbcli.Ack, error) {
	// Impresión con formato de la pauta (simplificado, extendible):
	switch in.Status {
	case "exitosa":
		mod := ""
		if in.WithModifications {
			mod = " (con modificaciones)"
		}
		fmt.Printf(">> Reserva %s para %d personas: EXITOSA%s\n", in.Name, in.PartySize, mod)
		if in.TableId != "" {
			fmt.Printf("   Mesa: %s (capacidad %d, zona %s)\n", in.TableId, in.TableCapacity, in.TableZone)
		}
		if in.RequestedZone != "" && in.TableZone != "" && in.RequestedZone != in.TableZone {
			fmt.Printf("   Nota: zona solicitada: %s, zona asignada: %s\n", in.RequestedZone, in.TableZone)
		}
	case "fallida":
		fmt.Printf(">> Reserva %s para %d personas: FALLIDA\n", in.Name, in.PartySize)
		if in.Reason != "" {
			fmt.Printf("   Motivo: %s\n", in.Reason)
		}
	default:
		fmt.Printf(">> Actualización desconocida: %+v\n", in)
	}
	return &pbcli.Ack{Received: true, Message: "OK"}, nil
}

func runUpdatesServer(listenAddr string, wg *sync.WaitGroup) {
	defer wg.Done()
	lis, err := net.Listen("tcp", listenAddr)
	if err != nil {
		log.Fatalf("[cliente] no se pudo escuchar en %s: %v", listenAddr, err)
	}
	s := grpc.NewServer()
	pbcli.RegisterClientUpdatesServer(s, &updatesServer{})
	log.Printf("[cliente] servidor de updates escuchando en %s", listenAddr)
	if err := s.Serve(lis); err != nil {
		log.Fatalf("[cliente] error en Serve: %v", err)
	}
}

// -------------------- Cliente gRPC hacia Reserva --------------------

type Reservation struct {
	Name        string `json:"name"`
	Phone       string `json:"phone"`
	PartySize   int32  `json:"party_size"`
	Preferences string `json:"preferences"`
}

func readReservations(path string) ([]*pbres.Reservation, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("abriendo %s: %w", path, err)
	}
	defer f.Close()

	var items []Reservation
	if err := json.NewDecoder(f).Decode(&items); err != nil {
		return nil, fmt.Errorf("parseando JSON: %w", err)
	}
	out := make([]*pbres.Reservation, 0, len(items))
	for _, it := range items {
		out = append(out, &pbres.Reservation{
			Name:        it.Name,
			Phone:       it.Phone,
			PartySize:   it.PartySize,
			Preferences: it.Preferences,
		})
	}
	return out, nil
}

func sendBatchToReserva(reservaAddr, jsonPath string) error {
	log.Printf("[cliente] leyendo reservas desde %s ...", jsonPath)
	items, err := readReservations(jsonPath)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		log.Printf("[cliente] no hay reservas en %s", jsonPath)
		return nil
	}

	conn, err := grpc.Dial(reservaAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial a Reserva (%s): %w", reservaAddr, err)
	}
	defer conn.Close()
	stub := pbres.NewReservaServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	log.Printf("[cliente] enviando %d reservas a %s ...", len(items), reservaAddr)
	ack, err := stub.ReserveBatch(ctx, &pbres.Reservations{Items: items})
	if err != nil {
		return fmt.Errorf("ReserveBatch: %w", err)
	}
	log.Printf("[cliente] ACK de Reserva: received=%v, message=%s", ack.GetReceived(), ack.GetMessage())
	return nil
}

// -------------------- main --------------------

func main() {
	cfg := loadConfig()

	var wg sync.WaitGroup
	wg.Add(1)
	go runUpdatesServer(cfg.ClientListen, &wg)

	// Enviar batch tras un pequeño delay (da tiempo a levantar el servidor de updates)
	time.Sleep(400 * time.Millisecond)
	go func() {
		if err := sendBatchToReserva(cfg.ReservaAddr, cfg.ReservasPath); err != nil {
			log.Printf("[cliente] error enviando batch a Reserva: %v", err)
		}
	}()

	// Graceful shutdown por CTRL+C
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("[cliente] apagando ...")
	// Server gRPC se cierra cuando muere el proceso.
	// guardar referencia al *grpc.Server y llamar .GracefulStop()
	wg.Wait()
}
