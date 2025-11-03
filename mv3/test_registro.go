package main

import (
	"context"
	"log"
	"time"

	"google.golang.org/grpc"

	pb "tarea2sd/proto/registro"
)

func main() {
	conn, err := grpc.Dial("localhost:50052", grpc.WithInsecure())
	if err != nil {
		log.Fatalf("Error conectando: %v", err)
	}
	defer conn.Close()

	c := pb.NewRegistroServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	res, err := c.RegistrarReserva(ctx, &pb.ReservaRequest{
		ReservationId: "01",
		Name:          "Benjamin Reyes",
		Phone:         "+56950855188",
		PartySize:     4,
		Preferences:   "fumadores",
		TableId:       "mesa-01",
		Status:        "Confirmada",
	})
	if err != nil {
		log.Fatalf("Error al registrar: %v", err)
	}

	log.Printf("Respuesta: success=%v, message=%s", res.Success, res.Message)
}
