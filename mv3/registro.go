package main

import (
	"context"
	"fmt"
	"log"
	"net"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"google.golang.org/grpc"

	pb "tarea2sd/proto/registro"
)

type server struct {
	pb.UnimplementedRegistroServiceServer
	db *mongo.Database
}

func connectMongo() *mongo.Database {
	clientOptions := options.Client().ApplyURI("mongodb://10.10.31.32:27017/")
	client, err := mongo.Connect(context.TODO(), clientOptions)
	if err != nil {
		log.Fatalf("Error conectando MongoDB: %v", err)
	}
	return client.Database("restaurante")
}

func (s *server) RegistrarReserva(ctx context.Context, req *pb.ReservaRequest) (*pb.ReservaResponse, error) {
	reservas := s.db.Collection("reservas")
	mesas := s.db.Collection("mesas")

	reserva := bson.M{
		"reservation_id": req.ReservationId,
		"name":           req.Name,
		"phone":          req.Phone,
		"party_size":     req.PartySize,
		"preferences":    req.Preferences,
		"table_id":       req.TableId,
		"Status":         req.Status,
	}

	_, err := reservas.InsertOne(ctx, reserva)
	if err != nil {
		log.Printf("Error insertando reserva: %v", err)
		return &pb.ReservaResponse{Success: false, Message: "Error al registrar reserva"}, err
	}

	filter := bson.M{"table_id": req.TableId}
	update := bson.M{"$set": bson.M{"Status": "Reservada"}}
	_, err = mesas.UpdateOne(ctx, filter, update)
	if err != nil {
		log.Printf("Error actualizando mesa: %v", err)
	}

	log.Printf("Reserva registrada: %s (%s)", req.Name, req.TableId)
	return &pb.ReservaResponse{Success: true, Message: "Reserva registrada correctamente"}, nil
}

func main() {
	fmt.Println("Iniciando servicio de registro...")

	db := connectMongo()
	lis, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("Error escuchando puerto: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRegistroServiceServer(grpcServer, &server{db: db})

	log.Println("Servicio de Registro corriendo en puerto 50052")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Error al iniciar servidor gRPC: %v", err)
	}
}
