package main

import (
	"goqueue/internal/api"
	"goqueue/internal/queue"
	"goqueue/internal/worker"
	"log"
	"net/http"

	"github.com/rs/cors"
)

func main() {
	q := queue.NewMemoryQueue()
	apiHandler := api.NewHandler(q)
	worker.StartPool(q, 3)
	mux := http.NewServeMux()

	mux.HandleFunc("POST /addJob", apiHandler.AddJob)
	mux.HandleFunc("GET /job", apiHandler.GetJob)

	corsHandler := cors.New(cors.Options{
		AllowedOrigins: []string{"*"},
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{"Content-Type", "Authorization"},
	}).Handler(mux)

	server := &http.Server{
		Addr:    ":8000",
		Handler: corsHandler,
	}

	log.Println("Server started on 8000")
	if err := server.ListenAndServe(); err != nil {
		log.Fatalf("Server error: %v", err)
	}
}
