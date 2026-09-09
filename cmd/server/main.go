package main

import (
	"context"
	"database/sql"
	"goqueue/internal/api"
	"goqueue/internal/queue"
	"goqueue/internal/worker"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/rs/cors"
)

func main() {

	//create a context
	db, err := sql.Open("pgx", "postgres://sainath@localhost/goqueue?sslmode=disable")
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Ping(); err != nil {
		log.Fatal(err) // real connection check
	}
	log.Println("db ok")
	ctx, cancel := context.WithCancel(context.Background())
	q := queue.NewPostgresQueue(db)
	apiHandler := api.NewHandler(q)
	worker.StartPool(q, 3, ctx)
	worker.StartRequeue(q, 5*time.Second, ctx)
	mux := http.NewServeMux()

	mux.HandleFunc("POST /addJob", apiHandler.AddJob)
	mux.HandleFunc("GET /job", apiHandler.GetJob)
	mux.HandleFunc("GET /failedJobs", apiHandler.ListFailed)
	mux.HandleFunc("POST /retryJob/{id}", apiHandler.RetryFailed)
	mux.HandleFunc("GET /stats", apiHandler.GetStats)

	corsHandler := cors.New(cors.Options{
		AllowedOrigins: []string{"*"},
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE", "OPTIONS"},
		AllowedHeaders: []string{"Content-Type", "Authorization"},
	}).Handler(mux)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}
	server := &http.Server{
		Addr:    ":" + port,
		Handler: corsHandler,
	}
	go func() {
		log.Println("Server started on", port)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server error: %v", err)
		}
	}()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)

	<-stop
	cancel()
	server.Shutdown(context.Background())
}
