// Command dbproxy starts the database access middleware: it wires metadata,
// pools, routing, read/write splitting and the distributed transaction
// coordinator, then serves the admin API and management console.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18080", "HTTP listen address")
	flag.Parse()

	server := buildServer()
	if err := server.RecoverTransactions(); err != nil {
		log.Printf("transaction recovery: %v", err)
	}
	go server.monitorReplicaLag(200 * time.Millisecond)

	httpServer := &http.Server{
		Addr:              *addr,
		Handler:           server.routes(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Printf("dbproxy listening on %s", *addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(ctx)
	log.Printf("dbproxy stopped")
}
