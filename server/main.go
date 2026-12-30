package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	const address = "127.0.0.1:12345"

	chat := NewChatService()
	rpcServer := rpc.NewServer()
	if err := rpcServer.RegisterName("Chat", chat); err != nil {
		log.Fatal(err)
	}

	listener, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatal(err)
	}

	fmt.Printf("Chat RPC server listening on %s\n", address)
	fmt.Println("Press Ctrl+C to stop the server.")

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	go func() {
		<-stop
		fmt.Println("\nShutting down server...")
		_ = listener.Close()
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			break
		}
		go rpcServer.ServeConn(conn)
	}

	chat.CloseAll()
	signal.Stop(stop)
	fmt.Println("Server stopped.")
}
