package main

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
)

func main() {
	conn, err := net.Dial("tcp", "localhost:9092")
	if err != nil {
		fmt.Println("Error Connectiong", err)
		return
	}
	defer conn.Close()
	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("Enter message (topic:message), or 'exit': ")
		line, _ := reader.ReadString('\n')
		line = strings.TrimSpace(line)

		if line == "exit" {
			break
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			fmt.Println("Invalid input. Use format: topic:message")
			continue
		}

		msg := "PUBLISH" + parts[0] + ":" + parts[1]
		_, _ = conn.Write([]byte(msg + "\n"))
		reply, _ := bufio.NewReader(conn).ReadString('\n')
		fmt.Print("Broker response: ", reply)

	}
}
