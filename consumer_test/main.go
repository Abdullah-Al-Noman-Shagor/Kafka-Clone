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
		fmt.Println("Error connecting to broker:", err)
		return
	}
	defer conn.Close()

	reader := bufio.NewReader(os.Stdin)
	for {
		fmt.Print("Enter topic to subscribe or 'exit': ")
		topic, _ := reader.ReadString('\n')
		topic = strings.TrimSpace(topic)

		if topic == "exit" {
			break
		}

		if topic == "" {
			fmt.Println("Topic name cannot be empty")
			continue
		}

		// Send subscribe command
		msg := fmt.Sprintf("SUBSCRIBE:%s", topic)
		_, _ = conn.Write([]byte(msg + "\n"))

		// Read broker messages
		respReader := bufio.NewReader(conn)
		for {
			line, err := respReader.ReadString('\n')
			if err != nil {
				break
			}
			line = strings.TrimSpace(line)
			if line == "" {
				break
			}
			fmt.Printf("Message from topic '%s': %s\n", topic, line)
		}
	}
}
