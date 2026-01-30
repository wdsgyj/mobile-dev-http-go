package main

import (
	"fmt"
	"log"

	"okhttp-go"
)

func main() {
	client := okhttp.NewClient(okhttp.Options{})
	resp, err := client.Get("https://www.baidu.com")
	if err != nil {
		log.Fatalf("request failed: %v", err)
	}
	fmt.Printf("status: %s\n", resp.Status)
	fmt.Printf("bytes: %d\n", len(resp.Body))
}
