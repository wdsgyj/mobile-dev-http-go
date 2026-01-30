package main

import (
	"fmt"
	"io"
	"log"

	"okhttp-go"
)

func main() {
	client := okhttp.NewClient(okhttp.Options{})
	resp, err := client.Get("https://www.baidu.com")
	if err != nil {
		log.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Fatalf("read body: %v", err)
	}
	fmt.Printf("status: %s\n", resp.Status)
	fmt.Printf("bytes: %d\n%s\n", len(body), body)
}
