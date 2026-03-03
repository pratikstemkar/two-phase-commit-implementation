package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"
)

type TxState string

const (
	Commit TxState = "COMMIT"
	Abort  TxState = "ABORT"
)

type LogEntry struct {
	TxID  string  `json:"tx_id"`
	State TxState `json:"state"`
}

type Coordinator struct {
	participants []string
	logFile      string
	decisions    map[string]TxState
	crashMode    string
	client       *http.Client
}

func NewCoordinator(participants []string, crashMode string) *Coordinator {
	c := &Coordinator{
		participants: participants,
		logFile:      "coordinator_wal.log",
		decisions:    make(map[string]TxState),
		crashMode:    crashMode,
		client: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
	c.recoverFromLog()
	return c
}

func (c *Coordinator) appendLog(entry LogEntry) {
	file, _ := os.OpenFile(c.logFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	defer file.Close()

	data, _ := json.Marshal(entry)
	file.Write(data)
	file.Write([]byte("\n"))
	file.Sync()
}

func (c *Coordinator) recoverFromLog() {
	file, err := os.Open(c.logFile)
	if err != nil {
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var entry LogEntry
		json.Unmarshal(scanner.Bytes(), &entry)
		c.decisions[entry.TxID] = entry.State
	}
	fmt.Println("[Coordinator] Recovery complete")
}

func (c *Coordinator) handleDecision(w http.ResponseWriter, r *http.Request) {
	txID := r.URL.Query().Get("tx_id")
	decision := c.decisions[txID]

	resp := map[string]string{
		"decision": string(decision),
	}
	json.NewEncoder(w).Encode(resp)
}

type TxRequest struct {
	TxID string `json:"tx_id"`
}

func (c *Coordinator) Execute(txID string) {
	reqBody, _ := json.Marshal(TxRequest{TxID: txID})

	allYes := true

	// Phase 1
	for _, p := range c.participants {
		resp, err := c.client.Post(p+"/prepare", "application/json", bytes.NewBuffer(reqBody))
		if err != nil || resp.StatusCode != http.StatusOK {
			allYes = false
			break
		}
	}

	if c.crashMode == "crash-after-prepare" {
		fmt.Printf("Coordinator crashing after Prepare")
		os.Exit(1)
	}

	var decision TxState
	if allYes {
		decision = Commit
	} else {
		decision = Abort
	}

	c.appendLog(LogEntry{TxID: txID, State: decision})
	c.decisions[txID] = decision

	// Phase 2
	for _, p := range c.participants {
		if decision == Commit {
			c.client.Post(p+"/commit", "application/json", bytes.NewBuffer(reqBody))
		} else {
			c.client.Post(p+"/abort", "application/json", bytes.NewBuffer(reqBody))
		}
	}

	fmt.Println("Transaction Finished:", decision)
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("Usage: go run main.go <crash-mode>")
	}

	crashMode := os.Args[1]

	participants := []string{
		"http://localhost:8001",
		"http://localhost:8002",
	}

	c := NewCoordinator(participants, crashMode)

	http.HandleFunc("/decision", c.handleDecision)

	go http.ListenAndServe(":9000", nil)

	time.Sleep(1 * time.Second)

	c.Execute("tx-1")

	select {}
}
