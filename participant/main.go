package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"sync"
)

type TxState string

const (
	Prepared  TxState = "PREPARED"
	Committed TxState = "COMMITTED"
	Aborted   TxState = "ABORTED"
)

type LogEntry struct {
	TxID  string  `json:"tx_id"`
	State TxState `json:"state"`
}

type Participant struct {
	mu             sync.Mutex
	id             string
	port           string
	coordinatorUrl string
	logFile        string
	state          map[string]TxState
	crashMode      string
}

func NewParticipant(id, port, coordinatorUrl, crashMode string) *Participant {
	p := &Participant{
		id:             id,
		port:           port,
		coordinatorUrl: coordinatorUrl,
		logFile:        fmt.Sprintf("%s_wal.log", id),
		state:          make(map[string]TxState),
		crashMode:      crashMode,
	}

	p.recoverFromLog()
	go p.autoResolvePrepared()

	return p
}

func (p *Participant) appendLog(entry LogEntry) {
	file, _ := os.OpenFile(p.logFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	defer file.Close()

	data, _ := json.Marshal(entry)
	file.Write(data)
	file.Write([]byte("\n"))
	file.Sync()
}

func (p *Participant) recoverFromLog() {
	file, err := os.Open(p.logFile)
	if err != nil {
		return
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var entry LogEntry
		json.Unmarshal(scanner.Bytes(), &entry)
		p.state[entry.TxID] = entry.State
	}

	fmt.Printf("[%ss] Recovery complete\n", p.id)
}

func (p *Participant) autoResolvePrepared() {
	for txID, st := range p.state {
		if st == Prepared {
			fmt.Printf("[%s] Resolving PREPARED tx %s\n", p.id, txID)

			resp, err := http.Get(
				fmt.Sprintf("%s/decision?tx_id=%s", p.coordinatorUrl, txID),
			)
			if err != nil {
				fmt.Printf("[%s] Coordinator unreachable. Still BLOCKED.\n", p.id)
				continue
			}

			var result map[string]string
			json.NewDecoder(resp.Body).Decode(&result)
			decision := result["decision"]

			switch decision {
			case "COMMIT":
				p.appendLog(LogEntry{TxID: txID, State: Committed})
				p.state[txID] = Committed
				fmt.Printf("[%s] Auto Committed %s\n", p.id, txID)
			case "ABORT":
				p.appendLog(LogEntry{TxID: txID, State: Aborted})
				p.state[txID] = Aborted
				fmt.Printf("[%s] Auto Aborted %s\n", p.id, txID)
			}
		}
	}
}

type TxRequest struct {
	TxID string `json:"tx_id"`
}

func (p *Participant) handlePrepare(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.crashMode == "crash-before-prepare" {
		fmt.Printf("Crashing before Prepare")
		os.Exit(1)
	}

	var req TxRequest
	json.NewDecoder(r.Body).Decode(&req)

	p.appendLog(LogEntry{TxID: req.TxID, State: Prepared})
	p.state[req.TxID] = Prepared

	fmt.Printf("[%s] PREPARED %s\n", p.id, req.TxID)

	if p.crashMode == "crash-after-prepare" {
		fmt.Printf("Crashing after Prepare")
		os.Exit(1)
	}

	w.WriteHeader(http.StatusOK)
}

func (p *Participant) handleCommit(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.crashMode == "crash-before-commit" {
		fmt.Printf("Crashing before Commit")
		os.Exit(1)
	}

	var req TxRequest
	json.NewDecoder(r.Body).Decode(&req)

	p.appendLog(LogEntry{TxID: req.TxID, State: Committed})
	p.state[req.TxID] = Committed

	fmt.Printf("[%s] COMMITTED %s\n", p.id, req.TxID)
	w.WriteHeader(http.StatusOK)
}

func (p *Participant) handleAbort(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var req TxRequest
	json.NewDecoder(r.Body).Decode(&req)

	p.appendLog(LogEntry{TxID: req.TxID, State: Aborted})
	p.state[req.TxID] = Aborted

	fmt.Printf("[%s] ABORTED %s\n", p.id, req.TxID)
	w.WriteHeader(http.StatusOK)
}

func main() {
	if len(os.Args) < 5 {
		log.Fatal("Usage: go run main.go <id> <port> <coordinatorUrl> <crash-mode>")
	}

	id := os.Args[1]
	port := os.Args[2]
	coordinatorUrl := os.Args[3]
	crashMode := os.Args[4]

	p := NewParticipant(id, port, coordinatorUrl, crashMode)

	http.HandleFunc("/prepare", p.handlePrepare)
	http.HandleFunc("/commit", p.handleCommit)
	http.HandleFunc("/abort", p.handleAbort)

	fmt.Printf("[%s] Participant running on port %s mode=%s\n", p.id, p.port, p.crashMode)
	log.Fatal(http.ListenAndServe(":"+p.port, nil))
}
