package main

import (
"context"
"encoding/json"
"flag"
"fmt"
"io"
"log"
"net"
"net/http"
"sync"
"time"

"github.com/redis/go-redis/v9"
"google.golang.org/grpc"

"github.com/edge-gpu-marketplace/orchestrator/internal/billing"
"github.com/edge-gpu-marketplace/proto"
)

type OrchestratorServer struct {
marketplace.UnimplementedComputeOrchestratorServer
redisClient   *redis.Client
ledgerMgr     *billing.LedgerManager
mu            sync.Mutex
activeStreams map[string]marketplace.ComputeOrchestrator_StreamNodeEventsServer
jobLogs       map[string][]string
jobStatuses   map[string]*JobRuntimeStatus
}

type JobRuntimeStatus struct {
JobID    string  `json:"job_id"`
NodeID   string  `json:"node_id"`
Status   string  `json:"status"`
ExitCode int32   `json:"exit_code"`
Cost     float64 `json:"cost"`
}

type NodeInfo struct {
NodeID         string    `json:"node_id"`
GPUModel       string    `json:"gpu_model"`
TotalVRAMMB    int64     `json:"total_vram_mb"`
BenchmarkScore float64   `json:"benchmark_score"`
PricePerMin    float64   `json:"price_per_min"`
FreeVRAMMB     int64     `json:"free_vram_mb"`
GPUUtilPercent float64   `json:"gpu_util_percent"`
TempCelsius    float64   `json:"temp_celsius"`
Status         string    `json:"status"`
LastHeartbeat  time.Time `json:"last_heartbeat"`
}

func (s *OrchestratorServer) StreamNodeEvents(stream marketplace.ComputeOrchestrator_StreamNodeEventsServer) error {
ctx := stream.Context()
var registeredNodeID string

defer func() {
if registeredNodeID != "" {
s.mu.Lock()
delete(s.activeStreams, registeredNodeID)
s.mu.Unlock()
log.Printf("[Orchestrator] Node stream closed for node_id: %s", registeredNodeID)
}
}()

for {
msg, err := stream.Recv()
if err == io.EOF {
return nil
}
if err != nil {
log.Printf("[Orchestrator] Error receiving message from stream: %v", err)
return err
}

switch payload := msg.Payload.(type) {
case *marketplace.NodeMessage_Registration:
reg := payload.Registration
registeredNodeID = reg.GetNodeId()

s.mu.Lock()
s.activeStreams[registeredNodeID] = stream
s.mu.Unlock()

log.Printf("[Node Registered] ID: %s | GPU: %s | VRAM: %d MB | Benchmark: %.2f | Price: $%.4f/min",
reg.GetNodeId(), reg.GetGpuModel(), reg.GetTotalVramMb(), reg.GetBenchmarkScore(), reg.GetPricePerMin())

nodeData := NodeInfo{
NodeID:         reg.GetNodeId(),
GPUModel:       reg.GetGpuModel(),
TotalVRAMMB:    reg.GetTotalVramMb(),
BenchmarkScore: reg.GetBenchmarkScore(),
PricePerMin:    reg.GetPricePerMin(),
Status:         "ONLINE",
LastHeartbeat:  time.Now(),
}

jsonData, err := json.Marshal(nodeData)
if err == nil {
_ = s.redisClient.Set(ctx, fmt.Sprintf("node:%s", reg.GetNodeId()), jsonData, 15*time.Second).Err()
}

_ = stream.Send(&marketplace.OrchestratorCommand{
Payload: &marketplace.OrchestratorCommand_Ack{
Ack: &marketplace.AckCommand{
Message: fmt.Sprintf("Node %s registered successfully", reg.GetNodeId()),
Success: true,
},
},
})

case *marketplace.NodeMessage_Heartbeat:
hb := payload.Heartbeat
registeredNodeID = hb.GetNodeId()

s.mu.Lock()
if _, exists := s.activeStreams[registeredNodeID]; !exists {
s.activeStreams[registeredNodeID] = stream
}
s.mu.Unlock()

redisKey := fmt.Sprintf("node:%s", hb.GetNodeId())
val, err := s.redisClient.Get(ctx, redisKey).Result()
var nodeData NodeInfo
if err == nil {
json.Unmarshal([]byte(val), &nodeData)
} else {
nodeData.NodeID = hb.GetNodeId()
}

nodeData.FreeVRAMMB = hb.GetFreeVramMb()
nodeData.GPUUtilPercent = hb.GetGpuUtilPercent()
nodeData.TempCelsius = hb.GetTempCelsius()
nodeData.Status = hb.GetStatus()
nodeData.LastHeartbeat = time.Now()

jsonData, err := json.Marshal(nodeData)
if err == nil {
_ = s.redisClient.Set(ctx, redisKey, jsonData, 15*time.Second).Err()
}

case *marketplace.NodeMessage_LogChunk:
chunk := payload.LogChunk
jobID := chunk.GetJobId()
logLine := chunk.GetLogLine()

s.mu.Lock()
s.jobLogs[jobID] = append(s.jobLogs[jobID], logLine)
if chunk.GetIsCompleted() {
status := "COMPLETED"
if chunk.GetExitCode() != 0 {
status = "FAILED"
}
if runtimeStatus, exists := s.jobStatuses[jobID]; exists {
runtimeStatus.Status = status
runtimeStatus.ExitCode = chunk.GetExitCode()
}
log.Printf("[Job Finished] Job: %s | Status: %s | ExitCode: %d", jobID, status, chunk.GetExitCode())

if runtimeStatus, exists := s.jobStatuses[jobID]; exists {
go func(jid, nid string, cost float64) {
settleCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
_ = s.ledgerMgr.SettleJob(settleCtx, jid, nid, cost)
}(jobID, chunk.GetNodeId(), runtimeStatus.Cost)
}
}
s.mu.Unlock()

log.Printf("[Job Log] Job: %s | Node: %s | Log: %s | Completed: %v (Exit: %d)",
jobID, chunk.GetNodeId(), logLine, chunk.GetIsCompleted(), chunk.GetExitCode())
}
}
}

// REST API Server handlers
func (s *OrchestratorServer) registerRESTHandlers(mux *http.ServeMux) {
corsMiddleware := func(next http.HandlerFunc) http.HandlerFunc {
return func(w http.ResponseWriter, r *http.Request) {
w.Header().Set("Access-Control-Allow-Origin", "*")
w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
if r.Method == http.MethodOptions {
w.WriteHeader(http.StatusOK)
return
}
next(w, r)
}
}

mux.HandleFunc("/api/nodes", corsMiddleware(s.handleGetNodes))
mux.HandleFunc("/api/jobs", corsMiddleware(s.handlePostJob))
mux.HandleFunc("/api/jobs/", corsMiddleware(s.handleGetJobByID))
mux.HandleFunc("/api/ledger", corsMiddleware(s.handleGetLedger))
}

func (s *OrchestratorServer) handleGetNodes(w http.ResponseWriter, r *http.Request) {
ctx := r.Context()
keys, err := s.redisClient.Keys(ctx, "node:*").Result()
if err != nil {
http.Error(w, err.Error(), http.StatusInternalServerError)
return
}

var nodes []NodeInfo
for _, key := range keys {
val, err := s.redisClient.Get(ctx, key).Result()
if err == nil {
var n NodeInfo
if json.Unmarshal([]byte(val), &n) == nil {
if time.Since(n.LastHeartbeat) < 20*time.Second {
nodes = append(nodes, n)
}
}
}
}

w.Header().Set("Content-Type", "application/json")
json.NewEncoder(w).Encode(nodes)
}

type CreateJobRequest struct {
DockerImage    string `json:"docker_image"`
Command        string `json:"command"`
RequiredVRAMMB int64  `json:"required_vram_mb"`
DeveloperID    string `json:"developer_id"`
}

func (s *OrchestratorServer) handlePostJob(w http.ResponseWriter, r *http.Request) {
if r.Method != http.MethodPost {
http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
return
}

var req CreateJobRequest
if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
http.Error(w, "Invalid request payload: " + err.Error(), http.StatusBadRequest)
return
}

if req.DeveloperID == "" {
req.DeveloperID = "dev-test-1"
}
if req.RequiredVRAMMB <= 0 {
req.RequiredVRAMMB = 1024
}
if req.DockerImage == "" {
req.DockerImage = "alpine:latest"
}
if req.Command == "" {
req.Command = "echo 'Hello from Decentralized Edge GPU Marketplace!'"
}

ctx := r.Context()
keys, err := s.redisClient.Keys(ctx, "node:*").Result()
if err != nil || len(keys) == 0 {
http.Error(w, "No active GPU nodes available in marketplace", http.StatusServiceUnavailable)
return
}

var bestNode *NodeInfo
s.mu.Lock()
for _, key := range keys {
val, err := s.redisClient.Get(ctx, key).Result()
if err != nil {
continue
}
var n NodeInfo
if json.Unmarshal([]byte(val), &n) == nil {
if _, streamActive := s.activeStreams[n.NodeID]; streamActive {
if n.FreeVRAMMB >= req.RequiredVRAMMB && (bestNode == nil || n.BenchmarkScore > bestNode.BenchmarkScore) {
nodeCopy := n
bestNode = &nodeCopy
}
}
}
}
s.mu.Unlock()

if bestNode == nil {
http.Error(w, "No healthy GPU nodes available matching VRAM requirements", http.StatusServiceUnavailable)
return
}

estimatedCost := bestNode.PricePerMin * 5
if estimatedCost < 5.00 {
estimatedCost = 10.00
}

jobID := fmt.Sprintf("job-%d", time.Now().UnixNano())

err = s.ledgerMgr.LockEscrowAndCreateJob(ctx, jobID, req.DeveloperID, bestNode.NodeID, req.DockerImage, req.Command, req.RequiredVRAMMB, estimatedCost)
if err != nil {
http.Error(w, "Escrow lock failed: " + err.Error(), http.StatusBadRequest)
return
}

s.mu.Lock()
s.jobStatuses[jobID] = &JobRuntimeStatus{
JobID:  jobID,
NodeID: bestNode.NodeID,
Status: "RUNNING",
Cost:   estimatedCost,
}
stream := s.activeStreams[bestNode.NodeID]
s.mu.Unlock()

cmd := &marketplace.OrchestratorCommand{
Payload: &marketplace.OrchestratorCommand_StartJob{
StartJob: &marketplace.StartJobCommand{
JobId:         jobID,
DockerImage:   req.DockerImage,
Command:       req.Command,
MemoryLimitMb: req.RequiredVRAMMB,
},
},
}

if err := stream.Send(cmd); err != nil {
http.Error(w, "Failed to dispatch job to node gRPC stream: " + err.Error(), http.StatusInternalServerError)
return
}

w.Header().Set("Content-Type", "application/json")
w.WriteHeader(http.StatusCreated)
json.NewEncoder(w).Encode(map[string]interface{}{
"job_id":         jobID,
"node_id":        bestNode.NodeID,
"status":         "RUNNING",
"estimated_cost": estimatedCost,
"message":        "Job dispatched successfully via matchmaker",
})
}

func (s *OrchestratorServer) handleGetJobByID(w http.ResponseWriter, r *http.Request) {
jobID := r.URL.Path[len("/api/jobs/"):]
if jobID == "" {
http.Error(w, "Missing job ID", http.StatusBadRequest)
return
}

ctx := r.Context()
jobRec, err := s.ledgerMgr.GetJob(ctx, jobID)
if err != nil {
http.Error(w, "Job not found", http.StatusNotFound)
return
}

s.mu.Lock()
logs := s.jobLogs[jobID]
if logs == nil {
logs = []string{}
}
runtimeStatus := s.jobStatuses[jobID]
s.mu.Unlock()

response := map[string]interface{}{
"job":     jobRec,
"logs":    logs,
"runtime": runtimeStatus,
}

w.Header().Set("Content-Type", "application/json")
json.NewEncoder(w).Encode(response)
}

func (s *OrchestratorServer) handleGetLedger(w http.ResponseWriter, r *http.Request) {
ctx := r.Context()
users, err := s.ledgerMgr.GetUsers(ctx)
if err != nil {
http.Error(w, err.Error(), http.StatusInternalServerError)
return
}

entries, err := s.ledgerMgr.GetLedgerEntries(ctx)
if err != nil {
http.Error(w, err.Error(), http.StatusInternalServerError)
return
}

response := map[string]interface{}{
"users":  users,
"ledger": entries,
}

w.Header().Set("Content-Type", "application/json")
json.NewEncoder(w).Encode(response)
}

func main() {
portFlag := flag.Int("port", 50051, "gRPC server port")
httpPortFlag := flag.Int("http-port", 8080, "REST API HTTP server port")
redisAddrFlag := flag.String("redis-addr", "localhost:6379", "Redis address")
postgresURLFlag := flag.String("postgres-url", "postgres://edge_user:edge_password@localhost:5432/edge_marketplace?sslmode=disable", "PostgreSQL DSN")
flag.Parse()

fmt.Println("==================================================")
fmt.Println("  Decentralized Edge GPU Orchestrator Server")
fmt.Println("==================================================")

ctx := context.Background()

redisClient := redis.NewClient(&redis.Options{
Addr:     *redisAddrFlag,
Password: "",
DB:       0,
})

if err := redisClient.Ping(ctx).Err(); err != nil {
log.Printf("[Warning] Failed to connect to Redis at %s: %v", *redisAddrFlag, err)
} else {
fmt.Printf("[Success] Connected to Redis registry at %s\n", *redisAddrFlag)
}

ledgerMgr, err := billing.NewLedgerManager(*postgresURLFlag)
if err != nil {
log.Fatalf("[Error] Failed to connect to PostgreSQL ledger: %v", err)
}
fmt.Printf("[Success] Connected to PostgreSQL ACID ledger at %s\n", *postgresURLFlag)

orchServer := &OrchestratorServer{
redisClient:   redisClient,
ledgerMgr:     ledgerMgr,
activeStreams: make(map[string]marketplace.ComputeOrchestrator_StreamNodeEventsServer),
jobLogs:       make(map[string][]string),
jobStatuses:   make(map[string]*JobRuntimeStatus),
}

mux := http.NewServeMux()
orchServer.registerRESTHandlers(mux)

go func() {
fmt.Printf("[REST API] HTTP server listening on port %d...\n", *httpPortFlag)
if err := http.ListenAndServe(fmt.Sprintf(":%d", *httpPortFlag), mux); err != nil {
log.Fatalf("[REST API Error] %v", err)
}
}()

listener, err := net.Listen("tcp", fmt.Sprintf(":%d", *portFlag))
if err != nil {
log.Fatalf("[Error] Failed to listen on port %d: %v", *portFlag, err)
}

grpcServer := grpc.NewServer()
marketplace.RegisterComputeOrchestratorServer(grpcServer, orchServer)

fmt.Printf("[gRPC] Orchestrator control plane listening on port %d...\n", *portFlag)
if err := grpcServer.Serve(listener); err != nil {
log.Fatalf("[Error] gRPC server failed: %v", err)
}
}
