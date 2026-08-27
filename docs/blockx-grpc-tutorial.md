调用流程
通过 Coordinator 分配（推荐）
Client
  ├─ CoordinatorService.ReserveWorkerSlot(task_id)
  │       └─ 返回 { worker_addr, slot_id }
  │
  ├─ WorkerService.SubmitTask(task, slot_id)   → 直接打到 worker_addr
  │
  └─ WorkerService.WatchTasks([task_id])       → 推荐，低延迟
           └─ 收到快照 update（state = 当前状态）
           └─ 收到终态 update（is_terminal=true，result 已填充）
直接调 Worker
Client
  ├─ WorkerService.RequestTaskSlot(task_id, ttl_ms)
  ├─ WorkerService.SubmitTask(task, slot_id)
  └─ WorkerService.WatchTasks([task_id])  或  GetTaskResult(task_id) 轮询
两套集群，两套 service identity
上面写的是 block 集群。bundle 集群（回填）用的是同样的消息、不同的服务名，proxy 按
gRPC method path 转发，不做 fallback —— 发错服务名直接 UNIMPLEMENTED：

  阶段        block                              bundle
  抢 slot     coordinator.v1.CoordinatorService  bundlecoordinator.v1.BundleCoordinatorService
  提交/等待   worker.v1.WorkerService            bundleworker.v1.BundleWorkerService

worker 侧的拆分是 blockx v1.0.34 才有的（在此之前两个集群都用 worker.v1.WorkerService）。
x-blockx-worker-addr 仍然只负责在集群内选中具体 pod，method path 决定这个地址属于哪个池。

任务状态流转
PENDING → QUEUED → RUNNING → SUCCEEDED
                           ↘ FAILED

---
coordinator.proto
syntax = "proto3";

package coordinator.v1;

option go_package = "blockx/api/grpc/coordinator/coordinatorpb";

// CoordinatorService is the entry point that clients (e.g. blockchain indexers)
// call to acquire a Worker slot for task execution.
service CoordinatorService {
  rpc ReserveWorkerSlot(ReserveWorkerSlotRequest) returns (ReserveWorkerSlotResponse);
}

message ReserveWorkerSlotRequest {
  string task_id    = 1;
}

message ReserveWorkerSlotResponse {
  string task_id     = 1;
  string worker_addr = 2;
  string slot_id     = 3;
}

---
worker.proto
syntax = "proto3";

package worker.v1;

option go_package = "blockx/api/grpc/worker/workerpb";

// ErrorCode is the machine-readable business error code the worker surfaces
// via gRPC status details.  Clients can inspect this to decide whether to
// retry or to surface a user-facing error.
enum ErrorCode {
  ERROR_CODE_UNSPECIFIED        = 0;
  ERROR_CODE_INVALID_ARGUMENT   = 1;
  ERROR_CODE_INTERNAL           = 2;
  ERROR_CODE_NO_SLOT            = 3;
  ERROR_CODE_UNAVAILABLE        = 4;
  ERROR_CODE_INVALID_SLOT       = 5;
  ERROR_CODE_NOT_FOUND          = 6;
  ERROR_CODE_NO_EXECUTABLE_SLOT = 7;
  ERROR_CODE_SLOT_UNCERTAIN     = 8;
}

// WorkerService exposes the worker control-plane RPCs the coordinator calls:
// acquire a slot, submit a task, poll a result, and stream task state updates.
service WorkerService {
  rpc RequestTaskSlot(RequestTaskSlotRequest) returns (RequestTaskSlotResponse);
  rpc SubmitTask(SubmitTaskRequest) returns (SubmitTaskResponse);
  rpc GetTaskResult(GetTaskResultRequest) returns (GetTaskResultResponse);

  // WatchTasks is a server-streaming subscription: the client sends one
  // request listing the taskIds to watch; the server first emits one
  // TaskUpdate per requested taskId carrying the current snapshot, and then
  // pushes one terminal TaskUpdate per task as it converges.  The stream
  // closes when every requested task has produced its terminal update or the
  // client cancels the RPC.
  rpc WatchTasks(WatchTasksRequest) returns (stream TaskUpdate);
}

// ── RequestTaskSlot ────────────────────────────────────────────────────────

message RequestTaskSlotRequest {
  string task_id    = 1;
  int64  ttl_ms     = 2;
}

message RequestTaskSlotResponse {
  string slot_id = 1;
  string state   = 2; // TaskState value
}

// ── SubmitTask ──────────────────────────────────────────────────────────────

message BlockInfo {
  string id        = 1;
  uint64 height    = 2;
  int64  timestamp = 3;
}

message FunctionCallConfig {
  string type   = 1;
  bytes  config = 2; // opaque JSON blob
}

message ResultHandler {
  string type   = 1;
  bytes  config = 2; // opaque JSON blob
}

message TaskInput {
  string             task_id              = 1;
  FunctionCallConfig function_call_config = 2;
  ResultHandler      result_handler       = 3; // optional
}

message SubmitTaskRequest {
  TaskInput task    = 1;
  string    slot_id = 2;
}

message SubmitTaskResponse {
  string state = 1; // TaskState value
}

// ── GetTaskResult ───────────────────────────────────────────────────────────

message GetTaskResultRequest {
  string task_id = 1;
}

message PluginResult {
  string plugin_name  = 1;
  bool   success      = 2;
  string failure_code = 3;
  // JSON-encoded plugin result payload (any structured data).
  bytes  result       = 4;
}

message ExecuteResult {
  string               failure_code    = 1;
  bool                 retryable       = 2;
  repeated PluginResult plugin_results = 3;
}

message TaskResult {
  bool          success        = 1;
  ExecuteResult execute_result = 2; // present only on terminal result
}

message GetTaskResultResponse {
  string     task_id = 1;
  string     state   = 2; // TaskState value
  TaskResult result  = 3; // present only when task is terminal
}

// ── WatchTasks ──────────────────────────────────────────────────────────────

message WatchTasksRequest {
  repeated string task_ids = 1;
}

// TaskUpdate is the per-task event emitted on the WatchTasks stream.
//
// `error` is set when the worker has no record of `task_id` (e.g. the task
// was never submitted or the result has already been purged).  In that case
// `state` and `result` are unset.  Otherwise `state` always carries the
// current task state, `is_terminal` indicates whether this is the final
// update for `task_id`, and `result` is populated when (and only when) the
// task has reached a terminal state.
message TaskUpdate {
  string     task_id      = 1;
  string     state        = 2; // TaskState value
  bool       is_terminal  = 3;
  string     worker_addr  = 4;
  int64      timestamp_ms = 5;
  TaskResult result       = 6;
  string     error        = 7; // non-empty when task is unknown to this worker
}

