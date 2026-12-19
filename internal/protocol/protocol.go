// Copyright (c) 2026 neopen (余一叶知秋尽)
// Licensed under the Apache License, Version 2.0.
// See LICENSE File For Details.

// Package protocol 集中定义 NeoFlow ↔ NeoTask 的消息类型、逻辑主题与 Schema 标识。
package protocol

// 逻辑主题；传输适配器负责映射为物理 Stream 或队列。
const (
	TopicRuntimeRegisterIn  = "in:runtime.register"
	TopicRuntimeHeartbeatIn = "in:runtime.heartbeat"
	TopicRuntimeInventoryIn = "in:runtime.inventory"
	TopicHeartbeatAckOut    = "out:heartbeat.acknowledgement"
	// TopicExecutionAssignPrefix 后接 worker_instance_id，定向投递执行授权。
	TopicExecutionAssignPrefix = "out:execution.assign."
	// TopicExecutionControlPrefix 后接 worker_instance_id，定向投递控制命令。
	TopicExecutionControlPrefix  = "out:execution.control."
	TopicExecutionAssignmentIn   = "in:execution.assignment"
	TopicExecutionProgressIn     = "in:execution.progress"
	TopicExecutionResultIn       = "in:execution.result"
	TopicExecutionControlIn      = "in:execution.control"
	TopicExecutionCheckpointIn   = "in:execution.checkpoint"
	TopicExecutionRecoveryIn     = "in:execution.recovery"
	TopicExecutionLeaseRenewalIn = "in:execution.lease.renewal"
	// TopicExecutionCheckpointAckPrefix 后接 worker_instance_id，定向回执检查点确认。
	TopicExecutionCheckpointAckPrefix = "out:execution.checkpoint.acknowledgement."
	// TopicExecutionRecoveryDecisionPrefix 后接 worker_instance_id，定向投递恢复决策。
	TopicExecutionRecoveryDecisionPrefix = "out:execution.recovery.decision."
	// TopicExecutionLeaseRenewPrefix 后接 worker_instance_id，定向投递续期后的 Lease。
	TopicExecutionLeaseRenewPrefix = "out:execution.lease.renew."
	TopicWorkflowEventsOut         = "out:workflow.events"
)

// 任务来源模式，与 Shared Contracts task.task_origin 枚举一致。
const (
	// TaskOriginNeoFlow 表示任务由 NeoFlow 调度下发。
	TaskOriginNeoFlow = "NEOFLOW"
	// TaskOriginEmbedded 表示任务由 NeoTask 底座内嵌或独立模式接收。
	TaskOriginEmbedded = "EMBEDDED"
)

// 消息类型，与 catalogs/message-types.yaml 及执行接口规范保持一致。
const (
	TypeRuntimeRegister    = "runtime.register"
	TypeRuntimeHeartbeat   = "runtime.heartbeat"
	TypeExecutionInventory = "execution.inventory.reported"
	TypeHeartbeatAck       = "heartbeat.acknowledgement"
	TypeExecutionAssign    = "execution.assign"
	TypeExecutionCancel    = "execution.cancel"
	TypeExecutionPause     = "execution.pause"
	TypeExecutionResume    = "execution.resume"
	TypeAssignmentAccepted = "execution.assignment.accepted"
	TypeAssignmentRejected = "execution.assignment.rejected"
	TypeExecutionProgress  = "execution.progress"
	TypeExecutionSucceeded = "execution.succeeded"
	TypeExecutionFailed    = "execution.failed"
	TypeControlAck         = "control.acknowledgement"
	TypeControlResult      = "control.result"
	TypeCheckpointReported = "execution.checkpoint.persisted"
	TypeCheckpointAck      = "execution.checkpoint.acknowledged"
	TypeRecoveryRequested  = "execution.recovery.requested"
	TypeRecoveryDecided    = "execution.recovery.decided"
	TypeRecoveryAborted    = "execution.recovery.aborted"
	TypeLeaseRenewal       = "execution.lease.renewal"
	TypeLeaseRenewed       = "execution.lease.renew"
)

// Shared Contracts Schema 标识。
const (
	SchemaRuntimeRegistration = "https://contracts.helpenx.com/schemas/capability/runtime-registration.schema.json"
	SchemaWorkerHeartbeat     = "https://contracts.helpenx.com/schemas/heartbeat/worker-heartbeat.schema.json"
	SchemaHeartbeatAck        = "https://contracts.helpenx.com/schemas/heartbeat/heartbeat-acknowledgement.schema.json"
	SchemaAssignmentDispatch  = "https://contracts.helpenx.com/schemas/assignment/assignment-dispatch.schema.json"
	SchemaAssignment          = "https://contracts.helpenx.com/schemas/assignment/assignment.schema.json"
	SchemaAssignmentAck       = "https://contracts.helpenx.com/schemas/assignment/assignment-acknowledgement.schema.json"
	SchemaLease               = "https://contracts.helpenx.com/schemas/assignment/lease.schema.json"
	SchemaTask                = "https://contracts.helpenx.com/schemas/task/task.schema.json"
	SchemaExecutionProgress   = "https://contracts.helpenx.com/schemas/execution/execution-progress.schema.json"
	SchemaExecutionInventory  = "https://contracts.helpenx.com/schemas/execution/execution-inventory.schema.json"
	SchemaExecutionResult     = "https://contracts.helpenx.com/schemas/execution/execution-result.schema.json"
	SchemaControlRequest      = "https://contracts.helpenx.com/schemas/control/control-request.schema.json"
	SchemaControlAck          = "https://contracts.helpenx.com/schemas/control/control-acknowledgement.schema.json"
	SchemaControlResult       = "https://contracts.helpenx.com/schemas/control/control-result.schema.json"
	SchemaCheckpoint          = "https://contracts.helpenx.com/schemas/recovery/checkpoint.schema.json"
	SchemaCheckpointAck       = "https://contracts.helpenx.com/schemas/recovery/checkpoint-acknowledgement.schema.json"
	SchemaRecoveryRequest     = "https://contracts.helpenx.com/schemas/recovery/recovery-request.schema.json"
	SchemaRecoveryDecision    = "https://contracts.helpenx.com/schemas/recovery/recovery-decision.schema.json"
	SchemaLeaseRenewal        = "https://contracts.helpenx.com/schemas/assignment/lease-renewal.schema.json"
	SchemaError               = "https://contracts.helpenx.com/schemas/error/error.schema.json"
)
