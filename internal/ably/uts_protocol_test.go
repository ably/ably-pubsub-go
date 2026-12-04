//go:build !integration
// +build !integration

// The protocol message templates from uts/realtime/unit/helpers/mock_websocket.md.
//
// Derived tests build protocol messages with these rather than naming
// ably.ProtocolMessage's fields, so that they depend on the public API and the
// harness rather than on the SDK's internal protocol types.

package ably_test

import (
	"time"

	"github.com/ably/ably-pubsub-go/v2/internal/ably"
)

// The defaults in the spec's templates.
const (
	utsConnectionID       = "test-connection-id"
	utsConnectionKey      = "test-connection-key"
	utsChannelSerial      = "test-channel-serial"
	utsConnectionStateTTL = 120 * time.Second
	utsMaxIdleInterval    = 15 * time.Second
)

// buildConnected returns the CONNECTED template. An empty connectionID or
// connectionKey takes the spec's default.
func buildConnected(connectionID, connectionKey string) *ably.ProtocolMessage {
	if connectionID == "" {
		connectionID = utsConnectionID
	}
	if connectionKey == "" {
		connectionKey = utsConnectionKey
	}
	return &ably.ProtocolMessage{
		Action:        ably.ActionConnected,
		ConnectionID:  connectionID,
		ConnectionKey: connectionKey,
		ConnectionDetails: &ably.ConnectionDetails{
			ConnectionKey:      connectionKey,
			ConnectionStateTTL: ably.DurationFromMsecs(utsConnectionStateTTL),
			MaxIdleInterval:    ably.DurationFromMsecs(utsMaxIdleInterval),
		},
	}
}

// buildClosed returns the CLOSED template.
func buildClosed() *ably.ProtocolMessage {
	return &ably.ProtocolMessage{Action: ably.ActionClosed}
}

// buildDisconnected returns the DISCONNECTED template.
func buildDisconnected() *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action: ably.ActionDisconnected,
		Error: &ably.ProtoErrorInfo{
			Code:    80003,
			Message: "Connection disconnected",
		},
	}
}

// buildError returns the ERROR template. As in the template, the status code
// is code/100.
func buildError(code int, message string) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action: ably.ActionError,
		Error: &ably.ProtoErrorInfo{
			Code:       code,
			StatusCode: code / 100,
			Message:    message,
		},
	}
}

// buildAttached returns the ATTACHED template for channel.
func buildAttached(channel string) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action:        ably.ActionAttached,
		Channel:       channel,
		ChannelSerial: utsChannelSerial,
	}
}

// buildDetached returns the DETACHED template for channel.
func buildDetached(channel string) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action:  ably.ActionDetached,
		Channel: channel,
	}
}

// buildMessage returns the MESSAGE template, carrying one message with a
// string payload.
func buildMessage(channel, name, data string) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action:   ably.ActionMessage,
		Channel:  channel,
		Messages: []*ably.Message{{Name: name, Data: data}},
	}
}

// buildAck returns the ACK template, acknowledging count messages from
// msgSerial.
func buildAck(msgSerial int64, count int) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action:    ably.ActionAck,
		MsgSerial: msgSerial,
		Count:     count,
	}
}

// buildNack returns the NACK template, rejecting count messages from msgSerial
// with the given error.
func buildNack(msgSerial int64, count, code int, message string) *ably.ProtocolMessage {
	return &ably.ProtocolMessage{
		Action:    ably.ActionNack,
		MsgSerial: msgSerial,
		Count:     count,
		Error: &ably.ProtoErrorInfo{
			Code:       code,
			StatusCode: 400,
			Message:    message,
		},
	}
}

// buildHeartbeat returns the HEARTBEAT template.
func buildHeartbeat() *ably.ProtocolMessage {
	return &ably.ProtocolMessage{Action: ably.ActionHeartbeat}
}
