// Copyright 2026 The mqtt-nats-broker Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// A transmission is not repeated on the MQTT 5.0 connection that may hold it. JetStream
// re-offers an unacknowledged delivery at AckWait, and MQTT 5.0 resends a PUBLISH or a PUBREL
// only on a reconnect with a session ([MQTT-4.4.0-1]); on a 5.0 connection that may already hold
// the packet, the re-offer is absorbed. A 3.1.1 connection keeps the retry its §4.4 permits.
// For a register-backed delivery the refusal is the entry's transmittedOn, in beginSendLocked; its
// PUBREL has a sender of its own and no re-offer. The QoS 2 window decides both by the connection an
// entry was sent on (qos2_window_table.go).
// See docs/ARCHITECTURE.md, "A transmission is not repeated on the connection that may hold it".

package mqtt

// mqttTestSameConnectionResendRefusedHook observes a re-offer refused because the connection may
// already hold the packet: the packet type (mqttPacketPub or mqttPacketPubRel) and the identifier.
// Nil in production.
var mqttTestSameConnectionResendRefusedHook = new(mqttKnob[func(packet byte, pi uint16)])
