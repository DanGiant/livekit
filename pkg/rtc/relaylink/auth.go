// Copyright 2025 LiveKit, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package relaylink

import (
	"errors"
	"fmt"
	"time"

	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
)

const (
	// ProtocolVersion is carried in LinkHello.version.
	ProtocolVersion uint32 = 1

	relayTokenName = "relay-link"
	relayTokenTTL  = 5 * time.Minute
)

var (
	ErrAuthRequired     = errors.New("relaylink: auth token required")
	ErrAuthInvalid      = errors.New("relaylink: auth token invalid")
	ErrAuthNodeMismatch = errors.New("relaylink: auth token node mismatch")
	ErrAuthWrongPurpose = errors.New("relaylink: auth token is not a relay-link token")
)

// IssueRelayAuthToken signs a short-lived JWT identifying this node for LinkHello.
// Returns an empty token when apiKey/secret are unset (auth disabled).
func IssueRelayAuthToken(apiKey, apiSecret string, nodeID livekit.NodeID) (string, error) {
	if apiKey == "" || apiSecret == "" {
		return "", nil
	}
	return auth.NewAccessToken(apiKey, apiSecret).
		SetIdentity(string(nodeID)).
		SetName(relayTokenName).
		SetValidFor(relayTokenTTL).
		SetVideoGrant(&auth.VideoGrant{Hidden: true}).
		ToJWT()
}

// VerifyRelayAuthToken validates LinkHello.auth_token against configured API keys.
// When keys is empty, verification is skipped (local/dev).
func VerifyRelayAuthToken(token string, keys map[string]string, expectNode livekit.NodeID) error {
	if len(keys) == 0 {
		return nil
	}
	if token == "" {
		return ErrAuthRequired
	}

	v, err := auth.ParseAPIToken(token)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthInvalid, err)
	}
	secret := keys[v.APIKey()]
	if secret == "" {
		return fmt.Errorf("%w: unknown api key", ErrAuthInvalid)
	}
	grants, err := v.Verify(secret)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthInvalid, err)
	}
	if v.Identity() != string(expectNode) {
		return fmt.Errorf("%w: got %q want %q", ErrAuthNodeMismatch, v.Identity(), expectNode)
	}
	if grants.Name != relayTokenName {
		return ErrAuthWrongPurpose
	}
	return nil
}

func firstKeyPair(keys map[string]string) (string, string) {
	for k, s := range keys {
		return k, s
	}
	return "", ""
}
