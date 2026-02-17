// Copyright 2025 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package api_test

import (
	"net/http"
	"testing"

	"github.com/ethersphere/bee/v2/pkg/api"
	"github.com/ethersphere/bee/v2/pkg/jsonhttp/jsonhttptest"
)

func TestNonce(t *testing.T) {
	t.Parallel()

	nonce := []byte{0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89}

	testServer, _, _, _ := newTestServer(t, testServerOptions{
		Nonce: nonce,
	})

	jsonhttptest.Request(t, testServer, http.MethodGet, "/nonce", http.StatusOK, jsonhttptest.WithExpectedJSONResponse(api.NonceResponse{
		Nonce: "abcdef0123456789",
	}))
}
