// Copyright 2025 The Swarm Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

package api

import (
	"encoding/hex"
	"net/http"

	"github.com/ethersphere/bee/v2/pkg/jsonhttp"
)

type nonceResponse struct {
	Nonce string `json:"nonce"`
}

func (s *Service) nonceGetHandler(w http.ResponseWriter, _ *http.Request) {
	jsonhttp.OK(w, nonceResponse{
		Nonce: hex.EncodeToString(s.overlayNonce),
	})
}
