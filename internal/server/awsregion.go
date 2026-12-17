// Copyright 2026 ClarityNxt
// SPDX-License-Identifier: Apache-2.0

package server

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"
)

// imdsBase is the EC2 instance metadata endpoint (overridable in tests).
var imdsBase = "http://169.254.169.254"

// detectRegion returns the AWS region of the EC2 instance (or EKS node) we run on, using
// IMDSv2. It returns "" quickly when not on EC2. Credentials need no handling here: with no
// static keys configured, the S3 client uses the standard AWS chain (instance profile, EKS
// IRSA / Pod Identity, environment).
func detectRegion(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	c := &http.Client{}
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, imdsBase+"/latest/api/token", nil)
	req.Header.Set("X-aws-ec2-metadata-token-ttl-seconds", "60")
	resp, err := c.Do(req)
	if err != nil {
		return ""
	}
	token, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	req, _ = http.NewRequestWithContext(ctx, http.MethodGet, imdsBase+"/latest/meta-data/placement/region", nil)
	req.Header.Set("X-aws-ec2-metadata-token", string(token))
	resp, err = c.Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	region, _ := io.ReadAll(io.LimitReader(resp.Body, 64))
	if resp.StatusCode != http.StatusOK {
		return ""
	}
	return strings.TrimSpace(string(region))
}
