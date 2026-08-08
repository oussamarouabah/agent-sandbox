// Copyright 2026 The Kubernetes Authors.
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

package management

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	runtimeclient "sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	extensionsv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
)

// newTestClient builds a *Client backed by the controller-runtime fake client.
// Access to unexported fields is allowed because this file is in package management.
func newTestClient(t *testing.T, objs ...runtimeclient.Object) *Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := extensionsv1beta1.SchemeBuilder.AddToScheme(scheme); err != nil {
		t.Fatalf("register scheme: %v", err)
	}
	fc := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).Build()
	return &Client{client: fc, defaultNamespace: "default"}
}

// --- Create / idempotency ---

func TestCreate_WithoutKey(t *testing.T) {
	mc := newTestClient(t)
	claim, err := mc.Create(context.Background(), &CreateSandboxRequest{WarmPool: "pool-a"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := claim.Labels[idempotencyKeyLabel]; ok {
		t.Error("expected no idempotency label on claim created without a key")
	}
}

func TestCreate_WithKey_StampsLabel(t *testing.T) {
	mc := newTestClient(t)
	const key = "test-key-abc-123"
	claim, err := mc.Create(context.Background(), &CreateSandboxRequest{
		WarmPool:       "pool-a",
		IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := claim.Labels[idempotencyKeyLabel]; got != key {
		t.Errorf("label %q = %q, want %q", idempotencyKeyLabel, got, key)
	}
}

func TestCreate_WithKey_UsesDeterministicName(t *testing.T) {
	mc := newTestClient(t)
	const key = "my-key"
	claim, err := mc.Create(context.Background(), &CreateSandboxRequest{
		WarmPool:       "pool-a",
		IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := claimNameFromKey("default", key)
	if claim.Name != want {
		t.Errorf("claim name = %q, want %q", claim.Name, want)
	}
}

func TestCreate_WithKey_Idempotent(t *testing.T) {
	mc := newTestClient(t)
	req := &CreateSandboxRequest{WarmPool: "pool-a", IdempotencyKey: "idempotency-key-xyz"}

	first, err := mc.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("first create: %v", err)
	}

	second, err := mc.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("second create: %v", err)
	}

	if first.Name != second.Name {
		t.Errorf("idempotent create returned different names: first=%q second=%q", first.Name, second.Name)
	}

	// Only one claim should exist in the store.
	list := &extensionsv1beta1.SandboxClaimList{}
	if err := mc.client.List(context.Background(), list, runtimeclient.InNamespace("default")); err != nil {
		t.Fatalf("list: %v", err)
	}
	if n := len(list.Items); n != 1 {
		t.Errorf("expected 1 claim in store, got %d", n)
	}
}

// TestCreate_WithKey_Idempotent_ConcurrentRace simulates the race where a
// concurrent request won and pre-created the claim before this one's Create
// call reaches the API server. The AlreadyExists response must be handled by
// returning the pre-existing claim rather than propagating the error.
func TestCreate_WithKey_Idempotent_ConcurrentRace(t *testing.T) {
	mc := newTestClient(t)
	const key = "concurrent-key"

	// Pre-create the claim as the "winner" of the race would have done.
	winner := &extensionsv1beta1.SandboxClaim{}
	winner.Name = claimNameFromKey("default", key)
	winner.Namespace = "default"
	winner.Spec.WarmPoolRef.Name = "pool-a"
	if err := mc.client.Create(context.Background(), winner); err != nil {
		t.Fatalf("pre-create (winner): %v", err)
	}

	// Our Create must detect AlreadyExists and return the existing claim.
	result, err := mc.Create(context.Background(), &CreateSandboxRequest{
		WarmPool:       "pool-a",
		IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("create after concurrent pre-create: %v", err)
	}
	if result.Name != winner.Name {
		t.Errorf("expected pre-existing claim %q, got %q", winner.Name, result.Name)
	}

	// Still only one claim in the store.
	list := &extensionsv1beta1.SandboxClaimList{}
	if err := mc.client.List(context.Background(), list, runtimeclient.InNamespace("default")); err != nil {
		t.Fatalf("list: %v", err)
	}
	if n := len(list.Items); n != 1 {
		t.Errorf("expected 1 claim in store, got %d", n)
	}
}

func TestCreate_DifferentKeys_CreateSeparateClaims(t *testing.T) {
	mc := newTestClient(t)

	_, err := mc.Create(context.Background(), &CreateSandboxRequest{WarmPool: "pool-a", IdempotencyKey: "key-one"})
	if err != nil {
		t.Fatalf("first create: %v", err)
	}
	_, err = mc.Create(context.Background(), &CreateSandboxRequest{WarmPool: "pool-a", IdempotencyKey: "key-two"})
	if err != nil {
		t.Fatalf("second create: %v", err)
	}

	list := &extensionsv1beta1.SandboxClaimList{}
	if err := mc.client.List(context.Background(), list, runtimeclient.InNamespace("default")); err != nil {
		t.Fatalf("list: %v", err)
	}
	if n := len(list.Items); n != 2 {
		t.Errorf("expected 2 claims in store, got %d", n)
	}
}

func TestCreate_KeyIsolatedByNamespace(t *testing.T) {
	mc := newTestClient(t)
	const key = "shared-key"

	claimA, err := mc.Create(context.Background(), &CreateSandboxRequest{
		WarmPool: "pool-a", Namespace: "ns-a", IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("create ns-a: %v", err)
	}

	claimB, err := mc.Create(context.Background(), &CreateSandboxRequest{
		WarmPool: "pool-a", Namespace: "ns-b", IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("create ns-b: %v", err)
	}

	if claimA.Name == claimB.Name {
		t.Error("same key in different namespaces should produce distinct claim names")
	}
}

// --- toResponse terminal status mapping ---

func TestToResponse_TerminalStates(t *testing.T) {
	mc := &Client{}

	cases := []struct {
		reason string
		want   string
	}{
		// Expiry — two distinct reasons from claim vs. sandbox controllers
		{extensionsv1beta1.ClaimExpiredReason, "Expired"},
		{sandboxv1beta1.SandboxReasonExpired, "Expired"},
		// Terminal failures — pod and config errors that won't self-heal
		{sandboxv1beta1.SandboxReasonPodFailed, "Failed"},
		{sandboxv1beta1.SandboxReasonPodSucceeded, "Failed"},
		{"TemplateNotFound", "Failed"},
		{"WarmPoolNotFound", "Failed"},
		{"InvalidMetadata", "Failed"},
		{"EnvVarsInjectionRejected", "Failed"},
		{"VolumeClaimTemplatesError", "Failed"},
		// Transient — still waiting, should retry
		{"SandboxNotReady", "Pending"},
		{"SandboxMissing", "Pending"},
		{"DependenciesNotReady", "Pending"},
		{"AdoptionConflict", "Pending"},
	}

	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			claim := &extensionsv1beta1.SandboxClaim{}
			claim.Status.Conditions = []metav1.Condition{{
				Type:   string(sandboxv1beta1.SandboxConditionReady),
				Status: metav1.ConditionFalse,
				Reason: tc.reason,
			}}
			resp := mc.toResponse(claim)
			if resp.Status != tc.want {
				t.Errorf("reason=%q: got status=%q, want=%q", tc.reason, resp.Status, tc.want)
			}
			if resp.Ready {
				t.Errorf("reason=%q: Ready should be false for non-ready claim", tc.reason)
			}
		})
	}
}

func TestToResponse_Ready(t *testing.T) {
	mc := &Client{}
	claim := &extensionsv1beta1.SandboxClaim{}
	claim.Status.Conditions = []metav1.Condition{{
		Type:   string(sandboxv1beta1.SandboxConditionReady),
		Status: metav1.ConditionTrue,
		Reason: "Ready",
	}}
	claim.Status.SandboxStatus.Name = "sandbox-abc"
	claim.Namespace = "default"

	resp := mc.toResponse(claim)
	if resp.Status != "Ready" {
		t.Errorf("status = %q, want %q", resp.Status, "Ready")
	}
	if !resp.Ready {
		t.Error("Ready should be true")
	}
	if resp.Connection == nil {
		t.Fatal("Connection should be populated when Ready")
	}
	if resp.Connection.Headers["X-Sandbox-ID"] != "sandbox-abc" {
		t.Errorf("X-Sandbox-ID = %q, want %q", resp.Connection.Headers["X-Sandbox-ID"], "sandbox-abc")
	}
}

func TestToResponse_NoConditions(t *testing.T) {
	mc := &Client{}
	claim := &extensionsv1beta1.SandboxClaim{}
	resp := mc.toResponse(claim)
	if resp.Status != "Pending" {
		t.Errorf("status = %q, want Pending when no conditions set", resp.Status)
	}
}
