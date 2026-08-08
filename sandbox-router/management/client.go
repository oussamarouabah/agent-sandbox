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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	runtimeclient "sigs.k8s.io/controller-runtime/pkg/client"

	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	extensionsv1beta1 "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
)

// idempotencyKeyLabel is the SandboxClaim metadata label that stores the
// caller-supplied idempotency key. Using a label keeps it observable via
// kubectl and lets clients list claims by key for debugging.
const idempotencyKeyLabel = "sandbox.intapp.com/idempotency-key"

// terminalFailureReasons are Ready=False condition reasons that indicate the
// claim has permanently failed and will not recover without user action.
var terminalFailureReasons = map[string]struct{}{
	sandboxv1beta1.SandboxReasonPodFailed:    {},
	sandboxv1beta1.SandboxReasonPodSucceeded: {}, // pod finished — sandbox is done
	"TemplateNotFound":                       {},
	"WarmPoolNotFound":                       {},
	"InvalidMetadata":                        {},
	"EnvVarsInjectionRejected":               {},
	"VolumeClaimTemplatesError":              {},
}

// Client wraps a controller-runtime client scoped to SandboxClaim operations.
type Client struct {
	client           runtimeclient.Client
	defaultNamespace string
}

// New builds a controller-runtime client with the SandboxClaim scheme registered.
func New(restConfig *rest.Config, defaultNamespace string) (*Client, error) {
	scheme := runtime.NewScheme()
	if err := extensionsv1beta1.SchemeBuilder.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("add extensions v1beta1 to scheme: %w", err)
	}

	c, err := runtimeclient.New(restConfig, runtimeclient.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("build controller-runtime client: %w", err)
	}
	return &Client{client: c, defaultNamespace: defaultNamespace}, nil
}

// claimNameFromKey derives a deterministic, DNS-safe SandboxClaim name from a
// caller-supplied idempotency key. Using a fixed name lets the K8s API server
// enforce uniqueness atomically — two concurrent creates with the same key
// both produce the same name, so only one succeeds; the other gets AlreadyExists.
func claimNameFromKey(namespace, key string) string {
	sum := sha256.Sum256([]byte(namespace + "/" + key))
	return "sandbox-" + hex.EncodeToString(sum[:8]) // 16 hex chars, always valid DNS label
}

// Create creates a new SandboxClaim from the given request.
//
// Without an idempotency key the name is server-generated (GenerateName).
//
// With an idempotency key a deterministic name is derived from the key and
// namespace so the K8s API server's name-uniqueness guarantee makes the
// operation atomic: a concurrent duplicate create gets AlreadyExists and is
// redirected to Get, which returns the winning claim. The key is also stamped
// as a label for observability.
func (c *Client) Create(ctx context.Context, req *CreateSandboxRequest) (*extensionsv1beta1.SandboxClaim, error) {
	ns := req.Namespace
	if ns == "" {
		ns = c.defaultNamespace
	}

	labels := map[string]string{}
	if req.IdempotencyKey != "" {
		labels[idempotencyKeyLabel] = req.IdempotencyKey
	}

	objMeta := metav1.ObjectMeta{
		Namespace: ns,
		Labels:    labels,
	}
	if req.IdempotencyKey != "" {
		objMeta.Name = claimNameFromKey(ns, req.IdempotencyKey)
	} else {
		objMeta.GenerateName = "sandbox-"
	}

	claim := &extensionsv1beta1.SandboxClaim{
		ObjectMeta: objMeta,
		Spec: extensionsv1beta1.SandboxClaimSpec{
			WarmPoolRef: extensionsv1beta1.SandboxWarmPoolRef{
				Name: req.WarmPool,
			},
		},
	}

	if req.TTLSeconds != nil {
		shutdownTime := metav1.NewTime(time.Now().Add(time.Duration(*req.TTLSeconds) * time.Second))
		claim.Spec.Lifecycle = &extensionsv1beta1.Lifecycle{
			ShutdownTime:   &shutdownTime,
			ShutdownPolicy: extensionsv1beta1.ShutdownPolicyDelete,
		}
	}

	for _, e := range req.Env {
		claim.Spec.Env = append(claim.Spec.Env, extensionsv1beta1.EnvVar{
			Name:          e.Name,
			Value:         e.Value,
			ContainerName: e.ContainerName,
		})
	}

	if len(req.Labels) > 0 || len(req.Annotations) > 0 {
		claim.Spec.AdditionalPodMetadata.Labels = req.Labels
		claim.Spec.AdditionalPodMetadata.Annotations = req.Annotations
	}

	if err := c.client.Create(ctx, claim); err != nil {
		if k8serrors.IsAlreadyExists(err) && req.IdempotencyKey != "" {
			return c.Get(ctx, ns, claim.Name)
		}
		return nil, fmt.Errorf("create SandboxClaim: %w", err)
	}
	return claim, nil
}

// Get retrieves a SandboxClaim by namespace and name.
func (c *Client) Get(ctx context.Context, namespace, name string) (*extensionsv1beta1.SandboxClaim, error) {
	claim := &extensionsv1beta1.SandboxClaim{}
	key := runtimeclient.ObjectKey{Namespace: namespace, Name: name}
	if err := c.client.Get(ctx, key, claim); err != nil {
		return nil, fmt.Errorf("get SandboxClaim %s/%s: %w", namespace, name, err)
	}
	return claim, nil
}

// List returns all SandboxClaims in the given namespace. If namespace is empty,
// all namespaces are searched.
func (c *Client) List(ctx context.Context, namespace string) (*extensionsv1beta1.SandboxClaimList, error) {
	list := &extensionsv1beta1.SandboxClaimList{}
	opts := []runtimeclient.ListOption{}
	if namespace != "" {
		opts = append(opts, runtimeclient.InNamespace(namespace))
	}
	if err := c.client.List(ctx, list, opts...); err != nil {
		return nil, fmt.Errorf("list SandboxClaims: %w", err)
	}
	return list, nil
}

// Delete removes a SandboxClaim. It returns nil if the object was not found.
func (c *Client) Delete(ctx context.Context, namespace, name string) error {
	claim := &extensionsv1beta1.SandboxClaim{}
	claim.Name = name
	claim.Namespace = namespace
	if err := c.client.Delete(ctx, claim); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("delete SandboxClaim %s/%s: %w", namespace, name, err)
	}
	return nil
}

// toResponse converts a SandboxClaim into an API response.
//
// Status derivation from the Ready condition:
//   - Ready=True                                        → "Ready"
//   - Ready=False, Reason=ClaimExpired|SandboxExpired   → "Expired"
//   - Ready=False, Reason in terminalFailureReasons     → "Failed"
//   - Ready=False, any other reason (transient)         → "Pending"
//   - No Ready condition yet                            → "Pending"
func (c *Client) toResponse(claim *extensionsv1beta1.SandboxClaim) *SandboxResponse {
	resp := &SandboxResponse{
		ID:          claim.Name,
		Namespace:   claim.Namespace,
		SandboxName: claim.Status.SandboxStatus.Name,
		Status:      "Pending",
		CreatedAt:   claim.CreationTimestamp.Time,
	}

	for _, cond := range claim.Status.Conditions {
		resp.Conditions = append(resp.Conditions, ConditionInfo{
			Type:    cond.Type,
			Status:  string(cond.Status),
			Reason:  cond.Reason,
			Message: cond.Message,
		})
	}

	readyCond := meta.FindStatusCondition(claim.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if readyCond == nil {
		return resp
	}

	switch {
	case readyCond.Status == metav1.ConditionTrue:
		resp.Status = "Ready"
		resp.Ready = true

	case readyCond.Reason == extensionsv1beta1.ClaimExpiredReason,
		readyCond.Reason == sandboxv1beta1.SandboxReasonExpired:
		resp.Status = "Expired"

	case isTerminalFailure(readyCond.Reason):
		resp.Status = "Failed"

	default:
		resp.Status = "Pending"
	}

	if resp.Ready && resp.SandboxName != "" {
		resp.Connection = &ConnectionInfo{
			SandboxID:        resp.SandboxName,
			SandboxNamespace: resp.Namespace,
			Headers: map[string]string{
				"X-Sandbox-ID":        resp.SandboxName,
				"X-Sandbox-Namespace": resp.Namespace,
			},
		}
	}

	return resp
}

func isTerminalFailure(reason string) bool {
	_, ok := terminalFailureReasons[reason]
	return ok
}
