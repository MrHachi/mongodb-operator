/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1beta1

import "time"

// These getters supply defaults when tests construct a MongoDBSpec directly
// and bypass the Kubernetes API server's CRD defaulting.
// Keep these constants and the corresponding Kubebuilder default markers in
// mongodb_types.go in sync manually.
const (
	defaultDrainThreshold     = 30 * time.Second
	defaultPVCRetentionPeriod = 24 * time.Hour
)

// GetDrainThreshold returns the configured scale-in lag threshold or its default.
func (s MongoDBSpec) GetDrainThreshold() time.Duration {
	if s.Scaling.DrainThreshold == nil {
		return defaultDrainThreshold
	}
	return s.Scaling.DrainThreshold.Duration
}

// GetPVCRetentionPeriod returns the configured PVC retention period or its default.
func (s MongoDBSpec) GetPVCRetentionPeriod() time.Duration {
	if s.Scaling.PVCRetentionPeriod == nil {
		return defaultPVCRetentionPeriod
	}
	return s.Scaling.PVCRetentionPeriod.Duration
}
