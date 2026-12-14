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

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const MongoDBKind = "MongoDB"

// MongoDBPhase represents a phase in the MongoDB cluster lifecycle.
type MongoDBPhase string

const (
	PhaseInitializing MongoDBPhase = "Initializing"
	PhaseProgressing  MongoDBPhase = "Progressing"
	PhaseReady        MongoDBPhase = "Ready"
)

const (
	ConditionReady       = "Ready"
	ConditionProgressing = "Progressing"

	ConditionDegraded           = "Degraded"
	ConditionNoQuorum           = "NoQuorum"
	ConditionUnhealthyInstances = "UnhealthyInstances"
	ConditionNoPrimary          = "NoPrimary"

	ReasonInitializing         = "Initializing"
	ReasonProgressing          = "Progressing"
	ReasonDegraded             = "Degraded"
	ReasonServiceIssuesPresent = "ServiceIssuesPresent"
	ReasonReady                = "Ready"
	ReasonNotProgressing       = "NotProgressing"
	ReasonNoKnownIssues        = "NoKnownIssues"
	ReasonMonitoringIncomplete = "MonitoringIncomplete"

	ReasonInstanceManagerUnavailable = "InstanceManagerUnavailable"
	ReasonPrimaryUnavailable         = "PrimaryUnavailable"
	ReasonCredentialsMissing         = "CredentialsMissing"
	ReasonCredentialsIncomplete      = "CredentialsIncomplete"
	ReasonReplicaSetUninitialized    = "ReplicaSetUninitialized"
	ReasonResourceOwnershipConflict  = "ResourceOwnershipConflict"
	ReasonKeyfileRotationBlocked     = "KeyfileRotationBlocked"
	ReasonServiceNotHeadless         = "ServiceNotHeadless"

	ReasonElectionGracePeriod           = "ElectionGracePeriod"
	ReasonInsufficientHealthyVoters     = "InsufficientHealthyVoters"
	ReasonMemberHealthUnavailable       = "MemberHealthUnavailable"
	ReasonNoUnhealthyMembers            = "NoUnhealthyMembers"
	ReasonPrimaryAvailable              = "PrimaryAvailable"
	ReasonPrimaryHealthUnavailable      = "PrimaryHealthUnavailable"
	ReasonPrimaryNotFound               = "PrimaryNotFound"
	ReasonQuorumAvailable               = "QuorumAvailable"
	ReasonTopologyUnavailable           = "TopologyUnavailable"
	ReasonUnhealthyMembersFound         = "UnhealthyMembersFound"
	ReasonVoterHealthUnavailable        = "VoterHealthUnavailable"
	ReasonVotingInformationInconsistent = "VotingInformationInconsistent"
	ReasonVotingInformationUnavailable  = "VotingInformationUnavailable"

	// TODO
	ReasonArbiterQuorumUnsupported = "ArbiterQuorumUnsupported"
)

// ProgressReason identifies the current operation reported by the Progressing condition.
type ProgressReason string

const (
	ProgressReasonDiscoveringCluster   ProgressReason = "DiscoveringCluster"
	ProgressReasonCreatingResources    ProgressReason = "CreatingResources"
	ProgressReasonWaitingForPod        ProgressReason = "WaitingForPrimaryPod"
	ProgressReasonInitiatingReplicaSet ProgressReason = "InitiatingReplicaSet"
	ProgressReasonCreatingAdminUser    ProgressReason = "CreatingAdminUser"
	ProgressReasonReconcilingMembers   ProgressReason = "ReconcilingMembers"
)

var progressReasonMessages = map[ProgressReason]string{
	ProgressReasonDiscoveringCluster:   "Checking for existing MongoDB members",
	ProgressReasonCreatingResources:    "Creating resources for the initial MongoDB member",
	ProgressReasonWaitingForPod:        "Waiting for the primary Pod to become ready",
	ProgressReasonInitiatingReplicaSet: "Initiating the MongoDB replica set",
	ProgressReasonCreatingAdminUser:    "Ensuring the MongoDB admin user exists",
	ProgressReasonReconcilingMembers:   "Reconciling MongoDB replica set members",
}

// ProgressReasonMessage returns the catalog message for a progress reason.
func ProgressReasonMessage(reason ProgressReason) (string, bool) {
	message, ok := progressReasonMessages[reason]
	return message, ok
}

// MongoDBSpec defines the desired state of MongoDB
type MongoDBSpec struct {
	// Replicas is the desired number of MongoDB replica Pods, including the initial member.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	Replicas int32 `json:"replicas"`

	// Scaling configures replica scaling and PVC retention.
	// +kubebuilder:default={}
	// +optional
	Scaling MongoDBScalingSpec `json:"scaling,omitempty"`
}

// MongoDBScalingSpec defines replica scaling behavior.
type MongoDBScalingSpec struct {
	// DrainThreshold is the maximum replication lag for a secondary to be considered healthy for scale-in.
	// +kubebuilder:default="30s"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be greater than 0s"
	// +optional
	DrainThreshold *metav1.Duration `json:"drainThreshold,omitempty"`

	// PVC retention period for PVCs jettisoned during scale-in. Expired PVCs are
	// removed during Ready phase reconciliation. Reconciliation runs hourly, so
	// periods shorter than 1 hour may not be cleaned up in a timely manner.
	// Defaults to 24 hours.
	// +kubebuilder:default="24h"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be greater than 0s"
	// +optional
	PVCRetentionPeriod *metav1.Duration `json:"pvcRetentionPeriod,omitempty"`
}

// MongoDBStatus defines the observed state of MongoDB.
type MongoDBStatus struct {
	// Phase represents the current phase of the MongoDB cluster lifecycle
	// Valid values are: Initializing, Progressing, Ready
	Phase MongoDBPhase `json:"phase,omitempty"`

	// Monitoring holds metadata for use in health monitoring by the instance-manager.
	// Significantly, this holds the token Epoch, used in instance-manager leader fencing
	// (this value is owned by the instance-manager fleet and should never be manipulated
	// manually).
	Monitoring MongoDBStatusMonitoring `json:"monitoring,omitempty"`

	// Conditions represent the observed state of the MongoDB resource. The operator
	// maintains Ready and Progressing conditions. The leader instance-manager maintains
	// Degraded. Progressing is True while reconciliation is working toward the desired
	// state, including recovery from a problem, and its Reason identifies the current
	// operation or problem.
	// Degraded=True with reason ServiceIssuesPresent means one or more degradation
	// conditions are set on the cluster.
	// The status of each condition is one of True, False, or Unknown.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type MongoDBStatusMonitoring struct {
	Epoch int32 `json:"epoch,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// MongoDB is the Schema for the mongodbs API
type MongoDB struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of MongoDB
	// +required
	Spec MongoDBSpec `json:"spec"`

	// status defines the observed state of MongoDB
	// +optional
	Status MongoDBStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// MongoDBList contains a list of MongoDB
type MongoDBList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []MongoDB `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &MongoDB{}, &MongoDBList{})
		return nil
	})
}
