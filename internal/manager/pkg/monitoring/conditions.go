// Package monitoring evaluates replica set observations for degradation.
package monitoring

import (
	"fmt"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// TODO: Account for voting arbiters when the operator supports them.
func arbiterQuorumUnknown(observation string) metav1.Condition {
	return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonArbiterQuorumUnsupported,
		fmt.Sprintf("%s Quorum evaluation for replica sets with arbiters is pending support.", observation))
}

func newCondition(kind string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message}
}
