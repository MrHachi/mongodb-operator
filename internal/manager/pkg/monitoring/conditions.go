// Package monitoring evaluates replica set observations for degradation.
package monitoring

import (
	"fmt"
	"strings"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// DegradedCondition summarizes the detailed conditions from one monitoring pass.
func DegradedCondition(conditions []metav1.Condition) metav1.Condition {
	var issues, unknown []string
	for _, condition := range conditions {
		switch condition.Status {
		case metav1.ConditionTrue:
			issues = append(issues, condition.Type)
		case metav1.ConditionUnknown:
			unknown = append(unknown, condition.Type)
		}
	}
	if len(issues) > 0 {
		return newCondition(dbv1beta1.ConditionDegraded, metav1.ConditionTrue, dbv1beta1.ReasonServiceIssuesPresent,
			fmt.Sprintf("MongoDB monitoring reported these issues: %s.", strings.Join(issues, ", ")))
	}
	if len(unknown) > 0 {
		return newCondition(dbv1beta1.ConditionDegraded, metav1.ConditionUnknown, dbv1beta1.ReasonMonitoringIncomplete,
			fmt.Sprintf("MongoDB monitoring could not determine: %s.", strings.Join(unknown, ", ")))
	}
	return newCondition(dbv1beta1.ConditionDegraded, metav1.ConditionFalse, dbv1beta1.ReasonNoKnownIssues,
		"MongoDB monitoring found no service issues.")
}

// TODO: Account for voting arbiters when the operator supports them.
func arbiterQuorumUnknown(observation string) metav1.Condition {
	return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonArbiterQuorumUnsupported,
		fmt.Sprintf("%s Quorum evaluation for replica sets with arbiters is pending support.", observation))
}

func newCondition(kind string, status metav1.ConditionStatus, reason, message string) metav1.Condition {
	return metav1.Condition{Type: kind, Status: status, Reason: reason, Message: message}
}
