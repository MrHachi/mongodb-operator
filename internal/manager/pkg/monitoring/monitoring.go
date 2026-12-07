// Package monitoring evaluates replica set observations for degradation.
package monitoring

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	dbv1beta1 "github.com/MrHachi/mongodb-operator/api/v1beta1"
	mdb "github.com/MrHachi/mongodb-operator/internal/mongodb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	noPrimaryGracePeriod = 30 * time.Second
)

var (
	errMissingTopology = errors.New("replica set topology is required")
	errMissingConfig   = errors.New("replica set configuration is required")
)

// CheckNoQuorum evaluates the voting majority from the reporting member's view.
// Both the topology and replica set configuration are required.
// Found indicates a condition was produced, regardless of its status.
func CheckNoQuorum(topology *mdb.Topology, config *mdb.ReplicaSetConfig) (condition metav1.Condition, ok bool, err error) {
	// Validate inputs
	if topology == nil {
		return metav1.Condition{}, false, errMissingTopology
	}
	if config == nil {
		return metav1.Condition{}, false, errMissingConfig
	}
	if topology.MajorityVoteCount <= 0 || topology.VotingMembersCount <= 0 {
		return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationUnavailable,
			fmt.Sprintf("MongoDB reported unusable voting counts. Voter count: %d, votes required for a majority: %d.",
				topology.VotingMembersCount, topology.MajorityVoteCount)), true, nil
	}
	if len(topology.Members) != len(config.Members) {
		return newCondition(
			dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
			fmt.Sprintf(
				"Replica set status and configuration disagree on membership; topology member count: %d, configuration member count: %d",
				len(topology.Members), len(config.Members),
			),
		), true, nil
	}

	// Validate topology members and build index
	tpgMembersIdx := make(map[int]mdb.Member, len(topology.Members))
	for _, member := range topology.Members {
		if previous, exists := tpgMembersIdx[member.ID]; exists {
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
				fmt.Sprintf("Replica set topology reported duplicate member ID %d for %s and %s.", member.ID, previous.Host, member.Host)), true, nil
		}

		if member.State == mdb.StateArbiter {
			return arbiterQuorumUnknown(fmt.Sprintf("MongoDB reported member %s (ID %d) in ARBITER state.", member.Host, member.ID)), true, nil
		}
		if member.Self && member.ConfigVersion != config.Version {
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
				fmt.Sprintf("Reporting member %s (ID %d) observed configuration version %d in topology and version %d in replica set configuration.",
					member.Host, member.ID, member.ConfigVersion, config.Version)), true, nil
		}
		tpgMembersIdx[member.ID] = member
	}

	// Validate config members and build index
	cfgMembersIdx := make(map[int]mdb.ReplicaSetConfigMember, len(config.Members))
	for _, member := range config.Members {
		if previous, exists := cfgMembersIdx[member.ID]; exists {
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
				fmt.Sprintf("Replica set config reported duplicate member IDs %d and %d.", member.ID, previous.ID)), true, nil
		}

		if member.Config.ArbiterOnly {
			return arbiterQuorumUnknown(fmt.Sprintf("Replica set configuration identifies member ID %d as an arbiter.", member.ID)), true, nil
		}
		cfgMembersIdx[member.ID] = member
	}

	// Check that topology and config contain same members and count voters
	configuredVoters, availableVoters := 0, 0
	var unavailableVoters []string
	for id, cfgMember := range cfgMembersIdx {
		tpgMember, exists := tpgMembersIdx[id]
		if !exists {
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
				fmt.Sprintf("Member ID %d is missing from topology or appears more than once in replica set configuration version %d.",
					id, config.Version)), true, nil
		}

		if cfgMember.Config.Votes != nil && *cfgMember.Config.Votes == 0 {
			continue
		}
		configuredVoters++

		if tpgMember.Health == nil {
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVoterHealthUnavailable,
				fmt.Sprintf("MongoDB omitted health for voting member %s (ID %d, state %s).", tpgMember.Host, tpgMember.ID, tpgMember.State)), true, nil
		}

		if *tpgMember.Health == 1 && canVote(tpgMember.State) {
			availableVoters++
		} else {
			unavailableVoters = append(unavailableVoters, fmt.Sprintf("%s (state %s, health %g)", tpgMember.Host, tpgMember.State, *tpgMember.Health))
		}
	}

	// During initial sync, replSetGetConfig can list a new member with votes: 1
	// before replSetGetStatus counts it as a voter. A mismatch leaves us unsure
	// which configured members currently count toward quorum.
	if configuredVoters != topology.VotingMembersCount {
		return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionUnknown, dbv1beta1.ReasonVotingInformationInconsistent,
			fmt.Sprintf(
				"Configuration version %d lists %d voters. MongoDB topology reports %d effective voters and requires %d votes for quorum. Newly added members may still be syncing.",
				config.Version, configuredVoters, topology.VotingMembersCount, topology.MajorityVoteCount,
			),
		), true, nil
	}

	message := fmt.Sprintf(
		"%d of %d voting members are reachable and in a voting state from the reporting member's view. Quorum requires %d votes.",
		availableVoters, configuredVoters, topology.MajorityVoteCount,
	)
	if availableVoters < topology.MajorityVoteCount {
		if len(unavailableVoters) > 0 {
			slices.Sort(unavailableVoters)
			return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionTrue, dbv1beta1.ReasonInsufficientHealthyVoters,
				message+fmt.Sprintf(" Voters unavailable from this member's view: %s.", strings.Join(unavailableVoters, ", ")),
			), true, nil
		}
		return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionTrue, dbv1beta1.ReasonInsufficientHealthyVoters, message), true, nil
	}

	return newCondition(dbv1beta1.ConditionNoQuorum, metav1.ConditionFalse, dbv1beta1.ReasonQuorumAvailable, message), true, nil
}

// CheckUnhealthyInstances reports unreachable members and members in rollback.
func CheckUnhealthyInstances(topology *mdb.Topology) (condition metav1.Condition, ok bool, err error) {
	// Validate inputs
	if topology == nil {
		return metav1.Condition{}, false, errMissingTopology
	}
	if len(topology.Members) == 0 {
		return newCondition(
			dbv1beta1.ConditionUnhealthyInstances, metav1.ConditionUnknown, dbv1beta1.ReasonTopologyUnavailable,
			"MongoDB returned a replica set topology with zero members.",
		), true, nil
	}

	// Evaluate member health
	var unhealthy []string
	var healthUnknown []string
	for _, member := range topology.Members {
		switch {
		case member.State == mdb.StateDown || (member.Health != nil && *member.Health == 0):
			unhealthy = append(unhealthy, fmt.Sprintf("%s (unreachable)", member.Host))
		case member.State == mdb.StateRollback:
			unhealthy = append(unhealthy, fmt.Sprintf("%s (%s)", member.Host, member.State))
		case member.Health == nil:
			healthUnknown = append(healthUnknown, fmt.Sprintf("%s (state %s, health missing)", member.Host, member.State))
		case member.State == mdb.StateUnknown:
			healthUnknown = append(healthUnknown, fmt.Sprintf("%s (state %s, health %g)", member.Host, member.State, *member.Health))
		}
	}

	// Construct response
	status := metav1.ConditionFalse
	reason := dbv1beta1.ReasonNoUnhealthyMembers
	message := ""
	if len(healthUnknown) > 0 {
		status = metav1.ConditionUnknown
		reason = dbv1beta1.ReasonMemberHealthUnavailable

		slices.Sort(healthUnknown)
		message = fmt.Sprintf(
			"Health could not be determined for %d of %d members: %s.",
			len(healthUnknown), len(topology.Members), strings.Join(healthUnknown, ", "),
		)
	}
	if len(unhealthy) > 0 {
		status = metav1.ConditionTrue
		reason = dbv1beta1.ReasonUnhealthyMembersFound

		slices.Sort(unhealthy)
		message = strings.TrimSpace(fmt.Sprintf(
			"MongoDB reported %d of %d members as unreachable or in rollback: %s. %s",
			len(unhealthy), len(topology.Members), strings.Join(unhealthy, ", "),
			message,
		))
	}
	if message == "" {
		message = fmt.Sprintf(
			"MongoDB reported %d members. None are unreachable or in rollback.",
			len(topology.Members),
		)
	}

	return newCondition(
		dbv1beta1.ConditionUnhealthyInstances, status, reason, message,
	), true, nil
}

// PrimaryCheck tracks consecutive observations without a healthy primary.
// Its zero value is ready to use. Keep one per monitoring loop and pass nil
// topology on a failed poll to reset the observation window.
type PrimaryCheck struct {
	primaryMissingSince time.Time
}

// CheckNoPrimary reports a missing primary after the election grace period.
func (p *PrimaryCheck) CheckNoPrimary(topology *mdb.Topology, now time.Time) (condition metav1.Condition, ok bool, err error) {
	// Validate inputs
	if topology == nil {
		p.primaryMissingSince = time.Time{}
		return metav1.Condition{}, false, errMissingTopology
	}
	if len(topology.Members) == 0 {
		p.primaryMissingSince = time.Time{}
		return newCondition(
			dbv1beta1.ConditionNoPrimary, metav1.ConditionUnknown, dbv1beta1.ReasonTopologyUnavailable,
			"MongoDB returned a replica set topology with zero members.",
		), true, nil
	}

	// Evaluate primary health, short-circuiting if a healthy primary is found
	var healthMissing []string
	var unhealthyPrimaries []string
	for _, member := range topology.Members {
		if member.State != mdb.StatePrimary {
			continue
		}

		if member.Health == nil {
			healthMissing = append(healthMissing, fmt.Sprintf("%s (ID %d)", member.Host, member.ID))
		} else if *member.Health == 1 {
			p.primaryMissingSince = time.Time{}
			return newCondition(
				dbv1beta1.ConditionNoPrimary, metav1.ConditionFalse, dbv1beta1.ReasonPrimaryAvailable,
				fmt.Sprintf("MongoDB reported %s (ID %d) as the healthy primary.", member.Host, member.ID),
			), true, nil
		} else {
			unhealthyPrimaries = append(unhealthyPrimaries, fmt.Sprintf("%s (ID %d, health %g)", member.Host, member.ID, *member.Health))
		}
	}

	// Primary(s) found with missing health
	if len(healthMissing) > 0 {
		p.primaryMissingSince = time.Time{}
		slices.Sort(healthMissing)
		return newCondition(
			dbv1beta1.ConditionNoPrimary, metav1.ConditionUnknown, dbv1beta1.ReasonPrimaryHealthUnavailable,
			fmt.Sprintf("MongoDB reported PRIMARY state without health for %s.", strings.Join(healthMissing, ", ")),
		), true, nil
	}

	// No primary found
	if p.primaryMissingSince.IsZero() {
		p.primaryMissingSince = now
	}
	message := fmt.Sprintf(
		"MongoDB reported no healthy primary among %d members since %s.",
		len(topology.Members), p.primaryMissingSince.UTC().Format(time.RFC3339),
	)
	if len(unhealthyPrimaries) > 0 {
		slices.Sort(unhealthyPrimaries)
		message = message + fmt.Sprintf(
			" Members reporting PRIMARY with unhealthy status: %s.",
			strings.Join(unhealthyPrimaries, ", "),
		)
	}

	if now.Sub(p.primaryMissingSince) < noPrimaryGracePeriod {
		return newCondition(dbv1beta1.ConditionNoPrimary, metav1.ConditionUnknown, dbv1beta1.ReasonElectionGracePeriod,
			message+fmt.Sprintf(
				" Election grace period ends at %s.",
				p.primaryMissingSince.Add(noPrimaryGracePeriod).UTC().Format(time.RFC3339),
			),
		), true, nil
	}
	return newCondition(dbv1beta1.ConditionNoPrimary, metav1.ConditionTrue, dbv1beta1.ReasonPrimaryNotFound,
		message+fmt.Sprintf(
			" The election grace period of %s has elapsed.",
			noPrimaryGracePeriod,
		),
	), true, nil
}

// canVote checks that the topology member is in a state in which it can vote.
func canVote(state string) bool {
	switch state {
	case mdb.StatePrimary, mdb.StateSecondary, mdb.StateStartup2, mdb.StateRecovering, mdb.StateRollback:
		return true
	default:
		return false
	}
}
