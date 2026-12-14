# MongoDB API Specification (v0.1)

This document defines the proposed API surface for the `MongoDB` custom resource.

## API Group & Version

- **Group**: `db.mrhachi.dev`
- **Version**: `v1alpha1`
- **Kind**: `MongoDB`

## Spec (`spec`)

| Field                        | Type       | Description                                                                                                                                                                                                                                                                                                      |
| :--------------------------- | :--------- | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `image`                      | `string`   | MongoDB container image. Planned default: `mongo:latest`.                                                                                                                                                                                                                                                        |
| `replicas`                   | `integer`  | Desired number of managed MongoDB Pods used by the Progressing phase to decide whether to scale in or out.                                                                                                                                                                                                       |
| `scaling.drainThreshold`     | `duration` | Maximum replication lag for a voting-eligible secondary to be considered healthy and eligible for scale-in. Defaults to `30s`. Among eligible candidates, the operator selects the least recently applied optime (as a delta from the primary), subject to quorum, survivor replication-health, and configuration-stability checks. |
| `scaling.pvcRetentionPeriod` | `duration` | Duration to retain `jettisoned` PVCs before cleanup in `Ready` phase reconciliation. Defaults to `24h`; Ready phase reconciliation runs hourly, so periods shorter than one hour may not be cleaned up in a timely manner.                                                                                                                                                                                                                 |
| `users`                      | `list`     | List of users to be managed by the operator.                                                                                                                                                                                                                                                                     |

### MongoDB Container Image

The planned `spec.image` field defaults to `mongo:latest`. A custom image must be compatible with the operator's container configuration:

- The operator supplies MongoDB options through the container's Kubernetes `args`. Kubernetes passes these arguments to the image's `ENTRYPOINT` and uses them instead of the image's default `CMD`.
- Its `ENTRYPOINT` must start `mongod` with those supplied arguments. A wrapper script must forward all arguments to `mongod` and replace itself with the server process (for example, using `exec`). Do not put required MongoDB options only in the image's `CMD`.
- The image must provide `mongod` and support the operator's mounted data and keyfile paths, including `/data/db` and `/data/configdb/mongodb.key`.
- MongoDB must listen on port `27017` and accept the replica set and keyfile options supplied by the operator.

The MongoDB container has a TCP startup probe on port `27017` with a five-minute startup window, followed by a TCP liveness probe on the same port. The instance-manager's `/readyz` readiness probe pings MongoDB; the Pod becomes Ready when its application containers are ready.

### User Object

- `username`: `string` (Required)
- `password`: `string` (Optional, otherwise generated and surfaced in a new Secret in the same namespace as the cluster. Alternatively, provide the name of an existing Secret resource.)
- `roles`: `list[string]` (e.g., `userAdminAnyDatabase`, `clusterAdmin`)

## Status (`status`)

| Field        | Type     | Description                                                              |
| :----------- | :------- | :----------------------------------------------------------------------- |
| `phase`      | `string` | Current lifecycle phase: `Initializing`, `Progressing`, or `Ready`.      |
| `conditions` | `list`   | Standard `metav1.Condition` list reporting lifecycle and service health. |

### Status conditions (`status.conditions`)

| Condition     | Type   | Description                                                                                                                                                                                                                               |
| :------------ | :----- | :---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Ready`       | `bool` | Whether the MongoDB cluster is eligible to serve applications.                                                                                                                                                                            |
| `Progressing` | `bool` | Whether reconciliation is currently proceeding.                                                                                                                                                                                           |
| `Degraded`    | `bool` | Aggregate service-health signal reported by the elected leader instance-manager. `True` with reason `ServiceIssuesPresent` means one or more degradation conditions are set on the cluster. A cluster can be both `Degraded` and `Ready`. |

The leader instance-manager owns the `Degraded` condition. When no degradation conditions are set, it clears `Degraded` to `False` with reason `NoKnownIssues`. The detailed condition types that contribute to this aggregate have not yet been defined.
