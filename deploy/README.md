# Deploy Verdandi

All three platforms need a cluster key. Run `verdandi keygen` to make one. Store the key as a secret. No template has a default key.

## Admin token

The `/n/` routes and `/s/_vd.status` take a derived admin token, not the cluster key. `verdandi keygen`
prints the token once, beside the key, when it makes the key. Derive it again from a stored key with:

    verdandictl admin-token --key-file /path/to/key

`--key <key>` and the `VERDANDI_CLUSTER_KEY` environment variable work too; give exactly one. Store the
token where the operators of those routes can read it, separate from the data path. Send it as
`Authorization: Bearer <token>`. An empty key exits 2.

## Image

Build the image from the repository root:

    docker build -f deploy/Dockerfile --build-arg VERSION=0.1.0 -t verdandi:0.1.0 .

Push the image to your registry. The node keeps its data in `/data`. It listens on port 8080 (HTTP) and port 7946 (peers).

## Release

Run the release script from the repository root:

    tools/release.sh

It builds `verdandi` and `verdandictl`, copies them to `target/dist/<version>` and writes `SHA256SUMS` for both files. The version is the workspace version in `Cargo.toml`. The script passes that version as `--build-arg VERSION` to the image build.

Add `--no-image` to skip the Docker image build.

## Kubernetes

1. Make the secret: `kubectl create secret generic verdandi-key --from-literal=key=<key>`
2. Install the chart:

       helm install vd deploy/helm --set clusterKey.secretName=verdandi-key --set image.repository=<registry>/verdandi

3. Optional: add `--set backupUrl=s3://bucket/prefix` to turn on the backup.

The chart makes a StatefulSet with 3 pods. The pods spread over zones.

The value `zoneSpread.whenUnsatisfiable` is `ScheduleAnyway` by default. With fewer than 3 zones, the pods still start, but two pods can share a zone.
Set `--set zoneSpread.whenUnsatisfiable=DoNotSchedule` only when the cluster has at least 3 zones. Then no zone holds two pods. With fewer zones, the extra pods stay pending.

## Test a rolling deploy on kind

M0 row 9: a rolling deploy of 6 nodes loses no message and does not roll back. Run it from the repository root:

    cargo test -p verdandi --test kind_row09 -- --ignored --nocapture

The test needs Docker, Helm and kubectl. It uses `kind` from `target/tools/kind`, from the PATH, or it downloads it into `target/tools/`. It does these steps:

1. Build the image and load it into a kind cluster with 6 workers.
2. Install the chart with 6 replicas and one volume per pod.
3. Publish under load through a NodePort service.
4. Run `helm upgrade` with a new image tag, and wait for every pod to be ready.
5. Stop the load. Read the stream back. Every acked message must have the same body.
6. Check the rollout, the pod images, the restart count (at most 1) and the Helm history (no rollback).

Set `ROW09_DATA_GB` (default 1) for the volume size per node. The row text says 20 GB. The test prints the scaled value. The kind volume class does not enforce the size. Set `ROW09_KEEP=1` to keep the cluster. Set `ROW09_PORT` (default 30080) if that host port is busy. The files are in `deploy/kind/`.

## ECS and Fargate

1. Store the key in AWS Secrets Manager.
2. Deploy `deploy/ecs/verdandi-ecs.yaml` with these parameters: `ImageUri`, `VpcId`, `Subnet1` to `Subnet3` (3 zones), `ClientCidr`, `ClusterKeySecretArn`.
3. Set `BackupUrl` on Fargate. A task replacement deletes the disk. Set `TaskRoleArn` to a role that can write to the bucket.
4. The template sets `MinimumHealthyPercent` from `DesiredCount` (1 to 10), so a deploy stops one task at a time. CloudFormation cannot do arithmetic, so a table in the template holds the values. For more than 10 tasks, extend the `Sizing` table.
5. Set `CertificateArn` to an ACM certificate to use HTTPS. See "HTTPS" below.

## EC2

1. Store the key as an SSM SecureString parameter.
2. Deploy `deploy/ec2/verdandi-ec2.yaml` with these parameters: `ImageUri`, `VpcId`, `Subnet1` to `Subnet3` (3 zones), `ClientCidr`, `ClusterKeyParameter`.
3. The template sets the rolling update size from `DesiredCapacity` (1 to 10), so an update stops one instance at a time. A table in the template holds the values. For more than 10 instances, extend the `Sizing` table.
4. Set `EcrRepositoryArn` if `ImageUri` is in a private ECR repository. The role then gets pull rights for that repository only.
5. Set `BackupUrl` to give the role read and write rights to that bucket only.
6. Set `CertificateArn` to an ACM certificate to use HTTPS. See "HTTPS" below.

On scale-in, the lifecycle hook `verdandi-stop` holds the instance. A small service on the instance stops the container (up to 120 s), then completes the hook. The role can complete the hook of this group only.

## Rotate the cluster key

A rotation takes two rolls. The Helm chart reads the next key from `clusterKey.nextSecretName` (and
`clusterKey.nextSecretKey`, default `key`). Set those on every node and roll. On ECS, EC2 or a bare
container, set `VERDANDI_NEXT_CLUSTER_KEY` to the new key and keep `VERDANDI_CLUSTER_KEY` on the old key:

1. Set the next key on every node and roll: `clusterKey.nextSecretName=<new secret>` with Helm, or `VERDANDI_NEXT_CLUSTER_KEY=<new>` without it. Every node now accepts the old key and the new key. The backup namespace stays on the old key.
2. Point `clusterKey.secretName` at the new secret and clear `clusterKey.nextSecretName` (or set `VERDANDI_CLUSTER_KEY=<new>` and remove `VERDANDI_NEXT_CLUSTER_KEY`) on every node and roll. The backup namespace moves to the new key.
3. The old backup stays frozen under the old prefix. It is readable only with the old key. The two namespaces never merge.

During the second roll, nodes still on the old key and nodes already promoted back up under different prefixes. A restore taken mid-roll needs the namespace of the key the node starts with.

The startup log shows the fingerprint of each key, never the key itself. The `GET /` warnings also name the rotation while the next key is live.

## HTTPS

By default the load balancer listens on plain HTTP, port 80. Plain HTTP sends the admin token of the `/n/` routes in clear. Use plain HTTP only on a trusted network.

Set `CertificateArn` to listen on HTTPS, port 443. Clients then use port 443 only. Use a DNS name that the certificate covers, not the load balancer name.
The nodes still reach the load balancer on HTTP, port 80, because they have no TLS client. The security group allows port 80 from the nodes only.
