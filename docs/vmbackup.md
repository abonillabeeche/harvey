# VM backup backend: Harvester Restic/Kopia backups (prototype)

All Harvey settings are listed in the [configuration reference](configuration.md).

> **Status: prototype.** Lab-tested on SUSE Virtualization v1.10.0-rc4 between two clusters that share one Ceph
> RGW bucket. It depends on Harvester's Restic and Kopia VM backup engines, which are new in v1.10
> (harvester#10567), and works around missing pieces upstream (scheduled backups, harvester#12578).

This backend is Harvey's *universal tier*. It needs no replication from the storage. The source cluster backs up
the VM with Harvester's built-in Restic or Kopia engine to an S3 bucket. The destination cluster reads the same
bucket, discovers the backups, and Harvey restores the newest one when you fail over.

Use it for storage that has no replication of its own (Ceph RBD without mirroring, the LVM CSI driver), and for
VMs whose disks sit on different storage systems, which no storage-native backend can replicate. For NetApp and
Portworx, keep the native backends for DR. You can still use this backend for them as an independent copy, by
setting the `harvey.io/storage-backend: vmbackup` annotation on the VM.

## How it differs from the other backends

- Each recovery point is a backup of the whole VM: Harvester freezes the guest filesystems through the guest agent
  and backs up every disk together, so an unplanned failover restores one consistent point in time for the VM.
- The RPO is the backup interval. The RTO includes a full restore of every disk, because nothing is kept warm on
  the destination.
- Reprotect is a full backup of the new primary. The old primary's disks are replaced at the next promotion.

## Requirements

- SUSE Virtualization v1.10 or later on both clusters.
- The same S3 backup target on both clusters: endpoint, bucket and region, with `thirdPartyBackupEnabled: true`
  and the same repository password. Harvester rejects a custom CA, a proxy and virtual-hosted-style S3 for these
  engines.
- `refreshIntervalInSeconds` greater than 0 on the destination, so it discovers new backups (60 works).
- Every VM disk is a Block-mode PVC on a CSI driver that Harvester's engines support, with the driver listed in
  the `csi-driver-config` setting on both clusters. Longhorn V1 disks are not supported by the engines.
- No `dataVolume` volumes: Harvester's backup skips them silently (harvester#11861), so Harvey refuses such VMs.
- The same StorageClass names on both clusters. Harvester's restore recreates each disk in its original class.

## What Harvey creates

- On the source: `VirtualMachineBackup` objects named `hv-<vm>-<site>-<tag>-<UTC time>`, and a CronJob
  `harvey-system/harvey-vmbackup-<namespace>-<vm>` (ServiceAccount and ClusterRole `harvey-vmbackup`) that takes a
  backup every `interval_minutes` and keeps the newest `retain` scheduled backups. The CronJob uses the
  `rancher/harvester-upgrade` image of the cluster's version, which is already on every node.
- On the destination, at promotion: a `VirtualMachineRestore` into a halted staging VM `<vm>-harvey-stage`. Harvey
  then moves each restored volume to a PVC with the source claim name (it keeps the PV, deletes the staging VM and
  the restored PVC, and binds a new PVC to the PV), so the VM keeps the same claim names at both sites.

The UTC time in the backup name is the recovery point. On the destination, `status.creationTime` of a discovered
backup is the discovery time, not the backup time.

## Configuration

```yaml
replication:
  vmbackup:
    type: kopia            # restic | kopia
    interval_minutes: 60   # scheduled backups; 0 = only protect, final sync and reprotect backups
    retain: 6              # scheduled backups kept per VM and site
    scheduler_image: null  # image with kubectl for the CronJob
```

Raise `timeouts.transfer` for large disks: every backup currently reads each disk in full.

## Known limitations

- **Full reads.** Without changed block tracking (harvester#11553) every backup reads every disk in full, so keep
  the interval realistic for the disk sizes.
- **NetApp ontap-san.** Restic/Kopia backups of Trident SAN volumes stay not ready until ONTAP releases the
  temporary clone, which can take up to 24 hours (harvester#12577). Planned failovers wait for it.
- **Transient errors on v1.10.0-rc4.** Harvester records update conflicts in the backup status while the jobs keep
  running (fixed by harvester#12383). Harvey logs them and keeps waiting.
- **Interim scheduler.** Harvester rejects Restic/Kopia `ScheduleVMBackup` objects. When harvester#12578 lands,
  this backend should create a `ScheduleVMBackup` instead of its own CronJob.
