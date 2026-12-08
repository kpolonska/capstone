\# Infrastructure Lock Recovery



\## Purpose



GitHub Actions and the scaling controller share an infrastructure lock stored in S3:



\- Bucket: `kv-code-211125386643`

\- Key: `locks/kv-app.json`



The lock prevents simultaneous deployments, scaling operations and associated data migrations.



\## Failure policy



The lock is released after successful completion of an operation. Failed or interrupted operations retain the lock to prevent further infrastructure changes until the system has been inspected.



Automatic lock expiration is deliberately disabled.



\## Recovery procedure



1\. Confirm that the previous lock owner is no longer running.

2\. Check the CloudFormation stack status and recent events.

3\. Verify that no data migration is in progress or left incomplete.

4\. Verify coordinator health, replica registration and monitoring targets.

5\. Repair any incomplete deployment or migration.

6\. Inspect the lock contents and obtain its ETag.

7\. Delete the lock conditionally using the inspected ETag.



Never remove a lock while its owner or an associated infrastructure operation is still active.



\## Verification



The following operations were successfully tested against AWS S3:



\- Conditional lock acquisition.

\- Rejection of competing acquisitions.

\- Rejection of deletion with an incorrect ETag.

\- Successful conditional release.

\- Lock acquisition and release across separate Python processes.



The complete GitHub Actions integration and scaling controller integration require further verification.



