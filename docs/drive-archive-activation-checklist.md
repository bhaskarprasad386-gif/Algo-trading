# Archive activation gate

The service is opt-in. Do not enable it until the actual deployment paths,
dedicated account, rclone configuration and private archive root are verified.
The service consumes already sealed copies; it does not stop the live owner
or acquire write access to the production ledger.

- Verify the Python executable and working directory on the VPS.
- Provision the dedicated algo-archive account and private OAuth configuration.
- Set DRIVE_REMOTE in /etc/algo-drive-archive.env (no tokens in Git).
- Verify rclone about and a disposable upload/readback.
- Arrange verified sealed copies in the service state directory using the existing offline archive protocol.
- Run a single off-market service invocation and inspect health, quota and receipt logs.
- Recover a sample compressed archive into a separate scratch directory.
- Enable the timer only after qualification.
- Do not delete original recorder shards: roster migration is not implemented.

The timer is not a guarantee of same-day archive generation. Owner lease
availability, disk capacity, credentials and network must be qualified.
