### XDAGJ snapshot creation and loading

> [English](XDAGJ_SNAPSHOT.md) | [中文](XDAGJ_SNAPSHOT_zh.md)

1. Import the wallet of the C pool (testnet example):
    ```shell script
    ./xdag.sh --convertoldwallet <your_wallet_path>/wallet-testnet.dat -t
    ```
2. Stop the node and create a snapshot in its store directory:
    ```shell script
    ./xdag.sh --makesnapshot -t
    ```
    This atomically writes `SNAPSHOT/BLOCKS`, `SNAPSHOT/ADDRESS`, `SNAPSHOT/CONTRACT` and
    `SNAPSHOT/manifest.properties`; the previous snapshot is kept as `SNAPSHOT.old`. Use
    `--makesnapshot convertxamount` to convert legacy C-style amounts while copying. The manifest
    records the snapshot height/time, network, XRC chain id, contract state height and state digest.
3. Put the complete `SNAPSHOT/` directory in an otherwise empty store. For the first boot use the
   decimal `snapshot height` and hexadecimal `next start frame` printed by `--makesnapshot`:
    ```shell script
    ./xdag.sh -t --enablesnapshot true <snapshot_height> <snapshot_time>
    ```
    The node checks the manifest against the configured network, chain id and `CONTRACT` state
    digest; a missing, stale or mismatched snapshot refuses to start.
4. After a successful import, restart normally, e.g. `./xdag.sh -t`. The node records the boot
   manifest and height in `INDEX`. It reopens the live databases without reimporting the snapshot.
   If upgrading a store with only the old boot marker and height, keep its original
   `SNAPSHOT/manifest.properties` for the first successful restart. Repeating the boot arguments is
   optional; conflicting parameters are rejected.
5. Compare the main block hash and `xdag_xrcStatus` (`lastAppliedHeight`, `stateDigest`) with a
   continuous node at the snapshot height, after the first fee-paying call and after restart.
   Displayed balances can agree despite different native units. Restarting cannot repair an
   already divergent digest. Restore a verified common backup of **all** databases and replay;
   never replace just `CONTRACT` or edit the digest.

![C version snapshot](img/C_version_snapshot.png)
