### XDAGJ 快照创建与加载方法

> [English](XDAGJ_SNAPSHOT.md) | [中文](XDAGJ_SNAPSHOT_zh.md)

1. 导入 C 版本矿池的钱包（以测试网为例）：
    ```shell script
    ./xdag.sh --convertoldwallet <your_wallet_path>/wallet-testnet.dat -t
    ```
2. 停止节点，在节点的存储目录中创建快照：
    ```shell script
    ./xdag.sh --makesnapshot -t
    ```
    该命令原子地写入 `SNAPSHOT/BLOCKS`、`SNAPSHOT/ADDRESS`、`SNAPSHOT/CONTRACT` 和
    `SNAPSHOT/manifest.properties`，旧快照保留为 `SNAPSHOT.old`。使用
    `--makesnapshot convertxamount` 可在复制时转换旧版 C 风格金额。manifest 记录快照高度/时间、
    网络、XRC chain id、合约状态高度和状态摘要。
3. 将完整的 `SNAPSHOT/` 放入空的存储目录。首次启动使用 `--makesnapshot` 输出的十进制
   `snapshot height` 和十六进制 `next start frame`：
    ```shell script
    ./xdag.sh -t --enablesnapshot true <snapshot_height> <snapshot_time>
    ```
    节点会校验 manifest 中的网络、chain id 与 `CONTRACT` 状态摘要；缺失、过期或不匹配的快照会
    拒绝启动。
4. 首次导入成功后可直接用 `./xdag.sh -t` 正常重启。节点将启动清单和高度写入 `INDEX`，
   重启时打开当前数据库，不再导入快照。旧开发版只存储启动标记和高度，升级时请保留原始
   `SNAPSHOT/manifest.properties` 直到首次正常重启成功。仍可重复指定启动参数，但参数冲突会被拒绝。
5. 在快照高度、首笔付费合约调用后和重启后，与连续运行的节点对比同一高度的主块哈希和
   `xdag_xrcStatus` 的 `lastAppliedHeight`、`stateDigest`。显示的余额相同不代表原生单位完全一致。
   已分歧的摘要不会因重启而修复。应从已核对一致的备份恢复**全部**数据库后重放，不要仅替换
   `CONTRACT` 或手动修改摘要。

![C 版本快照](img/C_version_snapshot.png)
